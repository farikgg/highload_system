# Student Course Registration — 2PC + Event-Driven Architecture

Финальный проект по дисциплинам **High-Load Systems** и **Distributed Systems**.

Студент регистрируется на курс. Место на курсе (Seat Service) и оплата (Payment Service) фиксируются **атомарно через двухфазный коммит (2PC)**. Если Payment отвечает NO или молчит дольше таймаута (3 с), координатор принимает решение **ABORT**. После решения события уходят в Kafka. Их читают Notification и Stats.

![architecture](docs/architecture.jpg)

## Запуск

```bash
docker compose up -d --build
docker compose ps                 # все сервисы healthy/running, kafka-init — exited (0)
./scripts/demo.sh                 # все сценарии подряд (или: happy | abort | timeout | concurrency | crash-votes | crash-decision | events)
./scripts/show_db.sh              # репликация, партиции, журнал координатора
```

Чистый перезапуск (удалить данные): `docker compose down -v`.

| Что | Адрес |
|---|---|
| Registration (координатор) | http://localhost:8001/docs |
| Seat | http://localhost:8002/docs |
| Payment | http://localhost:8003/docs |
| Notification | http://localhost:8004/docs |
| Stats | http://localhost:8005/docs |
| Kafka UI | http://localhost:8080 |
| PostgreSQL primary | `localhost:15432`, `postgres` / `postgres` |
| PostgreSQL replica | `localhost:15433` (только чтение) |

Пользователи баз: `registration_user` / `registration_pass`, `seat_user` / `seat_pass` и т.д. (`infra/postgres/00-databases.sql`).

Тестовые данные:

- курсы: `1 DS301` (30 мест), `2 HL302` (5 мест), `3 GD201` (1 место), `4 AA210` (20 мест);
- кошельки: студенты 1–55 — по 500 000 KZT, студенты 56–60 — по 10 000 KZT (не хватит на курс).

## Структура

```
shared/            общий код: события, outbox, Kafka-консьюмер, контракт 2PC, протокол завершения
services/
  registration/    координатор 2PC: журнал tpc_log, recovery, партиционированная таблица registrations
  seat/            участник: места на курсах, чтение каталога с реплики
  payment/         участник: удержание и списание денег, имитация сбоев
  notification/    консьюмер Kafka: уведомления студенту
  stats/           консьюмер Kafka: read-модель статистики
.infra/postgres/    базы и пользователи, настройка репликации, entrypoint реплики
scripts/           демо-сценарии и просмотр БД
docs/              диаграмма архитектуры
```

Каждый сервис устроен одинаково: `models.py` → `participant.py` / `coordinator.py` / `handlers.py` (логика) → `api.py` (HTTP) → `core.py` (сборка) → `main.py`.

## Протокол 2PC

```mermaid
sequenceDiagram
    participant C as Client
    participant R as Registration (coordinator)
    participant S as Seat
    participant P as Payment
    participant K as Kafka

    C->>R: POST /registrations
    R->>R: tpc_log: STARTED, registration: PENDING
    par Phase 1, timeout 3 s
        R->>S: PREPARE
        S->>S: course FOR UPDATE, reserved+1, hold PREPARED
        S-->>R: YES / NO
    and
        R->>P: PREPARE
        P->>P: wallet FOR UPDATE, held+=price, hold PREPARED
        P-->>R: YES / NO / silence
    end
    R->>R: tpc_log: COMMIT or ABORT + outbox event (одна транзакция)
    par Phase 2, retry until ack
        R->>S: COMMIT / ABORT
    and
        R->>P: COMMIT / ABORT
    end
    R-->>C: 201 COMMITTED / 409 ABORTED + reason
    R--)K: RegistrationCommitted / RegistrationAborted
```

| Ситуация | Что происходит | Где в коде |
|---|---|---|
| Оба YES | COMMIT: место CONFIRMED, деньги CAPTURED | `coordinator.py` → `register` |
| Seat NO (нет мест, повтор) | ABORT, Payment снимает удержание | `seat_service/participant.py` → `prepare` |
| Payment NO (нет денег, decline) | ABORT, Seat освобождает место | `payment_service/participant.py` → `prepare` |
| Payment молчит дольше 3 с | таймаут = голос NO → ABORT | `clients.py` → `ParticipantClient.prepare` |
| Запоздалый PREPARE после ABORT | ABORT оставил «надгробие» (RELEASED без данных), PREPARE голосует NO | `participant.py` → `abort` / `prepare` |
| Координатор упал до решения | после рестарта — presumed abort | `coordinator.py` → `recover_once` |
| Координатор упал после решения | после рестарта решение досылается из `tpc_log` | `coordinator.py` → `complete` |
| Участник в PREPARED долго не получает решение | спрашивает координатора `GET /tpc/decisions/{tx_id}`; нет записи → ABORT | `shared/termination.py` |
| Решение принимают двое одновременно (запрос и recovery) | `UPDATE ... WHERE state='STARTED'` — побеждает первый | `coordinator.py` → `_record_decision` |

**Точка невозврата** — коммит транзакции с решением в `tpc_log`. До неё любой сбой ведёт к ABORT, после — решение только доводится до участников. COMMIT и ABORT у участников идемпотентны, поэтому повторная рассылка безопасна.

**Блокирующая природа 2PC.** Проголосовав YES, участник не может сам ни закоммитить, ни откатить. Пока координатор недоступен, место и деньги остаются удержанными (сценарий `crash-votes`). Это фундаментальное ограничение 2PC. Его снимают 3PC, консенсус для координатора или Saga с компенсациями.


## Сценарии для демонстрации вручную (Swagger)

1. **Успех.** `POST :8001/registrations` с телом `{"student_id": 1, "course_id": 1}` → 201 COMMITTED. Затем `GET :8003/wallets/1` — баланс 380 000.
2. **Нет денег.** Студент 56 → 409, `reason: insufficient funds`.
3. **Отказ банка.** `PUT :8003/admin/faults` с телом `{"mode": "decline"}` → регистрация 409.
4. **Таймаут.** `PUT :8003/admin/faults` с телом `{"mode": "silent", "delay_seconds": 8}` → регистрация 409 примерно через 3 с, причина `timeout`. Через 8 с в `GET :8003/wallets/holds` у транзакции статус RELEASED и `amount: null`: запоздалый PREPARE попал на надгробие. Вернуть: `{"mode": "normal"}`.
5. **Конкуренция.** `./scripts/demo.sh concurrency` — 50 запросов на 5 мест: 5 × 201 и 45 × 409.
6. **Падение координатора.** `PUT :8001/admin/crash` с телом `{"point": "after_votes"}` или `{"point": "after_decision"}`, затем регистрация. Процесс завершится, Docker его перезапустит, recovery доведёт транзакцию. Смотреть: `GET :8001/tpc/log`.
7. **Отказ брокера Kafka.** `docker compose stop kafka-2` → регистрации проходят, события публикуются (ISR = 2 ≥ min.insync). Если остановить два брокера, публикация встанет. Решения при этом не теряются: они в outbox и уйдут после восстановления.

## Оценка нагрузки

Пик регистрации: 10 000 студентов × 5 курсов за первые 10 минут.

$$
RPS_{avg} = \frac{10\,000 \cdot 5}{600} \approx 83, \qquad RPS_{peak} \approx 5 \cdot 83 \approx 420
$$

Один 2PC = 2 PREPARE + 2 COMMIT + 4 локальные транзакции. При задержке около 20 мс на транзакцию узкое место — блокировка строки популярного курса: запись сериализуется.

$$
\text{throughput}_{course} \approx \frac{1}{t_{lock}} = \frac{1}{0{,}005\ \text{s}} = 200\ \text{reg/s на курс}
$$

Этого хватает: на курс 30–200 мест, и он заполнится за секунды. Хеш-партиционирование по `course_id` распределяет **разные** курсы, но популярный курс — «горячая» партиция. Это осознанный компромисс: место — общий ресурс, и строгий учёт важнее равномерности.

## Ограничения и что сделано бы в продакшене

- **Координатор один.** Его падение блокирует удержания до рестарта. В продакшене — несколько экземпляров с журналом в реплицируемом хранилище (Raft/etcd) или Saga вместо 2PC.
- **Асинхронная реплика.** Каталог с реплики может отставать (replication lag). Счётчик `reserved` в каталоге информационный, а решение о месте всегда принимается на primary под `FOR UPDATE`.
- **Failover PostgreSQL вручную.** В продакшене — Patroni + etcd.
- **Удержания без TTL.** Если удержание в PREPARED, а координатор так и не поднялся, оно висит. Это честное поведение 2PC: сам участник отменить его не вправе.
