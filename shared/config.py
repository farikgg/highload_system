from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    database_url: str
    kafka_bootstrap_servers: str = "kafka-1:9092,kafka-2:9092,kafka-3:9092"
    log_level: str = "INFO"
