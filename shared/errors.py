class ProtocolError(Exception):
    """Нарушение протокола 2PC, например COMMIT для уже отменённой транзакции."""
