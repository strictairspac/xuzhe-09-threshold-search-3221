from sqlalchemy import Engine

from .evidence import compare
from .indexes import ClipIndexes, DROP
from .inputs import Payload
from .threshold import search


def compute(payload: Payload, db: Engine) -> dict:
    weights = payload.weights.model_dump()
    with db.connect() as connection:
        try:
            indexes = ClipIndexes(connection, payload.clips)
            selection = search(indexes, weights, len(payload.clips), payload.top_k)
            reference = indexes.reference_result(weights, payload.top_k)
            return compare(payload, selection, reference)
        finally:
            connection.rollback()
            connection.execute(DROP)
            connection.commit()
