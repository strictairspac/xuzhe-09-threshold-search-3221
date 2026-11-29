from sqlalchemy import Engine, select

from .evidence import compare
from .indexes import ClipIndexes
from .inputs import Payload
from .threshold import search
from ..models import index_sets


def compute(payload: Payload, db: Engine, index_set_id: str) -> dict:
    weights = payload.weights.model_dump()
    with db.connect() as connection:
        status = connection.execute(
            select(index_sets.c.status).where(index_sets.c.id == index_set_id)
        ).scalar_one_or_none()
        if status is None:
            raise RuntimeError(f"pinned index set {index_set_id} no longer exists")
        indexes = ClipIndexes(connection, index_set_id)
        selection = search(indexes, weights, len(payload.clips), payload.top_k)
        reference = indexes.reference_result(weights, payload.top_k)
        return compare(payload, selection, reference)
