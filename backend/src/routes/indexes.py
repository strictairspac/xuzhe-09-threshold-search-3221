from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query

from src.repositories.audit import record
from src.repositories.batches import read_batch
from src.repositories.index_sets import get_set, list_sets, start_rebuild
from src.schemas.jobs import RebuildRequest
from src.security.access import Actor, actor, can_write
from src.database import engine


router = APIRouter(prefix="/api/index-sets", tags=["index-sets"])

PUBLIC_KEYS = (
    "id", "input_id", "generation", "score_checksum", "clip_count", "status",
    "build_attempts", "built_rows", "verify_stage", "verify_position",
    "created_by", "created_at_ms", "promoted_at_ms", "dropped_at_ms", "error",
)


@router.get("", dependencies=[Depends(actor)])
def index(
    input_id: UUID | None = Query(None),
    limit: int = Query(20, ge=1, le=100),
    offset: int = Query(0, ge=0),
):
    return {"items": list_sets(str(input_id) if input_id else None, limit, offset),
            "limit": limit, "offset": offset}


@router.get("/{set_id}", dependencies=[Depends(actor)])
def detail(set_id: UUID):
    row = get_set(str(set_id))
    if row is None:
        raise HTTPException(404, "Index set not found")
    return {key: row[key] for key in PUBLIC_KEYS}


@router.post("/rebuild", status_code=202)
def rebuild(body: RebuildRequest, current: Actor = Depends(can_write)):
    input_id = str(body.input_id)
    if read_batch(input_id) is None:
        raise HTTPException(404, "Input batch not found")
    set_id = start_rebuild(input_id, current.email)
    with engine.begin() as connection:
        record(connection, current.email, "index.rebuild", set_id)
    return {"index_set_id": set_id, "status": "building"}
