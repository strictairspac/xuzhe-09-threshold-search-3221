import logging

from sqlalchemy import select, text

from src.constants import BUILD_CHUNK, LEASE_MS, IndexStatus
from src.database import engine
from src.domain.inputs import DIMENSIONS, Payload
from src.encoding import checksum
from src.models import index_sets, inputs
from src.repositories import index_sets as repo


logger = logging.getLogger(__name__)


class BuildClaimLost(RuntimeError):
    pass


class VerificationMismatch(RuntimeError):
    pass


def run_build_pass(chunk_size: int = BUILD_CHUNK, lease_ms: int = LEASE_MS) -> str | None:
    """推进一个在建索引集直到本次认领结束，返回处理的索引集 id。"""
    claimed = repo.claim_buildable(lease_ms)
    if claimed is None:
        return None
    set_id = claimed["id"]
    claim = claimed["build_claim"]
    try:
        payload, expected_checksum = _load_payload(set_id)
        if checksum(payload.model_dump(mode="json")) != expected_checksum:
            raise VerificationMismatch("input payload changed since the index build started")
        clips = sorted(payload.clips, key=lambda clip: clip.code)
        while True:
            progress = _read_progress(set_id, claim)
            if progress["built_rows"] == len(clips) and progress["verify_stage"] >= 4:
                repo.promote_if_verified(set_id, progress["created_by"])
                logger.info("Index set %s verified and promoted", set_id)
                return set_id
            if not repo.heartbeat_build(set_id, claim, lease_ms):
                raise BuildClaimLost(set_id)
            if progress["built_rows"] < len(clips):
                _build_chunk(set_id, claim, clips, progress["built_rows"], chunk_size)
            else:
                _verify_chunk(set_id, claim, payload, progress, chunk_size)
    except BuildClaimLost:
        logger.warning("Build claim on %s moved to another worker", set_id)
        return set_id
    except VerificationMismatch as mismatch:
        logger.error("Verification failed for %s: %s", set_id, mismatch)
        repo.mark_build_failed(set_id, claim, str(mismatch))
        return set_id
    except Exception:
        logger.exception("Index build pass failed for %s", set_id)
        # 存储类故障：本轮认领失败并计数；认领行立即释放，可在尝试上限内续建
        repo.fail_build_claim(set_id, claim)
        return set_id


def _load_payload(set_id: str) -> tuple[Payload, str]:
    with engine.connect() as connection:
        row = connection.execute(
            select(inputs.c.payload, index_sets.c.score_checksum)
            .select_from(index_sets.join(inputs, index_sets.c.input_id == inputs.c.id))
            .where(index_sets.c.id == set_id)
        ).one()
    return Payload.model_validate(row[0]), str(row[1])


def _read_progress(set_id: str, claim: str) -> dict:
    with engine.connect() as connection:
        row = connection.execute(
            select(index_sets).where(
                index_sets.c.id == set_id, index_sets.c.build_claim == claim,
                index_sets.c.status == IndexStatus.BUILDING,
            )
        ).mappings().one_or_none()
    if row is None:
        raise BuildClaimLost(set_id)
    return dict(row)


def _build_chunk(set_id, claim, clips, built_rows, chunk_size) -> None:
    portion = clips[built_rows:built_rows + chunk_size]
    repo.insert_score_rows(set_id, [
        {
            "code": clip.code,
            "timing": clip.timing,
            "cleanliness": clip.cleanliness,
            "terminology": clip.terminology,
        }
        for clip in portion
    ])
    repo.save_build_progress(set_id, claim, {"built_rows": built_rows + len(portion)})


def _verify_chunk(set_id, claim, payload: Payload, progress: dict, chunk_size: int) -> None:
    stage = progress["verify_stage"]
    position = progress["verify_position"]
    clips = sorted(payload.clips, key=lambda clip: clip.code)
    if stage == 0:
        portion = clips[position:position + chunk_size]
        with engine.connect() as connection:
            if position == 0:
                stored_count = connection.execute(
                    text("SELECT COUNT(*) FROM clip_scores WHERE set_id=:set_id"),
                    {"set_id": set_id},
                ).scalar_one()
                if stored_count != len(clips):
                    raise VerificationMismatch(
                        f"stored row count {stored_count} differs from source {len(clips)}"
                    )
            for clip in portion:
                row = connection.execute(text(
                    "SELECT timing, cleanliness, terminology FROM clip_scores "
                    "WHERE set_id=:set_id AND code=:code"
                ), {"set_id": set_id, "code": clip.code}).mappings().one_or_none()
                if row is None or any(
                    int(row[dimension]) != getattr(clip, dimension) for dimension in DIMENSIONS
                ):
                    raise VerificationMismatch(f"stored scores differ from source for {clip.code}")
        position += len(portion)
        if position >= len(clips):
            repo.save_build_progress(set_id, claim, {
                "verify_stage": 1, "verify_position": 0, "verify_cursor": None,
            })
        else:
            repo.save_build_progress(set_id, claim, {"verify_position": position})
        return

    dimension = DIMENSIONS[stage - 1]
    expected_order = sorted(
        clips, key=lambda clip: (-getattr(clip, dimension), clip.code),
    )
    remaining = len(clips) - position
    if remaining <= 0:
        raise VerificationMismatch(f"rank_{dimension} scan produced more rows than clips")
    parameters = {"set_id": set_id, "limit": min(chunk_size, remaining)}
    cursor = _decode_cursor(progress["verify_cursor"])
    if cursor is not None:
        parameters["score"] = cursor[0]
        parameters["code"] = cursor[1]
        where = (
            f"AND ({dimension} < :score OR ({dimension} = :score AND code > :code))"
        )
    else:
        where = ""
    with engine.connect() as connection:
        rows = connection.execute(text(
            f"SELECT {dimension}, code FROM clip_scores FORCE INDEX (rank_{dimension}) "
            f"WHERE set_id=:set_id {where} "
            f"ORDER BY {dimension} DESC, code ASC LIMIT :limit"
        ), parameters).all()
    for offset, row in enumerate(rows):
        wanted = expected_order[position + offset]
        if str(row[1]) != wanted.code or int(row[0]) != getattr(wanted, dimension):
            raise VerificationMismatch(
                f"rank_{dimension} order mismatch at position {position + offset}"
            )
    if not rows:
        raise VerificationMismatch(f"rank_{dimension} scan returned fewer rows than expected")
    position += len(rows)
    if position >= len(clips):
        if stage == 3:
            repo.save_build_progress(set_id, claim, {
                "verify_stage": 4, "verify_position": position,
                "verify_cursor": _encode_cursor(int(rows[-1][0]), str(rows[-1][1])),
            })
        else:
            repo.save_build_progress(set_id, claim, {
                "verify_stage": stage + 1, "verify_position": 0, "verify_cursor": None,
            })
    else:
        repo.save_build_progress(set_id, claim, {
            "verify_position": position,
            "verify_cursor": _encode_cursor(int(rows[-1][0]), str(rows[-1][1])),
        })


def _encode_cursor(score: int, code: str) -> str:
    return f"{score}:{code}"


def _decode_cursor(value: str | None) -> tuple[int, str] | None:
    if value is None:
        return None
    score, code = value.split(":", 1)
    return int(score), code
