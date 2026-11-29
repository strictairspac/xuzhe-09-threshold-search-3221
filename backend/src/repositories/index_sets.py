from sqlalchemy import func, or_, select

from src.constants import IndexStatus, MAX_BUILD_ATTEMPTS, Status
from src.database import engine
from src.encoding import new_id, now_ms
from src.models import clip_scores, index_sets, inputs, runs
from src.repositories.audit import record


PRIVATE = {"build_claim", "build_lease_ms"}


def create_building_set(connection, input_id: str, actor: str, score_checksum: str, clip_count: int):
    """在一个事务内启动新一轮重建；返回索引集行。

    同输入至多一个 building/failed 之外的在建集，generation 单调递增，
    调用方需先锁住输入行以串行化重建请求。
    """
    latest = connection.execute(
        select(func.coalesce(func.max(index_sets.c.generation), 0))
        .where(index_sets.c.input_id == input_id)
    ).scalar_one()
    row = {
        "id": new_id(),
        "input_id": input_id,
        "generation": latest + 1,
        "score_checksum": score_checksum,
        "clip_count": clip_count,
        "status": IndexStatus.BUILDING,
        "build_attempts": 0,
        "built_rows": 0,
        "verify_stage": 0,
        "verify_cursor": None,
        "verify_position": 0,
        "build_claim": None,
        "build_lease_ms": None,
        "created_by": actor,
        "created_at_ms": now_ms(),
    }
    connection.execute(index_sets.insert().values(**row))
    record(connection, actor, "index.build", row["id"])
    return row


def ensure_build_started(input_id: str, actor: str) -> str:
    """确保输入存在可推进的在建索引集，返回其 id。

    已存在 building/failed（可重试）集时复用；否则在输入行锁保护下新建。
    """
    with engine.begin() as connection:
        batch = connection.execute(
            select(inputs).where(inputs.c.id == input_id).with_for_update()
        ).mappings().first()
        if batch is None:
            raise KeyError(input_id)
        existing = connection.execute(
            select(index_sets).where(
                index_sets.c.input_id == input_id,
                index_sets.c.status.in_([
                    IndexStatus.ACTIVE, IndexStatus.BUILDING, IndexStatus.FAILED,
                ]),
            ).order_by(index_sets.c.generation.desc())
        ).mappings().first()
        if existing is not None:
            if existing["status"] == IndexStatus.ACTIVE:
                return existing["id"]
            if existing["status"] == IndexStatus.BUILDING:
                return existing["id"]
            if existing["build_attempts"] < MAX_BUILD_ATTEMPTS:
                connection.execute(index_sets.update().where(
                    index_sets.c.id == existing["id"],
                ).values(
                    status=IndexStatus.BUILDING, build_claim=None, build_lease_ms=None,
                    build_attempts=existing["build_attempts"] + 1, error=None,
                ))
                record(connection, actor, "index.build", existing["id"])
                return existing["id"]
        row = create_building_set(
            connection, input_id, actor, batch["checksum"], len(batch["payload"]["clips"]),
        )
        return row["id"]


def start_rebuild(input_id: str, actor: str) -> str:
    """显式重建：在输入行锁保护下开启新一代；已有在建集时拒绝并发重建。"""
    with engine.begin() as connection:
        batch = connection.execute(
            select(inputs).where(inputs.c.id == input_id).with_for_update()
        ).mappings().first()
        if batch is None:
            raise KeyError(input_id)
        in_flight = connection.execute(
            select(index_sets.c.id).where(
                index_sets.c.input_id == input_id,
                index_sets.c.status == IndexStatus.BUILDING,
            )
        ).first()
        if in_flight is not None:
            return in_flight[0]
        # 显式重建始终开启新一代；active/retired/failed 的旧集原样保留
        row = create_building_set(
            connection, input_id, actor, batch["checksum"], len(batch["payload"]["clips"]),
        )
        return row["id"]


def claim_buildable(lease_ms: int):
    """认领一个到期可推进的在建索引集（支持中断后由任意机器接手）。

    租约过期接手属于正常容错，不增加失败计数；仅当显式失败重试时才计数。
    """
    now = now_ms()
    with engine.begin() as connection:
        claimable = or_(
            index_sets.c.build_lease_ms.is_(None),
            index_sets.c.build_lease_ms <= now,
        )
        row = connection.execute(
            select(index_sets).where(
                index_sets.c.status == IndexStatus.BUILDING, claimable,
            ).order_by(index_sets.c.created_at_ms, index_sets.c.id).limit(1)
            .with_for_update(skip_locked=True)
        ).mappings().first()
        if row is None:
            return None
        claim = new_id()
        connection.execute(index_sets.update().where(index_sets.c.id == row["id"]).values(
            build_claim=claim, build_lease_ms=now + lease_ms,
        ))
        return {**dict(row), "build_claim": claim}


def fail_build_claim(set_id: str, claim: str) -> None:
    """本轮构建失败：计入尝试次数，超过上限则永久 failed，否则释放认领等待续建。"""
    with engine.begin() as connection:
        row = connection.execute(
            select(index_sets).where(
                index_sets.c.id == set_id, index_sets.c.build_claim == claim,
            ).with_for_update()
        ).mappings().first()
        if row is None:
            return
        attempts = row["build_attempts"] + 1
        if attempts >= MAX_BUILD_ATTEMPTS:
            connection.execute(index_sets.update().where(index_sets.c.id == set_id).values(
                status=IndexStatus.FAILED, build_claim=None, build_lease_ms=None,
                build_attempts=attempts,
                error="Index build failed repeatedly; see worker logs",
            ))
        else:
            connection.execute(index_sets.update().where(index_sets.c.id == set_id).values(
                build_claim=None, build_lease_ms=now_ms(), build_attempts=attempts,
            ))


def heartbeat_build(set_id: str, claim: str, lease_ms: int) -> bool:
    with engine.begin() as connection:
        updated = connection.execute(index_sets.update().where(
            index_sets.c.id == set_id,
            index_sets.c.build_claim == claim,
            index_sets.c.status == IndexStatus.BUILDING,
        ).values(build_lease_ms=now_ms() + lease_ms)).rowcount
        return updated == 1


def save_build_progress(set_id: str, claim: str, values: dict) -> None:
    with engine.begin() as connection:
        connection.execute(index_sets.update().where(
            index_sets.c.id == set_id,
            index_sets.c.build_claim == claim,
            index_sets.c.status == IndexStatus.BUILDING,
        ).values(**values))


def insert_score_rows(set_id: str, rows: list[dict]) -> None:
    with engine.begin() as connection:
        connection.execute(clip_scores.insert(), [
            {"set_id": set_id, **row} for row in rows
        ])


def mark_build_failed(set_id: str, claim: str, error: str) -> None:
    with engine.begin() as connection:
        connection.execute(index_sets.update().where(
            index_sets.c.id == set_id, index_sets.c.build_claim == claim,
        ).values(status=IndexStatus.FAILED, build_claim=None, build_lease_ms=None, error=error))


def promote_if_verified(set_id: str, actor: str) -> bool:
    """三索引与原评分核对无误后，单事务一次性切换激活指针。"""
    with engine.begin() as connection:
        target = connection.execute(
            select(index_sets).where(index_sets.c.id == set_id).with_for_update()
        ).mappings().first()
        if target is None or target["status"] != IndexStatus.BUILDING:
            return False
        stored = connection.execute(
            select(func.count()).select_from(clip_scores).where(clip_scores.c.set_id == set_id)
        ).scalar_one()
        if stored != target["clip_count"] or target["verify_stage"] != 4:
            raise RuntimeError("index set cannot be promoted before full verification")
        now = now_ms()
        connection.execute(index_sets.update().where(
            index_sets.c.input_id == target["input_id"],
            index_sets.c.status == IndexStatus.ACTIVE,
        ).values(status=IndexStatus.RETIRED)).rowcount
        connection.execute(index_sets.update().where(index_sets.c.id == set_id).values(
            status=IndexStatus.ACTIVE, promoted_at_ms=now,
            build_claim=None, build_lease_ms=None, error=None,
        ))
        record(connection, actor, "index.promote", set_id)
        return True


def get_active_set(input_id: str):
    with engine.connect() as connection:
        row = connection.execute(
            select(index_sets).where(
                index_sets.c.input_id == input_id,
                index_sets.c.status == IndexStatus.ACTIVE,
            )
        ).mappings().first()
        return dict(row) if row else None


def get_set(set_id: str):
    with engine.connect() as connection:
        row = connection.execute(
            select(index_sets).where(index_sets.c.id == set_id)
        ).mappings().first()
        return dict(row) if row else None


def list_sets(input_id: str | None, limit: int, offset: int):
    query = select(index_sets).order_by(
        index_sets.c.created_at_ms.desc(), index_sets.c.id.desc()
    )
    if input_id is not None:
        query = query.where(index_sets.c.input_id == input_id)
    with engine.connect() as connection:
        rows = connection.execute(query.limit(limit).offset(offset)).mappings()
        return [_public(dict(row)) for row in rows]


def sweep_retired(actor: str) -> list[str]:
    """没有任何未结束任务引用的退役索引集，删除物理索引行并标记 dropped。"""
    dropped = []
    with engine.begin() as connection:
        candidates = connection.execute(
            select(index_sets).where(index_sets.c.status == IndexStatus.RETIRED)
            .with_for_update(skip_locked=True)
        ).mappings().all()
        for candidate in candidates:
            in_use = connection.execute(
                select(func.count()).select_from(runs).where(
                    runs.c.index_set_id == candidate["id"],
                    runs.c.status.in_([Status.QUEUED, Status.RUNNING]),
                )
            ).scalar_one()
            if in_use:
                continue
            connection.execute(clip_scores.delete().where(clip_scores.c.set_id == candidate["id"]))
            connection.execute(index_sets.update().where(index_sets.c.id == candidate["id"]).values(
                status=IndexStatus.DROPPED, dropped_at_ms=now_ms(),
            ))
            record(connection, actor, "index.drop", candidate["id"])
            dropped.append(candidate["id"])
    return dropped


def _public(row: dict) -> dict:
    return {key: value for key, value in row.items() if key not in PRIVATE}
