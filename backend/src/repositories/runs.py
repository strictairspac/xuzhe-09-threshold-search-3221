from sqlalchemy import and_, or_, select

from src.constants import Action, IndexStatus, LEASE_MS, MAX_ATTEMPTS, Status
from src.database import engine
from src.encoding import checksum, new_id, now_ms
from src.models import index_sets, inputs, results, runs
from src.repositories.audit import record
from src.repositories.index_sets import ensure_build_started, sweep_retired


public = [column for column in runs.c if column.name not in {"claim", "lease_at_ms"}]


def enqueue(batch_id: str, actor: str):
    row = {
        "id": new_id(), "input_id": batch_id, "actor": actor,
        "status": Status.QUEUED, "attempts": 0, "created_at_ms": now_ms(),
    }
    with engine.begin() as connection:
        connection.execute(runs.insert().values(**row))
        record(connection, actor, Action.QUEUE, row["id"])
    # 首次联检触发索引集构建；重建期间任务保持 queued，选段不受阻断
    ensure_build_started(batch_id, actor)
    return row


def claim_next():
    with engine.begin() as connection:
        now = now_ms()
        claimable = or_(
            runs.c.status == Status.QUEUED,
            and_(runs.c.status == Status.RUNNING, runs.c.lease_at_ms <= now),
        )
        query = select(runs).where(claimable).order_by(runs.c.created_at_ms, runs.c.id)
        row = connection.execute(query.limit(1).with_for_update(skip_locked=True)).mappings().first()
        if row is None:
            return None
        if row["attempts"] >= MAX_ATTEMPTS:
            connection.execute(runs.update().where(runs.c.id == row["id"]).values(
                status=Status.FAILED, finished_at_ms=now, claim=None, lease_at_ms=None,
                error="Execution lease expired repeatedly",
            ))
            record(connection, row["actor"], Action.COMPLETE, row["id"])
            return None
        active = connection.execute(
            select(index_sets.c.id).where(
                index_sets.c.input_id == row["input_id"],
                index_sets.c.status == IndexStatus.ACTIVE,
            )
        ).scalar_one_or_none()
        if active is None:
            # 索引集仍在重建或核对：释放行锁，稍后再试，构建在独立通道推进
            return None
        claim = new_id()
        pinned = row["index_set_id"] or active
        connection.execute(runs.update().where(runs.c.id == row["id"]).values(
            status=Status.RUNNING, attempts=row["attempts"] + 1, claim=claim,
            lease_at_ms=now + LEASE_MS, index_set_id=pinned,
        ))
        payload = connection.execute(select(inputs.c.payload).where(inputs.c.id == row["input_id"])).scalar_one()
        return row["id"], claim, row["actor"], payload, pinned


def finish(run_id: str, claim: str, actor: str, evidence=None, error=None) -> bool:
    with engine.begin() as connection:
        statement = runs.update().where(
            runs.c.id == run_id, runs.c.claim == claim, runs.c.status == Status.RUNNING,
        ).values(
            status=Status.FAILED if error else Status.SUCCEEDED, finished_at_ms=now_ms(),
            claim=None, lease_at_ms=None, error=error,
        )
        if connection.execute(statement).rowcount != 1:
            return False
        if error is None:
            connection.execute(results.insert().values(
                run_id=run_id, checksum=checksum(evidence), evidence=evidence,
            ))
        record(connection, actor, Action.COMPLETE, run_id)
    # 任务结束后尝试回收无人引用的退役索引集
    sweep_retired(actor)
    return True


def get_run(run_id: str):
    query = select(
        *public, results.c.evidence, results.c.checksum,
        index_sets.c.generation.label("index_generation"),
        index_sets.c.score_checksum.label("index_score_checksum"),
    ).select_from(
        runs.outerjoin(results, runs.c.id == results.c.run_id)
        .outerjoin(index_sets, runs.c.index_set_id == index_sets.c.id)
    ).where(runs.c.id == run_id)
    with engine.connect() as connection:
        row = connection.execute(query).mappings().first()
        return dict(row) if row else None


def list_runs(limit: int, offset: int):
    results_query = select(*public).order_by(runs.c.created_at_ms.desc(), runs.c.id.desc())
    with engine.connect() as connection:
        return [dict(row) for row in connection.execute(results_query.limit(limit).offset(offset)).mappings()]
