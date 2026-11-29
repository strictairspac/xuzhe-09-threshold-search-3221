from sqlalchemy import func, select

from src.constants import IndexStatus
from src.database import engine
from src.domain.fixtures import SAMPLE
from src.domain.inputs import Payload
from src.encoding import checksum
from src.models import clip_scores, index_sets, runs
from src.repositories import index_sets as set_repo
from src.repositories.batches import create_batch
from src.repositories.runs import claim_next, enqueue, finish, get_run
from src.services.execution import execute_next
from src.services.indexing import run_build_pass


ACTOR = "operator@demo.local"


def _make_batch(label="测试批次"):
    payload = Payload.model_validate(SAMPLE).model_dump(mode="json")
    return create_batch(label, payload, ACTOR)


def _drain_build(**kwargs):
    seen = []
    for _ in range(500):
        set_id = run_build_pass(**kwargs)
        if set_id is None:
            break
        seen.append(set_id)
        row = set_repo.get_set(set_id)
        if row["status"] in (IndexStatus.ACTIVE, IndexStatus.FAILED):
            break
    else:
        raise AssertionError("build did not settle within iteration budget")
    return seen


def _run_to_completion(batch_id):
    enqueue(batch_id, ACTOR)
    _drain_build()
    while execute_next():
        pass
    with engine.connect() as connection:
        row = connection.execute(
            select(runs).order_by(runs.c.created_at_ms.desc(), runs.c.id.desc()).limit(1)
        ).mappings().one()
    run = get_run(row["id"])
    assert run["status"] == "succeeded"
    return run, run["index_set_id"]


def test_end_to_end_build_verify_promote_and_run(clean_db):
    batch = _make_batch()
    enqueue(batch["id"], ACTOR)

    building = set_repo.list_sets(batch["id"], 10, 0)
    assert len(building) == 1
    set_id = building[0]["id"]
    assert building[0]["status"] == IndexStatus.BUILDING

    _drain_build()

    active = set_repo.get_active_set(batch["id"])
    assert active["id"] == set_id
    assert active["status"] == IndexStatus.ACTIVE
    assert active["built_rows"] == len(SAMPLE["clips"])
    assert active["verify_stage"] == 4

    with engine.connect() as connection:
        stored = connection.execute(
            select(func.count()).select_from(clip_scores).where(clip_scores.c.set_id == set_id)
        ).scalar_one()
    assert stored == len(SAMPLE["clips"])

    run, pinned = _run_to_completion(batch["id"])
    assert run["index_set_id"] == set_id == pinned
    assert run["evidence"]["index_set"]["id"] == set_id
    assert run["evidence"]["index_set"]["generation"] == active["generation"]
    assert run["evidence"]["reference_verified"] is True
    assert run["index_score_checksum"] == checksum(
        Payload.model_validate(SAMPLE).model_dump(mode="json")
    )
    assert [clip["code"] for clip in run["evidence"]["clips"]] == ["DUB-18A", "DUB-18B"]


def test_shared_set_reused_across_runs(clean_db):
    batch = _make_batch()
    first, _ = _run_to_completion(batch["id"])
    second, _ = _run_to_completion(batch["id"])

    assert first["index_set_id"] == second["index_set_id"]
    sets = set_repo.list_sets(batch["id"], 10, 0)
    assert len(sets) == 1
    assert sets[0]["status"] == IndexStatus.ACTIVE


def test_build_resumes_from_persisted_progress(clean_db, monkeypatch):
    """模拟每写完/核对完一个分块 worker 就崩溃：靠落库进度逐段续建到完成。"""
    from src.services import indexing

    batch = _make_batch()
    set_id = set_repo.ensure_build_started(batch["id"], ACTOR)
    payload = Payload.model_validate(SAMPLE)
    clips = sorted(payload.clips, key=lambda clip: clip.code)

    state = {"beats": 0}
    real_heartbeat = indexing.repo.heartbeat_build

    def crash_after_one_chunk(set_id_, claim_, lease):
        # 每个 pass 放第一次心跳（完成一个分块），第二次心跳即模拟 worker 崩溃
        if state["beats"] == 0:
            state["beats"] = 1
            return real_heartbeat(set_id_, claim_, lease)
        with engine.begin() as connection:
            connection.execute(index_sets.update().where(index_sets.c.id == set_id_).values(
                build_claim=None, build_lease_ms=0,
            ))
        return False

    monkeypatch.setattr(indexing.repo, "heartbeat_build", crash_after_one_chunk)
    passes = 0
    for _ in range(100):
        state["beats"] = 0
        if run_build_pass(chunk_size=3) is None:
            break
        passes += 1
        row = set_repo.get_set(set_id)
        if row["status"] == IndexStatus.ACTIVE:
            break

    row = set_repo.get_set(set_id)
    assert row["status"] == IndexStatus.ACTIVE
    assert passes > 4  # 4 个构建分块 + 4 个核对阶段，每段一次崩溃恢复
    assert row["built_rows"] == 12
    assert row["verify_stage"] == 4
    with engine.connect() as connection:
        rows = connection.execute(
            select(func.count()).select_from(clip_scores).where(clip_scores.c.set_id == set_id)
        ).scalar_one()
    assert rows == len(clips)


def test_interrupted_build_is_claimed_by_another_worker(clean_db):
    batch = _make_batch()
    set_id = set_repo.ensure_build_started(batch["id"], ACTOR)

    # 第一台机器认领并写入部分行后崩溃：租约仍被占用
    first = set_repo.claim_buildable(60_000)
    assert first["id"] == set_id
    from src.services.indexing import _build_chunk
    clips = sorted(Payload.model_validate(SAMPLE).clips, key=lambda clip: clip.code)
    _build_chunk(set_id, first["build_claim"], clips, 0, 4)
    set_repo.save_build_progress(set_id, first["build_claim"], {"built_rows": 4})

    # 租约未到期时其他机器不能抢
    assert set_repo.claim_buildable(60_000) is None

    # 租约过期（模拟换机器接手）后从已核对位置继续
    with engine.begin() as connection:
        connection.execute(index_sets.update().where(index_sets.c.id == set_id).values(
            build_lease_ms=0,
        ))
    second = set_repo.claim_buildable(60_000)
    assert second["build_claim"] != first["build_claim"]
    assert second["built_rows"] == 4

    # 第二台机器也在交接前离线，释放其租约后由后台通道续建
    with engine.begin() as connection:
        connection.execute(index_sets.update().where(index_sets.c.id == set_id).values(
            build_lease_ms=0,
        ))
    _drain_build()
    assert set_repo.get_set(set_id)["status"] == IndexStatus.ACTIVE
    with engine.connect() as connection:
        rows = connection.execute(
            select(func.count()).select_from(clip_scores).where(clip_scores.c.set_id == set_id)
        ).scalar_one()
    assert rows == 12


def test_pinned_run_keeps_old_set_while_rebuild_promotes(clean_db):
    batch = _make_batch()
    first_run, old_set = _run_to_completion(batch["id"])

    # 第二个任务开跑并钉在第一代
    enqueue(batch["id"], ACTOR)
    claimed = claim_next()
    run_id, claim, actor, _payload, pinned = claimed
    assert pinned == old_set

    # 运行期间触发重建：新集 building，旧集仍 active，在跑任务不受影响
    new_set_id = set_repo.start_rebuild(batch["id"], ACTOR)
    assert new_set_id != old_set
    assert set_repo.get_set(old_set)["status"] == IndexStatus.ACTIVE
    _drain_build()

    # 一次性切换：新集 active，旧集 retired
    assert set_repo.get_set(new_set_id)["status"] == IndexStatus.ACTIVE
    assert set_repo.get_set(old_set)["status"] == IndexStatus.RETIRED

    # 在跑任务沿用开跑时那套索引
    from src.domain.engine import compute
    evidence = compute(Payload.model_validate(SAMPLE), engine, old_set)
    assert evidence["reference_verified"] is True

    # 旧集仍被 running 任务引用，不能清理
    assert set_repo.sweep_retired(ACTOR) == []
    assert set_repo.get_set(old_set)["status"] == IndexStatus.RETIRED

    finish(run_id, claim, actor, evidence=evidence)
    # finish 已触发回收：任务全部结束后旧集物理行被清理、元数据保留为 dropped
    assert set_repo.get_set(old_set)["status"] == IndexStatus.DROPPED
    assert set_repo.sweep_retired(ACTOR) == []
    assert set_repo.get_set(old_set)["status"] == IndexStatus.DROPPED
    with engine.connect() as connection:
        rows = connection.execute(
            select(func.count()).select_from(clip_scores).where(clip_scores.c.set_id == old_set)
        ).scalar_one()
    assert rows == 0

    # 新任务一次性切到新索引集
    enqueue(batch["id"], ACTOR)
    new_claim = claim_next()
    assert new_claim[4] == new_set_id


def test_queued_run_waits_until_active_set_exists(clean_db):
    batch = _make_batch()
    enqueue(batch["id"], ACTOR)
    # 索引未就绪时任务保持 queued，worker 不会空转认领
    assert claim_next() is None
    with engine.connect() as connection:
        status = connection.execute(select(runs.c.status)).scalar_one()
    assert status == "queued"
    _drain_build()
    assert claim_next() is not None


def test_tampered_index_fails_verification(clean_db):
    batch = _make_batch()
    set_id = set_repo.ensure_build_started(batch["id"], ACTOR)
    # 构建完成后在底层表插入幽灵行：行数与逐行分值核对必须发现
    _drain_build()
    with engine.begin() as connection:
        connection.execute(clip_scores.insert().values(
            set_id=set_id, code="DUB-GHOST", timing=50, cleanliness=50, terminology=50,
        ))
        connection.execute(index_sets.update().where(index_sets.c.id == set_id).values(
            status=IndexStatus.BUILDING, verify_stage=0, verify_position=0,
            verify_cursor=None, build_claim=None, build_lease_ms=None, promoted_at_ms=None,
        ))
    run_build_pass()
    assert set_repo.get_set(set_id)["status"] == IndexStatus.FAILED
    assert "differs from source" in set_repo.get_set(set_id)["error"]


def test_rank_order_mismatch_is_detected(clean_db):
    batch = _make_batch()
    set_id = set_repo.ensure_build_started(batch["id"], ACTOR)
    _drain_build()
    # 行数与分值核对通过的前提下，破坏 rank_timing 索引顺序：交换两行 timing
    with engine.begin() as connection:
        connection.execute(clip_scores.update().where(
            clip_scores.c.set_id == set_id, clip_scores.c.code == "DUB-18A",
        ).values(timing=95))
        connection.execute(clip_scores.update().where(
            clip_scores.c.set_id == set_id, clip_scores.c.code == "DUB-18B",
        ).values(timing=96))
        connection.execute(index_sets.update().where(index_sets.c.id == set_id).values(
            status=IndexStatus.BUILDING, verify_stage=1, verify_position=0,
            verify_cursor=None, build_claim=None, build_lease_ms=None, promoted_at_ms=None,
        ))
    run_build_pass()
    assert set_repo.get_set(set_id)["status"] == IndexStatus.FAILED
    assert "rank_timing" in set_repo.get_set(set_id)["error"]


def test_repeated_build_failures_give_up_after_attempt_cap(clean_db, monkeypatch):
    from src.services import indexing

    batch = _make_batch()
    set_id = set_repo.ensure_build_started(batch["id"], ACTOR)

    def broken_insert(*_args, **_kwargs):
        raise RuntimeError("simulated storage outage")

    monkeypatch.setattr(indexing.repo, "insert_score_rows", broken_insert)
    for _ in range(10):
        if run_build_pass() is None:
            break
    row = set_repo.get_set(set_id)
    assert row["status"] == IndexStatus.FAILED
    assert row["build_attempts"] == 3
    assert set_repo.claim_buildable(60_000) is None

    # 存储恢复后，显式重建开启新一代，旧失败集不阻塞
    monkeypatch.undo()
    new_id = set_repo.start_rebuild(batch["id"], ACTOR)
    assert new_id != set_id
    _drain_build()
    assert set_repo.get_set(new_id)["status"] == IndexStatus.ACTIVE


def test_concurrent_workers_never_share_a_build_claim(clean_db):
    import threading

    batches = [_make_batch(f"并发批次-{i}") for i in range(6)]
    set_ids = [set_repo.ensure_build_started(batch["id"], ACTOR) for batch in batches]

    claimed_sets = []
    claim_tokens = []
    barrier = threading.Barrier(4)
    lock = threading.Lock()

    def worker():
        barrier.wait()
        for _ in range(6):
            claimed = set_repo.claim_buildable(60_000)
            if claimed is None:
                return
            with lock:
                claimed_sets.append(claimed["id"])
                claim_tokens.append(claimed["build_claim"])

    threads = [threading.Thread(target=worker) for _ in range(4)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    # 每个集恰好被一个 worker 认领，且每次认领的 claim 唯一
    assert sorted(claimed_sets) == sorted(set_ids)
    assert len(claim_tokens) == len(set(claim_tokens)) == len(set_ids)
    # 全部被持有且租约未到期，任何新认领都必须为空（严格互斥）
    assert set_repo.claim_buildable(60_000) is None

    # 租约过期后换机器接手：claim 标记更换，但同一集可被重新认领
    target = claimed_sets[0]
    with engine.begin() as connection:
        connection.execute(index_sets.update().where(index_sets.c.id == target).values(
            build_lease_ms=0,
        ))
    resumed = set_repo.claim_buildable(60_000)
    assert resumed is not None and resumed["id"] == target
    assert resumed["build_claim"] not in claim_tokens


def test_rebuild_creates_new_generation_and_api_shape(clean_db):
    batch = _make_batch()
    first_id = set_repo.ensure_build_started(batch["id"], ACTOR)
    _drain_build()
    second_id = set_repo.start_rebuild(batch["id"], ACTOR)
    _drain_build()
    first = set_repo.get_set(first_id)
    second = set_repo.get_set(second_id)
    assert second["generation"] == first["generation"] + 1
    assert second["status"] == IndexStatus.ACTIVE
    assert first["status"] == IndexStatus.RETIRED

    listing = set_repo.list_sets(batch["id"], 10, 0)
    assert {row["id"] for row in listing} == {first_id, second_id}
    assert all("build_claim" not in row and "build_lease_ms" not in row for row in listing)
