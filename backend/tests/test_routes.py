from fastapi.testclient import TestClient

from src.constants import IndexStatus
from src.main import app
from src.repositories import index_sets as set_repo
from src.repositories.batches import create_batch
from src.domain.fixtures import SAMPLE
from src.domain.inputs import Payload
from src.security.tokens import issue
from src.services.indexing import run_build_pass


client = TestClient(app)
ACTOR = "operator@demo.local"


def _auth():
    return {"Authorization": f"Bearer {issue(ACTOR)}"}


def _drain():
    for _ in range(500):
        if run_build_pass() is None:
            break
        # 单 pass 即可完成小样本构建
        break


def test_index_set_endpoints_and_run_traceability(clean_db):
    batch = create_batch(
        "接口批次", Payload.model_validate(SAMPLE).model_dump(mode="json"), ACTOR,
    )

    # 首次联检触发构建
    response = client.post("/api/runs", json={"input_id": batch["id"]}, headers=_auth())
    assert response.status_code == 202
    _drain()

    listing = client.get(f"/api/index-sets?input_id={batch['id']}", headers=_auth())
    assert listing.status_code == 200
    items = listing.json()["items"]
    assert len(items) == 1
    first_set = items[0]
    assert first_set["status"] == IndexStatus.ACTIVE
    assert "build_claim" not in first_set

    detail = client.get(f"/api/index-sets/{first_set['id']}", headers=_auth())
    assert detail.status_code == 200
    assert detail.json()["generation"] == 1

    # 跑联检并确认 run 详情可查到所用索引集
    client.post("/api/runs", json={"input_id": batch["id"]}, headers=_auth())
    from src.services.execution import execute_next
    while execute_next():
        pass

    runs_resp = client.get("/api/runs", headers=_auth()).json()["items"]
    succeeded = next(row for row in runs_resp if row["status"] == "succeeded")
    run_detail = client.get(f"/api/runs/{succeeded['id']}", headers=_auth()).json()
    assert run_detail["index_set_id"] == first_set["id"]
    assert run_detail["index_generation"] == 1
    assert run_detail["index_score_checksum"] == first_set["score_checksum"]
    assert run_detail["evidence"]["index_set"]["id"] == first_set["id"]

    # 显式重建产生新一代
    rebuild = client.post(
        "/api/index-sets/rebuild", json={"input_id": batch["id"]}, headers=_auth()
    )
    assert rebuild.status_code == 202
    second_id = rebuild.json()["index_set_id"]
    assert second_id != first_set["id"]
    _drain()

    generations = client.get(f"/api/index-sets?input_id={batch['id']}", headers=_auth()).json()
    statuses = {row["id"]: row["status"] for row in generations["items"]}
    assert statuses[second_id] == IndexStatus.ACTIVE
    assert statuses[first_set["id"]] == IndexStatus.RETIRED

    # viewer 不能触发重建
    viewer_headers = {"Authorization": f"Bearer {issue('viewer@demo.local')}"}
    forbidden = client.post(
        "/api/index-sets/rebuild", json={"input_id": batch["id"]}, headers=viewer_headers,
    )
    assert forbidden.status_code == 403

    # 未知索引集返回 404
    missing = client.get(
        "/api/index-sets/00000000-0000-0000-0000-000000000000", headers=_auth(),
    )
    assert missing.status_code == 404


def test_rebuild_requires_known_batch(clean_db):
    response = client.post(
        "/api/index-sets/rebuild",
        json={"input_id": "00000000-0000-0000-0000-000000000000"},
        headers=_auth(),
    )
    assert response.status_code == 404
