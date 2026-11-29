import logging

from src.database import engine
from src.domain.engine import compute
from src.domain.inputs import Payload
from src.encoding import canonical
from src.repositories.index_sets import get_set
from src.repositories.runs import claim_next, finish


logger = logging.getLogger(__name__)


def execute_next() -> bool:
    claimed = claim_next()
    if claimed is None:
        return False
    run_id, claim, actor, payload, index_set_id = claimed
    try:
        evidence = compute(Payload.model_validate(payload), engine, index_set_id)
        index_set = get_set(index_set_id)
        evidence["index_set"] = {
            "id": index_set_id,
            "generation": index_set["generation"],
            "score_checksum": index_set["score_checksum"],
            "status": index_set["status"],
        }
        canonical(evidence)
    except Exception:
        logger.exception("Domain calculation failed for run %s", run_id)
        finish(run_id, claim, actor, error="Business calculation failed. See worker logs.")
    else:
        if not finish(run_id, claim, actor, evidence=evidence):
            logger.warning("Ignoring result for expired claim on %s", run_id)
    return True
