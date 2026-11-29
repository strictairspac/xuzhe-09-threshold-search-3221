from .inputs import Payload


def compare(payload: Payload, indexed: dict, baseline: list[dict]) -> dict:
    verified = indexed["clips"] == baseline
    if not verified:
        raise RuntimeError("indexed threshold selection differs from the SQL reference ranking")
    return {
        "recording_batch": payload.recording_batch,
        "weights": payload.weights.model_dump(),
        "top_k": payload.top_k,
        "reference_verified": verified,
        "reference_clip_count": len(payload.clips),
        "reference_ranked_codes": [clip["code"] for clip in baseline],
        **indexed,
    }
