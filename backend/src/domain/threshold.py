from .indexes import ClipIndexes
from .inputs import DIMENSIONS


def by_rank(candidate: dict) -> tuple[int, str]:
    return -candidate["total"], candidate["code"]


def search(indexes: ClipIndexes, weights: dict, clip_count: int, top_k: int) -> dict:
    cursors = {dimension: None for dimension in DIMENSIONS if weights[dimension]}
    candidates = {}
    rounds = []
    for rank in range(1, clip_count + 1):
        new_clips = []
        upper_bound = 0
        for dimension, cursor in cursors.items():
            score, code = indexes.next_item(dimension, cursor)
            cursors[dimension] = (score, code)
            upper_bound += score * weights[dimension]
            if code in candidates:
                continue

            scores = indexes.by_code(code)
            label = code.decode("ascii")
            candidates[code] = {
                "code": label,
                "scores": scores,
                "total": sum(scores[dimension] * weights[dimension] for dimension in DIMENSIONS),
            }
            new_clips.append(label)

        winners = sorted(candidates.values(), key=by_rank)[:top_k]
        cutoff = winners[-1]["total"] if len(winners) == top_k else None
        rounds.append({
            "depth": rank,
            "unseen_upper_bound": upper_bound,
            "kth_score": cutoff,
            "new_clips": new_clips,
        })
        if len(candidates) == clip_count:
            reason = "all_clips_scored"
            break
        if cutoff is not None and cutoff > upper_bound:
            reason = "strict_upper_bound"
            break

    return {
        "clips": winners,
        "stop_reason": reason,
        "depth": len(rounds),
        "sorted_reads": len(rounds) * len(cursors),
        "point_lookups": len(candidates),
        "unscored_clips": clip_count - len(candidates),
        "trace": rounds,
    }
