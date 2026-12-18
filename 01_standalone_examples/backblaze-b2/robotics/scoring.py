"""Scoring: join predictions to labels by episode ID, never by position."""

from __future__ import annotations

from .fixture import ASSISTED, AUTONOMOUS

SCORING_CONFIG = {"metric": "accuracy", "positive_class": ASSISTED, "join": "episode_id"}


class ScoringError(ValueError):
    pass


def _index(rows, key, what):
    out = {}
    for r in rows:
        eid = r["episode_id"]
        if eid in out:
            raise ScoringError(f"duplicate {what} for {eid}")
        out[eid] = r[key]
    return out


def score(predictions: list[dict], labels: list[dict], episode_ids: list[str]) -> dict:
    """predictions: {"episode_id", "predicted": "assisted"|"autonomous"};
    labels: {"episode_id", "label"}; episode_ids: the exact evaluation set."""
    if len(set(episode_ids)) != len(episode_ids):
        raise ScoringError("evaluation set lists an episode twice")
    preds = _index(predictions, "predicted", "prediction")
    truth = _index(labels, "label", "label")
    expected = set(episode_ids)
    for what, got in (("predictions", set(preds)), ("labels", set(truth))):
        if got != expected:
            missing, extra = sorted(expected - got), sorted(got - expected)
            raise ScoringError(f"{what} do not match the evaluation set: missing {missing}, unexpected {extra}")
    for eid in episode_ids:
        for what, value in (("prediction", preds[eid]), ("label", truth[eid])):
            if value not in (ASSISTED, AUTONOMOUS):
                raise ScoringError(f"{what} for {eid} is {value!r}")

    rows = [{"episode_id": eid, "predicted": preds[eid], "label": truth[eid],
             "correct": preds[eid] == truth[eid]} for eid in sorted(episode_ids)]
    correct = sum(r["correct"] for r in rows)
    return {"correct": correct, "total": len(rows), "accuracy": correct / len(rows), "per_episode": rows}
