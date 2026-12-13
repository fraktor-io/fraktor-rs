# SPDX-License-Identifier: Apache-2.0
"""Candidate enforcement policy and replay-selection checks for report_qnt_gaps.py."""

from mbt_test_selection import Replay, read_lists, replay_gaps
from mbt_test_sharding import owned_by_shard, shard_context

EVIDENCE_LABELS = {
    "reach": "到達",
    "quint": "Quint の変異検出",
    "rust": "Rust の変異拒否",
    "before_fix": "修正前の失敗",
}
REQUIRED_EVIDENCE = ("reach", "quint", "rust")
CANDIDATE_GAPS = "必須化候補で未充足の証跡"
CANDIDATE_SELECTION = "必須化候補で選ばれない再生"


def has_text(row, *keys):
    return all(isinstance(row.get(key), str) and row[key].strip() for key in keys)


def tracked(target):
    return type(target.tracking_issue) is int and target.tracking_issue > 0


def pending_kind(name, check, kind):
    if check.structure_gap is not None:
        return False
    evidence = check.target.evidence
    if not has_text(evidence, "operation", "observation"):
        return False
    reasons = evidence.get("pending", {})
    if not has_text(reasons, kind):
        return False
    record = evidence.get(kind, {})
    if record:
        if has_text(record, "url"):
            return False
        if kind in ("quint", "rust", "before_fix") and has_text(record, "target") and record["target"] != name:
            return False
    if kind == "before_fix":
        return tracked(check.target) or any(
            has_text(reasons, req) and check.evidence_gaps[req] is not None for req in REQUIRED_EVIDENCE
        )
    return True


def candidate_gaps(name, check, previous):
    changed = previous is None or check.changed_from(previous)
    gaps = check.evidence_gaps
    required, known = [], []
    for kind in REQUIRED_EVIDENCE:
        if gaps[kind] is not None:
            item = f"{EVIDENCE_LABELS[kind]} {gaps[kind]}"
            regressed = previous is not None and previous.evidence_gaps[kind] is None
            if regressed:
                required.append(item)
            elif pending_kind(name, check, kind):
                continue
            elif changed or gaps[kind] != previous.evidence_gaps[kind]:
                required.append(item)
            elif tracked(check.target):
                known.append(item)
            else:
                required.append(f"{item}。基点からの不足の追跡先がない")
    if gaps["before_fix"] is not None:
        was_pending = previous is not None and pending_kind(name, previous, "before_fix")
        if previous is not None and previous.evidence_gaps["before_fix"] is None:
            required.append("修正前の失敗の証跡を失った")
        elif (changed or was_pending) and not pending_kind(name, check, "before_fix"):
            required.append("修正前の失敗の証跡か、未測の理由と追跡先が必要")
    return required, known


def candidate_sections(checks, baseline):
    sections = {CANDIDATE_GAPS: [], "基点からある未充足": []}
    for name, check in checks.items():
        required, known = candidate_gaps(name, check, baseline.get(name))
        for title, gaps in zip(sections, (required, known)):
            if gaps:
                sections[title].append(f"{check.target.describe(name)}。{'。'.join(gaps)}")
    return sections


def candidate_selection(checks, baseline, job, directory):
    lists = read_lists(directory, job)
    shard, owners = shard_context(lists)
    failures = []
    for name, check in checks.items():
        previous = baseline.get(name)
        changed = previous is None or check.changed_from(previous)
        for kind, (replay_id, row) in check.replays.items():
            if row.get("job") != job:
                continue
            if not changed and previous.evidence_gaps[kind] is not None and row.get("selection_tracking_issue"):
                continue
            replay = Replay.parse(check.target.spec, replay_id, row)
            if shard is not None and not owned_by_shard(replay, lists, shard, owners):
                continue
            for gap in replay_gaps(replay, lists):
                failures.append(f"`{name}` {EVIDENCE_LABELS[kind]}の再生 `{replay_id}`。{gap}")
    return {CANDIDATE_SELECTION: failures}
