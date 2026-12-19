// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// The Lean proofs job's use of the runner host's Lean Layer 1 and its Lean thread count (#1336).
module lean_layer1 {
  // What the job finds at `<store>/<key>`: the seal files, the sealed key, and the files since the seal.
  type Probe = { present: bool, keyMatches: bool, digestMatches: bool }
  // `cpu.max`: `unlimited` is `max <period>`, otherwise `quota` microseconds per `period`.
  type Quota = { unlimited: bool, quota: int, period: int }

  pure def decide(p: Probe): str =
    if (not(p.present)) "missing"
    else if (not(p.keyMatches)) "key-mismatch"
    else if (not(p.digestMatches)) "digest-mismatch"
    else "use"

  // 0 stands for "leave LEAN_NUM_THREADS unset".
  pure def threads(q: Quota): int =
    if (q.unlimited or q.period == 0) 0
    else if (q.quota / q.period == 0) 1
    else q.quota / q.period

  // The CLI reads the facts lazily: an absent tree has no key to compare, and the digest is only
  // computed for a tree sealed with the job's key.
  pure def realizable(p: Probe): bool = and {
    p.keyMatches implies p.present,
    p.digestMatches implies p.keyMatches,
  }

  pure def probe(present: bool, keyMatches: bool, digestMatches: bool): Probe =
    { present: present, keyMatches: keyMatches, digestMatches: digestMatches }
  pure def quota(unlimited: bool, q: int, period: int): Quota = { unlimited: unlimited, quota: q, period: period }

  // Each case pairs a probe with a quota, so one trace covers every decision and every thread rule.
  pure val cases = [
    { probe: probe(true, true, true), quota: quota(false, 350000, 100000) },
    { probe: probe(false, false, false), quota: quota(true, 0, 100000) },
    { probe: probe(true, false, false), quota: quota(false, 50000, 100000) },
    { probe: probe(true, true, false), quota: quota(false, 400000, 100000) },
    { probe: probe(true, true, true), quota: quota(false, 100000, 100000) },
    { probe: probe(true, true, true), quota: quota(false, 350000, 0) },
  ]

  var index: int
  var current: { probe: Probe, quota: Quota }
  var decision: str
  var leanThreads: int

  action visit(i: int): bool = all {
    index' = i,
    current' = cases[i],
    decision' = decide(cases[i].probe),
    leanThreads' = threads(cases[i].quota),
  }
  action init = visit(0)
  action step = visit((index + 1) % cases.length())

  // The rules, stated without the decision order of `decide` and `threads`.
  val usesOnlyVerified = (decision == "use") == and {
    current.probe.present, current.probe.keyMatches, current.probe.digestMatches,
  }
  val failsClosed = decision != "use" implies Set("missing", "key-mismatch", "digest-mismatch").contains(decision)
  val threadsWithinQuota = and {
    (current.quota.unlimited or current.quota.period == 0) iff leanThreads == 0,
    leanThreads > 0 implies and {
      leanThreads >= 1,
      leanThreads == 1 or leanThreads * current.quota.period <= current.quota.quota,
      (leanThreads + 1) * current.quota.period > current.quota.quota,
    },
  }
  val covered = and {
    Set("use", "missing", "key-mismatch", "digest-mismatch").forall(d => cases.indices().exists(i => decide(cases[i].probe) == d)),
    Set(0, 1, 3, 4).forall(n => cases.indices().exists(i => threads(cases[i].quota) == n)),
  }
  val safe = and { covered, realizable(current.probe), usesOnlyVerified, failsClosed, threadsWithinQuota }

  run decisionsTest = init
    .then(all { assert(decision == "use" and leanThreads == 3), step })
    .then(all { assert(decision == "missing" and leanThreads == 0), step })
    .then(all { assert(decision == "key-mismatch" and leanThreads == 1), step })
    .then(all { assert(decision == "digest-mismatch" and leanThreads == 4), step })
    .then(all { assert(decision == "use" and leanThreads == 1), step })
    .then(all { assert(decision == "use" and leanThreads == 0), step })
}
