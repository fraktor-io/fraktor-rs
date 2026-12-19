// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// Whether heavy-dispatch.yml starts the hourly heavy run of main (#1349).
// tools/xtask/workflows-domain/src/heavy.rs is the Rust decision; `xtask heavy-due decide` replays it 1:1.
module heavy_dispatch {
  type Case = { last: str, head: str, minutes: int }

  pure val interval = 55
  // The first run, then every last outcome and head at one minute before and at the interval.
  pure val cases: List[Case] = [
    { last: "none", head: "same", minutes: 0 },
    { last: "running", head: "same", minutes: 54 }, { last: "running", head: "same", minutes: 55 },
    { last: "running", head: "changed", minutes: 54 }, { last: "running", head: "changed", minutes: 55 },
    { last: "succeeded", head: "same", minutes: 54 }, { last: "succeeded", head: "same", minutes: 55 },
    { last: "succeeded", head: "changed", minutes: 54 }, { last: "succeeded", head: "changed", minutes: 55 },
    { last: "failed", head: "same", minutes: 54 }, { last: "failed", head: "same", minutes: 55 },
    { last: "failed", head: "changed", minutes: 54 }, { last: "failed", head: "changed", minutes: 55 },
  ]
  pure val caseCount = 13

  pure def due(c: Case): bool =
    if (c.last == "none") true
    else if (c.minutes < interval) false
    else if (c.last == "running") false
    else if (c.last == "failed") true
    else c.head == "changed"

  // The properties, stated without the decision order of `due`.
  pure def sound(c: Case, d: bool): bool = and {
    c.last == "none" implies d,
    (c.last != "none" and c.minutes < interval) implies not(d),
    c.last == "running" implies not(d),
    (c.last == "succeeded" and c.head == "same") implies not(d),
    (c.last == "succeeded" and c.head == "changed" and c.minutes >= interval) implies d,
    (c.last == "failed" and c.minutes >= interval) implies d,
  }

  // One round of heavy-dispatch.yml is decide, dispatch and settle. Two rounds start within one interval, as two
  // pushes a few seconds apart do. GitHub accepts a dispatch before it lists the run, so `unlisted` is the run a
  // round started that no reader of the listing can see yet.
  pure val rounds = Set("a", "b")
  // "serial" is the workflow. The other two are broken copies for the negative controls: "per-run-group" gives
  // every round a concurrency group of its own, and "no-settle" ends a round as soon as its dispatch is accepted.
  var mode: str
  var holder: str
  var phase: str -> str
  var listed: int
  var unlisted: int
  // A round gave up waiting for its run to be listed. `single` no longer holds from then on.
  var gaveUp: bool

  var index: int
  var current: Case
  var verdict: bool
  var act: str

  // What a round reads: the listing shows a run started in this interval, or no hourly run at all.
  def seen: Case = { last: if (listed > 0) "running" else "none", head: "same", minutes: 0 }
  // At most one run starts in this interval, listed or not, unless a round gave up on a run GitHub then listed
  // anyway: `xtask heavy-due settle` reads the listing 36 times over three minutes and cannot tell a late run from a
  // lost one.
  val single = gaveUp or listed + unlisted <= 1

  action visit(i: int): bool = all {
    index' = i,
    current' = cases[i],
    verdict' = due(cases[i]),
    act' = "visit",
    mode' = mode, holder' = holder, phase' = phase, listed' = listed, unlisted' = unlisted, gaveUp' = gaveUp,
  }
  action decide(r: str): bool = all {
    phase.get(r) == "waiting",
    mode == "per-run-group" or holder == "none",
    current' = seen,
    verdict' = due(seen),
    act' = "decide",
    phase' = phase.set(r, if (due(seen)) "due" else "done"),
    holder' = if (due(seen) and mode != "per-run-group") r else holder,
    index' = index, mode' = mode, listed' = listed, unlisted' = unlisted, gaveUp' = gaveUp,
  }
  action dispatch(r: str): bool = all {
    phase.get(r) == "due",
    phase' = phase.set(r, "sent"),
    unlisted' = unlisted + 1,
    act' = "dispatch",
    index' = index, current' = current, verdict' = verdict, mode' = mode, holder' = holder, listed' = listed,
    gaveUp' = gaveUp,
  }
  action list: bool = all {
    unlisted > 0,
    unlisted' = unlisted - 1,
    listed' = listed + 1,
    act' = "list",
    index' = index, current' = current, verdict' = verdict, mode' = mode, holder' = holder, phase' = phase,
    gaveUp' = gaveUp,
  }
  // The round ends once the next round would skip: the listing shows the run this round started.
  action settle(r: str): bool = all {
    phase.get(r) == "sent",
    mode == "no-settle" or not(due(seen)),
    current' = seen,
    verdict' = due(seen),
    act' = "settle",
    phase' = phase.set(r, "done"),
    holder' = if (holder == r) "none" else holder,
    index' = index, mode' = mode, listed' = listed, unlisted' = unlisted, gaveUp' = gaveUp,
  }
  // settle gives up on a run that is still not listed: the round fails and the next round starts a run. The run
  // stays `unlisted`, because GitHub may list it later, and then two runs have started.
  action lose(r: str): bool = all {
    phase.get(r) == "sent",
    unlisted > 0,
    gaveUp' = true,
    act' = "lose",
    phase' = phase.set(r, "done"),
    holder' = if (holder == r) "none" else holder,
    index' = index, current' = current, verdict' = verdict, mode' = mode, listed' = listed, unlisted' = unlisted,
  }

  action initWith(m: str): bool = all {
    index' = 0,
    current' = cases[0],
    verdict' = due(cases[0]),
    act' = "visit",
    mode' = m,
    holder' = "none",
    phase' = rounds.mapBy(_ => "waiting"),
    listed' = 0,
    unlisted' = 0,
    gaveUp' = false,
  }
  action init = initWith("serial")
  // The walk over the decision table, which `xtask heavy-due decide` replays.
  action walk = visit((index + 1) % caseCount)
  action round = any {
    nondet r = rounds.oneOf()
    any { decide(r), dispatch(r), settle(r), lose(r) },
    list,
  }
  action step = any { walk, round }

  val table = 0.to(caseCount - 1).forall(i => sound(cases[i], due(cases[i])))
  val safe = and { table, sound(current, verdict), single }

  run firstRunTest = init.then(all { assert(verdict), walk }).then(all { assert(not(verdict)), walk }).expect(safe)

  // The second round reads the run the first one started as running and skips.
  run serialRoundTest = init
    .then(decide("a")).then(dispatch("a")).then(list).then(settle("a"))
    .then(decide("b"))
    .expect(phase.get("b") == "done" and not(verdict) and safe)

  // The exception `single` names: a round gives up, the next starts a run, and GitHub lists both.
  run lateListingAfterGivingUpStartsTwoRunsTest = init
    .then(decide("a")).then(dispatch("a")).then(lose("a"))
    .then(decide("b")).then(dispatch("b")).then(list).then(list)
    .expect(gaveUp and listed == 2 and safe)

  // Negative controls: each broken copy starts two runs in one interval.
  run perRunGroupStartsTwoRunsTest = initWith("per-run-group")
    .then(decide("a")).then(decide("b")).then(dispatch("a")).then(dispatch("b"))
    .expect(not(single))
  run roundEndsBeforeTheRunIsListedTest = initWith("no-settle")
    .then(decide("a")).then(dispatch("a")).then(settle("a")).then(decide("b")).then(dispatch("b"))
    .expect(not(single))
}
