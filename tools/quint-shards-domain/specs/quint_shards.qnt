// spec-kind: boundary
// How the seven Quint Verify PR shards share one plan (#2620), the model of
// tools/quint-shards-domain. The detector (`Detect Quint Changes` in
// .github/workflows/quint-verify.yml) fixes the plan with
// scripts/quint_pr_shards.py (checks_all, partition, fingerprint) and the
// shards to leave out with scripts/quint_empty_shards.py (empty_shards). Each
// shard job recomputes the plan from its own checkout, accepts the published
// one only when they agree (validate), and then runs the action on its specs
// or is left out. The gate fails when a shard job fails.
// Specs are 0..N-1 and a split maps each spec to its shard 0..6: the
// registered-weight LPT split of scripts/mbt_registry.py, which this model
// takes as given. The plan is that split and whether every spec is checked.
// quint_shards_three is what Apalache checks; quint_shards_seven holds the
// fixed runs that the MBT replay reads.
module quint_shards {
  const N: int
  pure val SPECS = 0.to(N - 1)
  pure val SHARDS = 0.to(6)

  type Plan = { every: bool, split: int -> int }

  // checks_all: a registration, planner file or workflow change checks every spec.
  pure def checksAll(registry: bool, workflow: bool): bool = registry or workflow

  // validate: the plan a job receives agrees with the one it recomputed.
  pure def agrees(planned: Plan, mine: Plan): bool =
    planned.every == mine.every and SPECS.forall(i => planned.split.get(i) == mine.split.get(i))

  // empty_shards: no shard is empty when every spec is selected (the action's fallback included).
  pure def emptyShards(split: int -> int, selected: Set[int]): Set[int] =
    if (SPECS.subseteq(selected)) Set()
    else SHARDS.filter(s => selected.forall(i => split.get(i) != s))

  // The specs the action checks: all of them when every spec is checked, else the ones it selects.
  pure def required(every: bool, selected: Set[int]): Set[int] = if (every) SPECS else selected

  // The run's inputs.
  var registry: bool
  var workflow: bool
  var split: int -> int
  var selected: Set[int]
  // The optional checkout of the pinned selector worked.
  var fetched: bool
  // The detector's outputs.
  var detected: bool
  var published: Plan
  var mask: Set[int]
  // Each shard job: "waiting", "rejected", "skipped" or "ran", and what the last one saw.
  var jobs: int -> str
  var seen: { shard: int, received: bool, plan: Plan, mine: Plan }
  // How many shard jobs checked each spec.
  var verified: int -> int
  var gate: str

  action start(r: bool, w: bool, s: int -> int, sel: Set[int], f: bool): bool = all {
    registry' = r,
    workflow' = w,
    split' = s,
    selected' = sel,
    fetched' = f,
    detected' = false,
    published' = { every: false, split: s },
    mask' = Set(),
    jobs' = SHARDS.mapBy(_ => "waiting"),
    seen' = { shard: -1, received: false, plan: { every: false, split: s }, mine: { every: false, split: s } },
    verified' = SPECS.mapBy(_ => 0),
    gate' = "pending",
  }

  // Detect Quint Changes: the plan, and the shards to leave out. Leaving out
  // needs the optional checkout and no registration, planner file or
  // workflow change.
  action detect = all {
    not(detected),
    val every = checksAll(registry, workflow)
    all {
      detected' = true,
      published' = { every: every, split: split },
      mask' = if (fetched and not(every)) emptyShards(split, selected) else Set(),
      registry' = registry, workflow' = workflow, split' = split, selected' = selected, fetched' = fetched,
      jobs' = jobs, seen' = seen, verified' = verified, gate' = gate,
    },
  }

  // Shard job k. It recomputes the plan from its checkout: `sameBase` is
  // false when it compares with another base than the detector did. The
  // plan reaches it unless `received` is false (an empty PLAN), and an
  // altered plan is `received` with `altered` in place of the published one.
  action shard(k: int, sameBase: bool, received: bool, altered: Plan): bool = all {
    detected,
    jobs.get(k) == "waiting",
    val view = checksAll(registry, workflow) == sameBase
    val mine = { every: view, split: split }
    val accepted = received and agrees(altered, mine)
    val status = if (not(accepted)) "rejected" else if (mask.contains(k)) "skipped" else "ran"
    val checks = if (status == "ran") required(mine.every, selected).filter(i => mine.split.get(i) == k) else Set()
    all {
      jobs' = jobs.set(k, status),
      seen' = { shard: k, received: received, plan: altered, mine: mine },
      verified' = SPECS.mapBy(i => verified.get(i) + (if (checks.contains(i)) 1 else 0)),
      registry' = registry, workflow' = workflow, split' = split, selected' = selected, fetched' = fetched,
      detected' = detected, published' = published, mask' = mask, gate' = gate,
    },
  }

  // Quint Verify Gate, once every shard job ended.
  action finish = all {
    detected,
    gate == "pending",
    SHARDS.forall(k => jobs.get(k) != "waiting"),
    gate' = if (SHARDS.exists(k => jobs.get(k) == "rejected")) "failure" else "success",
    registry' = registry, workflow' = workflow, split' = split, selected' = selected, fetched' = fetched,
    detected' = detected, published' = published, mask' = mask, jobs' = jobs, seen' = seen, verified' = verified,
  }

  // The run is over: nothing changes any more.
  action ended = all {
    gate != "pending",
    registry' = registry, workflow' = workflow, split' = split, selected' = selected, fetched' = fetched,
    detected' = detected, published' = published, mask' = mask, jobs' = jobs, seen' = seen, verified' = verified,
    gate' = gate,
  }

  action initWith(s: int -> int): bool = all {
    nondet r = Set(false, true).oneOf()
    nondet w = Set(false, true).oneOf()
    nondet sel = SPECS.powerset().oneOf()
    nondet f = Set(false, true).oneOf()
    start(r, w, s, sel, f),
  }

  action step = any {
    detect,
    finish,
    ended,
    all {
      detected,
      val waiting = SHARDS.filter(j => jobs.get(j) == "waiting")
      nondet k = waiting.oneOf()
      nondet sameBase = Set(false, true).oneOf()
      nondet received = Set(false, true).oneOf()
      nondet tamper = Set(false, true).oneOf()
      nondet spec = SPECS.oneOf()
      nondet target = SHARDS.oneOf()
      val altered = if (tamper) { every: published.every, split: published.split.set(spec, target) } else published
      shard(k, sameBase, received, altered),
    },
  }

  val allSpecs = checksAll(registry, workflow)

  // The plan is the given split and whether every spec is checked: nothing moves a spec.
  val plansTheSplit = detected implies published == { every: allSpecs, split: split }
  // A shard job goes on only when it received the detector's plan, unaltered, and recomputed the same one
  // from its own checkout.
  val acceptsOnlyThePublishedPlan = (seen.shard >= 0 and jobs.get(seen.shard) != "rejected") implies
    (seen.received and seen.plan == published and seen.mine == published)
  // A shard left out holds no spec the run must check.
  val leftOutHoldsNothingRequired = SHARDS.forall(k =>
    jobs.get(k) == "skipped" implies required(allSpecs, selected).forall(i => published.split.get(i) != k))
  // No spec is checked twice.
  val checkedAtMostOnce = SPECS.forall(i => verified.get(i) <= 1)
  // A passing gate means every spec the run must check was checked.
  val passMeansChecked = gate == "success" implies required(allSpecs, selected).forall(i => verified.get(i) == 1)
  // A rejected plan fails the gate.
  val rejectionFails = (gate != "pending" and SHARDS.exists(k => jobs.get(k) == "rejected")) implies gate == "failure"

  val invariant = and {
    plansTheSplit,
    acceptsOnlyThePublishedPlan,
    leftOutHoldsNothingRequired,
    checkedAtMostOnce,
    passMeansChecked,
    rejectionFails,
  }
}

// What Apalache checks: every split of three specs over the seven shards (two specs
// in one shard, shards with none, a spec in the seventh), up to the gate at 9 steps.
// It takes 10.8 s at 9 steps on the Mac, against >300 s with seven specs.
module quint_shards_three {
  import quint_shards(N = 3).*

  action init = all {
    nondet s = SPECS.setOfMaps(SHARDS).oneOf()
    initWith(s),
  }
}

// Fixed runs with one spec in each of the seven shards, replayed by
// tests/quint_shards_replay_test.rs.
module quint_shards_seven {
  import quint_shards(N = 7).*

  // Choose each spec's shard independently rather than enumerating 7^7 maps in setOfMaps.
  action init = all {
    nondet s0 = SHARDS.oneOf()
    nondet s1 = SHARDS.oneOf()
    nondet s2 = SHARDS.oneOf()
    nondet s3 = SHARDS.oneOf()
    nondet s4 = SHARDS.oneOf()
    nondet s5 = SHARDS.oneOf()
    nondet s6 = SHARDS.oneOf()
    initWith(Map(0 -> s0, 1 -> s1, 2 -> s2, 3 -> s3, 4 -> s4, 5 -> s5, 6 -> s6)),
  }

  pure val given = Map(0 -> 0, 1 -> 1, 2 -> 2, 3 -> 3, 4 -> 4, 5 -> 5, 6 -> 6)
  pure val regular = { every: false, split: given }
  pure val whole = { every: true, split: given }

  // A .qnt change that selects spec 6 leaves out the six shards without it, and runs the seventh.
  run leaveOutTest =
    start(false, false, given, Set(6), true)
      .then(detect)
      .then(shard(0, true, true, regular))
      .then(shard(1, true, true, regular))
      .then(shard(2, true, true, regular))
      .then(shard(3, true, true, regular))
      .then(shard(4, true, true, regular))
      .then(shard(5, true, true, regular))
      .then(shard(6, true, true, regular))
      .then(finish)
      .expect(gate == "success" and mask == Set(0, 1, 2, 3, 4, 5) and jobs.get(6) == "ran" and verified.get(6) == 1)

  // Without the optional checkout no shard is left out.
  run noCheckoutTest =
    start(false, false, given, Set(6), false)
      .then(detect)
      .then(shard(0, true, true, regular))
      .then(shard(1, true, true, regular))
      .then(shard(2, true, true, regular))
      .then(shard(3, true, true, regular))
      .then(shard(4, true, true, regular))
      .then(shard(5, true, true, regular))
      .then(shard(6, true, true, regular))
      .then(finish)
      .expect(gate == "success" and mask == Set() and SHARDS.forall(k => jobs.get(k) == "ran"))

  // A workflow change checks every spec, each on its own shard, and leaves no shard out.
  run everyTest =
    start(false, true, given, Set(6), true)
      .then(detect)
      .then(shard(0, true, true, whole))
      .then(shard(1, true, true, whole))
      .then(shard(2, true, true, whole))
      .then(shard(3, true, true, whole))
      .then(shard(4, true, true, whole))
      .then(shard(5, true, true, whole))
      .then(shard(6, true, true, whole))
      .then(finish)
      .expect(gate == "success" and mask == Set() and published == whole and SPECS.forall(i => verified.get(i) == 1))

  // Every spec selected: no shard is left out.
  run allSelectedTest =
    start(false, false, given, SPECS, true)
      .then(detect)
      .then(shard(0, true, true, regular))
      .then(shard(1, true, true, regular))
      .then(shard(2, true, true, regular))
      .then(shard(3, true, true, regular))
      .then(shard(4, true, true, regular))
      .then(shard(5, true, true, regular))
      .then(shard(6, true, true, regular))
      .then(finish)
      .expect(gate == "success" and mask == Set() and SPECS.forall(i => verified.get(i) == 1))

  // Every spec selected with specs 5 and 6 sharing the seventh shard: the sixth holds none and still runs.
  pure val shared = given.set(5, 6)
  run allSelectedSharedTest =
    start(false, false, shared, SPECS, true)
      .then(detect)
      .then(shard(0, true, true, { every: false, split: shared }))
      .then(shard(1, true, true, { every: false, split: shared }))
      .then(shard(2, true, true, { every: false, split: shared }))
      .then(shard(3, true, true, { every: false, split: shared }))
      .then(shard(4, true, true, { every: false, split: shared }))
      .then(shard(5, true, true, { every: false, split: shared }))
      .then(shard(6, true, true, { every: false, split: shared }))
      .then(finish)
      .expect(gate == "success" and mask == Set() and jobs.get(5) == "ran" and SPECS.forall(i => verified.get(i) == 1))

  // A job on another base computes another plan and rejects the published one.
  run anotherBaseTest =
    start(true, false, given, Set(6), true)
      .then(detect)
      .then(shard(0, false, true, whole))
      .then(shard(1, true, true, whole))
      .then(shard(2, true, true, whole))
      .then(shard(3, true, true, whole))
      .then(shard(4, true, true, whole))
      .then(shard(5, true, true, whole))
      .then(shard(6, true, true, whole))
      .then(finish)
      .expect(gate == "failure" and jobs.get(0) == "rejected" and verified.get(0) == 0)

  // A job that receives no plan rejects, and its spec goes unchecked: the gate fails.
  run lostPlanTest =
    start(true, false, given, Set(6), true)
      .then(detect)
      .then(shard(0, true, true, whole))
      .then(shard(1, true, true, whole))
      .then(shard(2, true, true, whole))
      .then(shard(3, true, false, whole))
      .then(shard(4, true, true, whole))
      .then(shard(5, true, true, whole))
      .then(shard(6, true, true, whole))
      .then(finish)
      .expect(gate == "failure" and jobs.get(3) == "rejected" and verified.get(3) == 0)

  // A job that receives a plan with one spec moved rejects it: the gate fails.
  run alteredPlanTest =
    start(true, false, given, Set(6), true)
      .then(detect)
      .then(shard(0, true, true, whole))
      .then(shard(1, true, true, whole))
      .then(shard(2, true, true, { every: true, split: given.set(2, 3) }))
      .then(shard(3, true, true, whole))
      .then(shard(4, true, true, whole))
      .then(shard(5, true, true, whole))
      .then(shard(6, true, true, whole))
      .then(finish)
      .expect(gate == "failure" and jobs.get(2) == "rejected" and verified.get(2) == 0)
}
