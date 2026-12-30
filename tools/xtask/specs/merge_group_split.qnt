// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// Pekko counterpart: none. This models the CI of this repository only; no code of Apache Pekko
// v2.0.0 corresponds to it.
// The split build of `merge-group-tests` (#2177), for each number of jobs that the repository
// variable `MERGE_GROUP_TEST_SHARDS` may give. Each job builds its part of the test executables and
// runs all it built. Before that it asks whether all parts and the examples together are what
// `cargo test --workspace` builds. The jobs share no result: each one judges the whole split
// itself. `scenario` breaks the split in one way, or in none.
// `specs/boundary/merge_group_shards_boundary.qnt` has the variable and the gate of the jobs.
module merge_group_split {
  // `kind`: "lib" and "test" are test executables a shard can select, "other" is one it cannot,
  // "example" is an example and "example-test" the same example built as a test executable.
  // `package` tells the targets of one name apart.
  type Target = { name: str, kind: str, package: str, features: str }
  // Shard `shard` builds `target`.
  type Build = { target: Target, shard: int }
  type Facts = { suites: int, missing: int, extra: int, builtTwice: int, unsupported: int }
  type World = {
    scenario: str, count: int, builds: Set[Build], facts: Facts, verdict: str,
    // The phase of each job, and "none" above `count`.
    phases: int -> str, ran: Set[Build], gate: str,
  }

  pure def target(name: str, kind: str): Target =
    { name: name, kind: kind, package: "", features: "workspace" }
  pure val unitTests = target("unit", "lib")
  // `held` is a test of the package that turns its library tests off. Its library is `heldUnit`.
  pure val held = target("held", "test")
  pure val heldUnit = target("heldUnit", "lib")
  // Several packages have a target `integration`. A shard can take that of one package only when it
  // leaves the other packages out.
  pure val packages = Set("a", "b", "c", "d")
  pure def integration(package: str): Target =
    { ...target("integration", "test"), package: package }
  pure val early = target("early", "test")
  pure val middle = target("middle", "test")
  pure val late = target("late", "test")
  pure val demo = target("demo", "example")
  pure val tool = target("tool", "other")
  pure val whole = packages.map(package => integration(package))
    .union(Set(unitTests, held, early, middle, late, demo))

  // A byte of a hash decides where no other rule does.
  pure def bucketOf(name: str): int =
    if (name == "early") 10 else if (name == "middle") 100 else 200
  pure def slotOf(package: str): int =
    if (package == "a") 0 else if (package == "b") 1 else if (package == "c") 2 else 3

  pure val counts = [2, 4, 8, 16]
  pure val jobs = 1.to(16)
  // The last shards take nothing but `integration`. With two shards, shard 2 takes it beside its
  // names.
  pure def integrationShards(count: int): int = if (count == 2) 0 else if (count == 4) 2 else 4
  pure def namedShards(count: int): int = count - integrationShards(count)
  // Shard 1 takes the buckets below this. It has the libraries and the examples too.
  pure def firstBuckets(count: int): int = if (count == 2) 192 else if (count == 4) 96 else 16

  // The solver of `quint verify` divides by a constant only.
  pure def remainder(n: int, divisor: int): int =
    if (divisor == 1) 0
    else if (divisor == 2) n % 2
    else if (divisor == 3) n % 3
    else if (divisor == 4) n % 4
    else n % 11

  pure val scenarios = [
    "whole", "name-dropped", "name-in-both", "shard-dropped", "package-not-left-out",
    "examples-forgotten", "exclusion-forgotten", "examples-as-tests", "features-narrowed",
    "empty-graph", "kind-unsupported",
  ]
  // One shard takes `integration` of every package when there are two, so none is left out.
  pure def broken(scenario: str, count: int): bool =
    scenario != "whole" and not(scenario == "package-not-left-out" and count == 2)

  pure def todayOf(scenario: str): Set[Target] =
    if (scenario == "empty-graph") Set()
    else if (scenario == "kind-unsupported") whole.union(Set(tool))
    else whole

  pure def isSuite(t: Target): bool = t.kind.in(Set("lib", "test", "other"))
  pure def suitesOf(units: Set[Target]): Set[Target] = units.filter(t => isSuite(t))

  // The shards count from 1; 0 is none.
  pure def shardOf(t: Target, count: int): int =
    if (t.kind == "lib") 1
    else if (t.kind != "test") 0
    else if (t.name == "integration") {
      if (integrationShards(count) == 0) 2
      else namedShards(count) + 1 + remainder(slotOf(t.package), integrationShards(count))
    }
    else if (t.name == "held") 2
    else if (bucketOf(t.name) < firstBuckets(count)) 1
    else 2 + remainder(bucketOf(t.name), namedShards(count) - 1)

  pure def buildsOf(scenario: str, count: int): Set[Build] = {
    val placed = suitesOf(todayOf(scenario))
      .map(t => { target: t, shard: shardOf(t, count) })
      .filter(b => b.shard != 0)
    if (scenario == "name-dropped") placed.filter(b => b.target != early)
    else if (scenario == "name-in-both") placed.union(Set({ target: late, shard: 1 }))
    else if (scenario == "shard-dropped") placed.filter(b => b.shard != count)
    else if (scenario == "package-not-left-out")
      placed.union(Set({ target: integration("a"), shard: shardOf(integration("b"), count) }))
    else if (scenario == "exclusion-forgotten") placed.union(Set({ target: heldUnit, shard: 1 }))
    else if (scenario == "features-narrowed")
      placed.map(b =>
        if (b.shard == 2) { ...b, target: { ...b.target, features: "package" } } else b)
    else placed
  }

  pure def examplesOf(scenario: str): Set[Target] =
    if (scenario == "examples-forgotten") Set()
    else if (scenario == "examples-as-tests") Set(target("demo", "example-test"))
    else todayOf(scenario).filter(t => t.kind == "example")

  pure def factsOf(scenario: str, count: int, builds: Set[Build]): Facts = {
    val today = todayOf(scenario)
    val planned = builds.map(b => b.target).union(examplesOf(scenario))
    {
      suites: suitesOf(today).size(),
      missing: today.exclude(planned).size(),
      extra: planned.exclude(today).size(),
      builtTwice: builds
        .filter(b => builds.exists(c => c.target == b.target and c.shard < b.shard))
        .map(b => b.target).size(),
      unsupported: suitesOf(today).filter(t => shardOf(t, count) == 0).size(),
    }
  }

  pure def verdictOf(facts: Facts): str =
    if (facts.suites == 0) "Empty"
    else if (facts.unsupported > 0) "Unsupported"
    else if (facts.extra > 0) "Extra"
    else if (facts.missing > 0) "Missing"
    else if (facts.builtTwice > 0) "BuiltTwice"
    else "Complete"

  pure def opened(scenario: str, count: int): World = {
    val builds = buildsOf(scenario, count)
    val facts = factsOf(scenario, count, builds)
    {
      scenario: scenario, count: count, builds: builds, facts: facts, verdict: verdictOf(facts),
      phases: jobs.mapBy(j => if (j <= count) "waiting" else "none"), ran: Set(), gate: "pending",
    }
  }

  // `check` compares the split, `pass` and `fail` end the run of all tests the job built, and
  // `cancel` stops the job, as `strategy.fail-fast` does when another one failed. An event happens
  // in any number of jobs at once: no job reads what another one did, so their order says nothing.
  type Event = { who: Set[int], name: str }
  pure val jobEvents = Set("check", "pass", "fail", "cancel")

  pure def running(phase: str): bool = phase.in(Set("waiting", "checked"))
  pure def allEnded(w: World): bool = jobs.forall(j => not(running(w.phases.get(j))))

  pure def canHappen(phase: str, name: str): bool =
    if (name == "check") phase == "waiting"
    else if (name == "cancel") running(phase)
    else phase == "checked"

  pure def nextPhase(name: str, verdict: str): str =
    if (name == "check") { if (verdict == "Complete") "checked" else "failed" }
    else if (name == "pass") "passed"
    else if (name == "fail") "failed"
    else "cancelled"

  pure def after(w: World, e: Event): World = {
    val moved = e.who.filter(j => canHappen(w.phases.get(j), e.name))
    {
      ...w,
      phases: jobs.mapBy(j => if (j.in(moved)) nextPhase(e.name, w.verdict) else w.phases.get(j)),
      ran: if (e.name == "pass") w.ran.union(w.builds.filter(b => b.shard.in(moved))) else w.ran,
    }
  }

  // `Fraktor CI Gate`: every job of the matrix passed.
  pure def decided(w: World): World = {
    ...w,
    gate: if (jobs.forall(j => w.phases.get(j).in(Set("passed", "none")))) "pass" else "fail",
  }

  var turn: int
  var world: World

  action happens(e: Event): bool = all {
    e.who.exists(j => canHappen(world.phases.get(j), e.name)),
    turn' = turn,
    world' = after(world, e),
  }
  action decides = all {
    world.gate == "pending",
    allEnded(world),
    turn' = turn,
    world' = decided(world),
  }

  action init = {
    nondet scenario = scenarios.indices().map(i => scenarios[i]).oneOf()
    nondet count = Set(2, 4, 8, 16).oneOf()
    all { turn' = 0, world' = opened(scenario, count) }
  }
  action step = any {
    {
      nondet who = jobs.powerset().oneOf()
      nondet name = jobEvents.oneOf()
      happens({ who: who, name: name })
    },
    decides,
    all { world.gate != "pending", turn' = turn, world' = world },
  }

  // The replay: every scenario with every number of jobs under every schedule. A turn opens a case,
  // tries one of its four events, or decides; an event that cannot happen changes nothing.
  type Turn = { group: str, name: str }
  pure def jobsNamed(group: str, count: int): Set[int] =
    if (group == "first") Set(1)
    else if (group == "last") Set(count)
    else if (group == "all but first") jobs.filter(j => 1 < j and j <= count)
    else if (group == "all but last") jobs.filter(j => j < count)
    else jobs.filter(j => j <= count)
  pure def turnOf(group: str, name: str): Turn = { group: group, name: name }
  pure val schedules = [
    [turnOf("all", "check"), turnOf("all", "pass"), turnOf("all", "cancel"), turnOf("all", "check")],
    [
      turnOf("last", "check"), turnOf("last", "pass"),
      turnOf("all but last", "check"), turnOf("all but last", "pass"),
    ],
    [
      turnOf("all", "check"), turnOf("all but last", "pass"),
      turnOf("last", "fail"), turnOf("last", "pass"),
    ],
    [
      turnOf("first", "check"), turnOf("first", "fail"),
      turnOf("all but first", "cancel"), turnOf("all but first", "check"),
    ],
    [
      turnOf("all but last", "check"), turnOf("last", "cancel"),
      turnOf("all but last", "pass"), turnOf("last", "check"),
    ],
  ]
  pure val turnsPerCase = 6
  pure val turnsPerScenario = turnsPerCase * 5 * 4
  pure val turns = turnsPerScenario * 11

  pure def openedAt(t: int): World =
    opened(scenarios[t / turnsPerScenario], counts[(t / (turnsPerCase * 5)) % 4])
  action first = all { turn' = 0, world' = openedAt(0) }
  action replay = {
    val t = turn + 1
    val place = t % turnsPerCase
    all {
      t < turns,
      turn' = t,
      world' = if (place == 0) openedAt(t)
        else if (place == 5) { if (allEnded(world)) decided(world) else world }
        else {
          val e = schedules[(t / turnsPerCase) % 5][place - 1]
          after(world, { who: jobsNamed(e.group, world.count), name: e.name })
        },
    }
  }

  // The gate passes only when each test executable of today ran in exactly one job, with the
  // features of today, and no other ran.
  val everySuiteRanOnce = world.gate == "pass" implies {
    val today = suitesOf(todayOf(world.scenario))
    and {
      today != Set(),
      world.ran.map(b => b.target) == today,
      world.ran.forall(b => world.ran.forall(c => b.target == c.target implies b.shard == c.shard)),
    }
  }
  // A broken split runs nothing in any job, whatever the other ones do.
  val brokenSplitRunsNothing = broken(world.scenario, world.count) implies
    (world.ran == Set() and world.gate != "pass")

  val safe = everySuiteRanOnce and brokenSplitRunsNothing

  pure def allOf(count: int, name: str): Event = { who: jobsNamed("all", count), name: name }

  run wholeSplitPassesTest = {
    nondet count = Set(2, 4, 8, 16).oneOf()
    all { turn' = 0, world' = opened("whole", count) }
  }
    .then(happens(allOf(world.count, "check"))).then(happens(allOf(world.count, "pass")))
    .then(decides)
    .then(all { assert(world.gate == "pass" and everySuiteRanOnce), turn' = turn, world' = world })

  run cancelledJobFailsTheGateTest = {
    nondet count = Set(2, 4, 8, 16).oneOf()
    all { turn' = 0, world' = opened("whole", count) }
  }
    .then(happens(allOf(world.count, "check")))
    .then(happens({ who: Set(world.count), name: "cancel" }))
    .then(happens(allOf(world.count, "pass"))).then(decides)
    .then(all { assert(world.gate == "fail"), turn' = turn, world' = world })

  run everyBreakIsNamedTest = first.then(all {
    assert(Set(2, 4, 8, 16).forall(count =>
      scenarios.indices().map(i => (scenarios[i], opened(scenarios[i], count).verdict)) == Set(
        ("whole", "Complete"), ("name-dropped", "Missing"), ("name-in-both", "BuiltTwice"),
        ("shard-dropped", "Missing"),
        ("package-not-left-out", if (count == 2) "Complete" else "BuiltTwice"),
        ("examples-forgotten", "Missing"), ("exclusion-forgotten", "Extra"),
        ("examples-as-tests", "Extra"), ("features-narrowed", "Extra"),
        ("empty-graph", "Empty"), ("kind-unsupported", "Unsupported"),
      ))),
    turn' = turn, world' = world,
  })

  // With 4, 8 and 16 shards, each shard of `integration` takes it from some packages only.
  run integrationIsDividedByPackageTest = first.then(all {
    assert(Set(2, 4, 8, 16).forall(count =>
      packages.map(package => shardOf(integration(package), count)) ==
        (if (count == 2) Set(2) else jobs.filter(j => namedShards(count) < j and j <= count)))),
    turn' = turn, world' = world,
  })

  // Not part of `step`: the last job goes back to a part of all tests, cut without regard to
  // `shardOf`.
  action fallsBack = all {
    world.phases.get(world.count) == "waiting",
    turn' = turn,
    world' = {
      ...world,
      phases: world.phases.set(world.count, "passed"),
      ran: world.ran.union(Set(held, early).map(t => { target: t, shard: world.count })),
    },
  }
  run oneJobFallingBackLosesTestsTest = all { turn' = 0, world' = opened("whole", 4) }
    .then(fallsBack)
    .then(happens(allOf(4, "check"))).then(happens(allOf(4, "pass"))).then(decides)
    .then(all {
      assert(world.gate == "pass"),
      assert(not(world.ran.exists(b => b.target == integration("b")))),
      assert(world.ran.filter(b => b.target == early).size() == 2),
      assert(not(everySuiteRanOnce)),
      turn' = turn, world' = world,
    })
}
