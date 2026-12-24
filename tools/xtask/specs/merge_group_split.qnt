// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// Pekko counterpart: none. This models the CI of this repository only; no code of Apache Pekko
// v2.0.0 corresponds to it.
// The split build of `merge-group-tests` (#2177). Each of two jobs builds half of the test
// executables and runs all it built. Before that it asks whether both halves and the examples
// together are what `cargo test --workspace` builds. The jobs share no result: each one judges the
// whole split itself. `scenario` breaks the split in one way, or in none.
module merge_group_split {
  // `kind`: "lib" and "test" are test executables a shard can select, "other" is one it cannot,
  // "example" is an example and "example-test" the same example built as a test executable.
  type Target = { name: str, kind: str, features: str }
  type Facts = { suites: int, missing: int, extra: int, builtTwice: int, unsupported: int }
  type World = {
    scenario: str, facts: Facts, verdict: str,
    first: str, second: str, ranFirst: Set[Target], ranSecond: Set[Target], gate: str,
  }

  pure def target(name: str, kind: str): Target = { name: name, kind: kind, features: "workspace" }
  pure val unitTests = target("unit", "lib")
  // `held` is a test of the package that turns its library tests off. Its library is `heldUnit`.
  pure val held = target("held", "test")
  pure val heldUnit = target("heldUnit", "lib")
  pure val integration = target("integration", "test")
  pure val early = target("early", "test")
  pure val late = target("late", "test")
  pure val demo = target("demo", "example")
  pure val tool = target("tool", "other")

  // The hash of a name decides only where no pin does: `integration` and `held` are pinned.
  pure val lowNames = Set("early", "held", "integration")
  pure val pinnedNames = Set("held", "integration")

  pure val scenarios = [
    "whole", "name-dropped", "name-in-both", "examples-forgotten", "exclusion-forgotten",
    "examples-as-tests", "features-narrowed", "empty-graph", "kind-unsupported",
  ]

  pure def todayOf(scenario: str): Set[Target] =
    if (scenario == "empty-graph") Set()
    else if (scenario == "kind-unsupported") Set(unitTests, held, integration, early, late, demo, tool)
    else Set(unitTests, held, integration, early, late, demo)

  pure def isSuite(t: Target): bool = t.kind.in(Set("lib", "test", "other"))
  pure def suitesOf(units: Set[Target]): Set[Target] = units.filter(t => isSuite(t))

  // 1 and 2 are the shards; 0 is neither.
  pure def shardOf(t: Target): int =
    if (t.kind == "lib") 1
    else if (t.kind != "test") 0
    else if (t.name.in(pinnedNames)) 2
    else if (t.name.in(lowNames)) 1
    else 2

  pure def placedIn(scenario: str, shard: int): Set[Target] =
    suitesOf(todayOf(scenario)).filter(t => shardOf(t) == shard)

  pure def firstOf(scenario: str): Set[Target] = {
    val placed = placedIn(scenario, 1)
    if (scenario == "name-dropped") placed.exclude(Set(early))
    else if (scenario == "name-in-both") placed.union(Set(late))
    else if (scenario == "exclusion-forgotten") placed.union(Set(heldUnit))
    else placed
  }

  pure def secondOf(scenario: str): Set[Target] = {
    val placed = placedIn(scenario, 2)
    if (scenario == "features-narrowed") placed.map(t => { ...t, features: "package" }) else placed
  }

  pure def examplesOf(scenario: str): Set[Target] =
    if (scenario == "examples-forgotten") Set()
    else if (scenario == "examples-as-tests") Set(target("demo", "example-test"))
    else todayOf(scenario).filter(t => t.kind == "example")

  pure def factsOf(scenario: str): Facts = {
    val today = todayOf(scenario)
    val planned = firstOf(scenario).union(secondOf(scenario)).union(examplesOf(scenario))
    {
      suites: suitesOf(today).size(),
      missing: today.exclude(planned).size(),
      extra: planned.exclude(today).size(),
      builtTwice: firstOf(scenario).intersect(secondOf(scenario)).size(),
      unsupported: suitesOf(today).filter(t => shardOf(t) == 0).size(),
    }
  }

  pure def verdictOf(facts: Facts): str =
    if (facts.suites == 0) "Empty"
    else if (facts.unsupported > 0) "Unsupported"
    else if (facts.extra > 0) "Extra"
    else if (facts.missing > 0) "Missing"
    else if (facts.builtTwice > 0) "BuiltTwice"
    else "Complete"

  pure def opened(scenario: str): World = {
    scenario: scenario, facts: factsOf(scenario), verdict: verdictOf(factsOf(scenario)),
    first: "waiting", second: "waiting", ranFirst: Set(), ranSecond: Set(), gate: "pending",
  }

  // `check` compares the split, `pass` and `fail` end the run of all tests the job built, and
  // `cancel` stops the job, as `strategy.fail-fast` does when the other one failed.
  type Event = { job: int, name: str }
  pure val jobEvents = Set("check", "pass", "fail", "cancel")
  pure val decide: Event = { job: 0, name: "decide" }

  pure def phaseOf(w: World, job: int): str = if (job == 1) w.first else w.second
  pure def ended(phase: str): bool = phase.in(Set("passed", "failed", "cancelled"))

  pure def canHappen(w: World, e: Event): bool =
    if (e.name == "decide") w.gate == "pending" and ended(w.first) and ended(w.second)
    else if (e.name == "check") phaseOf(w, e.job) == "waiting"
    else if (e.name == "cancel") not(ended(phaseOf(w, e.job)))
    else phaseOf(w, e.job) == "checked"

  pure def moved(w: World, job: int, phase: str, ran: Set[Target]): World =
    if (job == 1) { ...w, first: phase, ranFirst: ran } else { ...w, second: phase, ranSecond: ran }

  pure def after(w: World, e: Event): World =
    if (e.name == "decide")
      { ...w, gate: if (w.first == "passed" and w.second == "passed") "pass" else "fail" }
    else if (e.name == "check") moved(w, e.job, if (w.verdict == "Complete") "checked" else "failed", Set())
    else if (e.name == "pass")
      moved(w, e.job, "passed", if (e.job == 1) suitesOf(firstOf(w.scenario)) else suitesOf(secondOf(w.scenario)))
    else moved(w, e.job, if (e.name == "fail") "failed" else "cancelled", Set())

  var turn: int
  var world: World

  action happens(e: Event): bool = all {
    canHappen(world, e),
    turn' = turn,
    world' = after(world, e),
  }

  action init = {
    nondet scenario = scenarios.indices().map(i => scenarios[i]).oneOf()
    all { turn' = 0, world' = opened(scenario) }
  }
  action step = any {
    {
      nondet job = Set(1, 2).oneOf()
      nondet name = jobEvents.oneOf()
      happens({ job: job, name: name })
    },
    happens(decide),
    all { world.gate != "pending", turn' = turn, world' = world },
  }

  // The replay: every scenario under every schedule. A turn opens a case, tries one of its four
  // events, or decides; an event that cannot happen changes nothing.
  pure def event(job: int, name: str): Event = { job: job, name: name }
  pure val schedules = [
    [event(1, "check"), event(2, "check"), event(1, "pass"), event(2, "pass")],
    [event(2, "check"), event(2, "pass"), event(1, "check"), event(1, "pass")],
    [event(1, "check"), event(1, "pass"), event(2, "check"), event(2, "fail")],
    [event(1, "check"), event(1, "fail"), event(2, "cancel"), event(2, "check")],
    [event(2, "check"), event(1, "cancel"), event(2, "pass"), event(1, "check")],
  ]
  pure val turnsPerCase = 6
  pure val turns = turnsPerCase * 5 * 9

  action first = all { turn' = 0, world' = opened(scenarios[0]) }
  action replay = {
    val t = turn + 1
    val place = t % turnsPerCase
    val schedule = schedules[(t / turnsPerCase) % 5]
    val e = if (place == 5) decide else schedule[if (place == 0) 0 else place - 1]
    all {
      t < turns,
      turn' = t,
      world' = if (place == 0) opened(scenarios[t / (turnsPerCase * 5)])
        else if (canHappen(world, e)) after(world, e)
        else world,
    }
  }

  // The gate passes only when each test executable of today ran in exactly one job, with the
  // features of today, and no other ran.
  val everySuiteRanOnce = world.gate == "pass" implies {
    val today = suitesOf(todayOf(world.scenario))
    and {
      today != Set(),
      world.ranFirst.union(world.ranSecond) == today,
      world.ranFirst.intersect(world.ranSecond) == Set(),
    }
  }
  // A broken split runs nothing in either job, whatever the other one does.
  val brokenSplitRunsNothing = world.scenario != "whole" implies
    (world.ranFirst.union(world.ranSecond) == Set() and world.gate != "pass")

  val safe = everySuiteRanOnce and brokenSplitRunsNothing

  run wholeSplitPassesTest = first
    .then(happens(event(2, "check"))).then(happens(event(1, "check")))
    .then(happens(event(2, "pass"))).then(happens(event(1, "pass")))
    .then(happens(decide))
    .then(all { assert(world.gate == "pass" and everySuiteRanOnce), turn' = turn, world' = world })

  run cancelledJobFailsTheGateTest = first
    .then(happens(event(1, "check"))).then(happens(event(1, "pass")))
    .then(happens(event(2, "cancel"))).then(happens(decide))
    .then(all { assert(world.gate == "fail"), turn' = turn, world' = world })

  run everyBreakIsNamedTest = first.then(all {
    assert(scenarios.indices().map(i => (scenarios[i], verdictOf(factsOf(scenarios[i])))) == Set(
      ("whole", "Complete"), ("name-dropped", "Missing"), ("name-in-both", "BuiltTwice"),
      ("examples-forgotten", "Missing"), ("exclusion-forgotten", "Extra"),
      ("examples-as-tests", "Extra"), ("features-narrowed", "Extra"),
      ("empty-graph", "Empty"), ("kind-unsupported", "Unsupported"),
    )),
    turn' = turn, world' = world,
  })

  // Not part of `step`: one job goes back to half of all tests, cut without regard to `shardOf`.
  action fallsBack(job: int): bool = all {
    phaseOf(world, job) == "waiting",
    turn' = turn,
    world' = moved(world, job, "passed", if (job == 1) Set(unitTests, late) else Set(held, integration, early)),
  }
  run oneJobFallingBackLosesTestsTest = first
    .then(fallsBack(1))
    .then(happens(event(2, "check"))).then(happens(event(2, "pass"))).then(happens(decide))
    .then(all {
      assert(world.gate == "pass"),
      assert(not(early.in(world.ranFirst.union(world.ranSecond)))),
      assert(world.ranFirst.intersect(world.ranSecond) == Set(late)),
      assert(not(everySuiteRanOnce)),
      turn' = turn, world' = world,
    })
}
