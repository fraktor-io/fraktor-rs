// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// Which commands one shard of ci.yml's quint (mbt) job runs (#1691). quint-mbt-shards reads the
// registrations of job quint in mbt-replays/ and the targets cargo metadata reports. Every shard
// runs its part of the kernel replays first. Every other registration runs in the shard that owns
// its package, by the kind of target it names, one command per step, package and kind. A
// registration naming a target cargo metadata does not report fails the run before anything runs.
// The commands run in order and the first failure ends the run with its status.
module quint_mbt_shards {
  pure val SHARDS = 3

  // One file of mbt-replays/ with job quint, numbered by `id` within its job.
  // manifest: it names tools/kernel-source-tests/Cargo.toml instead of a package.
  // unit: its package, "testkit" (fraktor-testkit), "actor" (fraktor-actor) or "other" (a package
  //   no shard owns, such as fraktor-testkit-typed of the Typed delivery MBT step).
  // kind: what cargo metadata reports for its target: "lib", "test" or "absent".
  type Reg = { id: int, manifest: bool, unit: str, kind: str, step: str, name: str }
  // failing: the index of the command whose status is 1, or -1 when every command passes.
  type Run = { shard: int, shards: int, regs: List[Reg], failing: int }
  // One target that one command of the shard names.
  type Pick = { step: str, unit: str, lib: bool, name: str }

  var index: int
  var lastRun: Run
  var lastPicks: Set[Pick]
  var lastCommands: int
  var lastRan: int
  var lastExit: int

  pure def owner(unit: str): int = if (unit == "testkit") 1 else if (unit == "actor") 3 else 0

  pure def placement(r: Reg): str =
    if (r.manifest) "kernel"
    else if (r.kind == "absent") "missing"
    else if (owner(r.unit) == 0) "elsewhere"
    else r.kind

  pure def accepted(job: Run): bool = job.shards == SHARDS and 1 <= job.shard and job.shard <= SHARDS

  pure def missing(job: Run): bool = job.regs.foldl(false, (found, r) => found or placement(r) == "missing")

  pure def picks(job: Run): Set[Pick] =
    if (not(accepted(job)) or missing(job)) Set()
    else job.regs.foldl(Set(), (s, r) =>
      if ((placement(r) == "lib" or placement(r) == "test") and owner(r.unit) == job.shard)
        s.union(Set({ step: r.step, unit: r.unit, lib: placement(r) == "lib", name: r.name }))
      else s)

  // The kernel command and one command per step, package and kind.
  pure def commands(job: Run): int =
    if (not(accepted(job)) or missing(job)) 0
    else 1 + picks(job).map(p => { step: p.step, unit: p.unit, lib: p.lib }).size()

  pure def ran(job: Run): int =
    if (job.failing >= 0 and job.failing < commands(job)) job.failing + 1 else commands(job)

  pure def exitOf(job: Run): int =
    if (not(accepted(job)) or missing(job)) 1
    else if (job.failing >= 0 and job.failing < commands(job)) 1
    else 0

  pure val kernel = { id: 0, manifest: true, unit: "other", kind: "lib", step: "kernel", name: "kernel" }
  pure val testkit = { id: 1, manifest: false, unit: "testkit", kind: "lib", step: "kernel", name: "testkit" }
  pure val askPositive = { id: 2, manifest: false, unit: "actor", kind: "test", step: "ask", name: "ask" }
  pure val askNegative = { id: 3, manifest: false, unit: "actor", kind: "test", step: "ask", name: "ask" }
  pure val delivery = { id: 4, manifest: false, unit: "other", kind: "test", step: "delivery", name: "delivery" }
  pure val switchPositive = { id: 5, manifest: false, unit: "actor", kind: "test", step: "switch", name: "switch" }
  pure val switchNegative = { id: 6, manifest: false, unit: "actor", kind: "test", step: "switch", name: "switch" }
  pure val mainRegs = [kernel, testkit, askPositive, askNegative, delivery]
  pure val withSwitch = mainRegs.concat([switchPositive, switchNegative])

  pure val runs: List[Run] = [
    { shard: 1, shards: 3, regs: mainRegs, failing: -1 },
    { shard: 2, shards: 3, regs: mainRegs, failing: -1 },
    { shard: 3, shards: 3, regs: mainRegs, failing: -1 },
    { shard: 3, shards: 3, regs: withSwitch, failing: -1 },
    {
      shard: 3,
      shards: 3,
      regs: mainRegs.concat([{ ...switchPositive, step: "ask" }, { ...switchNegative, step: "ask" }]),
      failing: -1,
    },
    { shard: 3, shards: 3, regs: mainRegs.concat([{ ...switchPositive, kind: "absent" }]), failing: -1 },
    { shard: 1, shards: 3, regs: mainRegs.concat([{ ...delivery, id: 5, kind: "absent", name: "gone" }]), failing: -1 },
    { shard: 4, shards: 3, regs: mainRegs, failing: -1 },
    { shard: 1, shards: 2, regs: mainRegs, failing: -1 },
    { shard: 1, shards: 3, regs: mainRegs, failing: 0 },
    { shard: 3, shards: 3, regs: withSwitch, failing: 1 },
    { shard: 3, shards: 3, regs: withSwitch, failing: 5 },
  ]

  action init = all {
    index' = 0,
    lastRun' = { shard: 1, shards: 3, regs: [], failing: -1 },
    lastPicks' = Set(),
    lastCommands' = 0,
    lastRan' = 0,
    lastExit' = -1,
  }

  action apply(job: Run): bool = all {
    index' = index + 1,
    lastRun' = job,
    lastPicks' = picks(job),
    lastCommands' = commands(job),
    lastRan' = ran(job),
    lastExit' = exitOf(job),
  }

  action step = {
    nondet k = 0.to(runs.length() - 1).oneOf()
    apply(runs[k])
  }

  action replay = apply(runs[index % runs.length()])

  // A shard picks only registrations its packages own whose target exists, and every one of them.
  val ownedOnly = lastPicks.forall(p => owner(p.unit) == lastRun.shard)
  val everyOwned = (accepted(lastRun) and not(missing(lastRun))) implies lastRun.regs.foldl(true, (acc, r) =>
    acc and ((placement(r) == "test" or placement(r) == "lib") and owner(r.unit) == lastRun.shard implies
      lastPicks.contains({ step: r.step, unit: r.unit, lib: placement(r) == "lib", name: r.name })))

  // An unreadable input fails before anything runs.
  val failClosed = index > 0 implies
    ((not(accepted(lastRun)) or missing(lastRun)) implies (lastExit == 1 and lastRan == 0))

  // The run stops at the first failing command and passes only when every command passes.
  val stopsAtFailure = and {
    lastRan <= lastCommands,
    index > 0 implies (lastExit == 0 iff (lastRan == lastCommands and lastCommands > 0)),
  }

  val safe = ownedOnly and everyOwned and failClosed and stopsAtFailure

  run shardThreeRunsAskOnceTest =
    init.then(apply(runs[2])).expect(lastPicks == Set({ step: "ask", unit: "actor", lib: false, name: "ask" })
      and lastCommands == 2 and lastExit == 0)

  run switchJoinsShardThreeTest =
    init.then(apply(runs[3])).expect(lastPicks.size() == 2 and lastCommands == 3 and lastRan == 3)

  run oneCommandForOneStepTest =
    init.then(apply(runs[4])).expect(lastPicks.size() == 2 and lastCommands == 2)

  run missingTargetFailsTest =
    init.then(apply(runs[5])).expect(lastExit == 1 and lastRan == 0 and lastPicks == Set())

  run shardFourFailsTest =
    init.then(apply(runs[7])).expect(lastExit == 1 and lastRan == 0)

  run stopsAtFirstFailureTest =
    init.then(apply(runs[10])).expect(lastExit == 1 and lastRan == 2 and lastCommands == 3)
}
