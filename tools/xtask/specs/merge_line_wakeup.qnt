// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// #2248: one Ready head in stage 2, with complete Merge Line reads and all non-CI gates clear.
// No schedule or external check_suite delivery is needed. Workflow completion order, overlapping
// CI Success sweeps, and a read of pending status held by the active Merge Line run can race.
module merge_line_wakeup {
  pure val publisher = "CI Success"
  pure val required = Set("Main PR CI", "Lean Verify", "PR readiness tests")
  pure val publishSources = required.union(Set("PR Review Signal"))
  pure val previousSources = Set("Main PR CI", "Docs CI", "Quint Verify", "Lean Verify", "Bug PR MBT")
  pure val fixedSources = previousSources.union(Set(publisher))
  pure val extraSources = publishSources.union(previousSources).exclude(required)

  type World = {
    lineSources: Set[str], sweepSources: Set[str], successOnly: bool,
    outstanding: Set[str], extraAvailable: bool,
    sweepsQueued: int, pendingReads: int, greenReads: int, sweepsWritten: int,
    green: bool, line: str, linePending: bool, lineSawGreen: bool, armed: bool,
  }
  var world: World
  // Record stimuli for quint-connect's replay of the concrete race below.
  type Event = Start | WorkflowCompleted({ source: str }) | Published({ green: bool })
    | PublisherCompleted | LineReads | LineActs | NoChange
  var event: Event

  pure def initially(sources: Set[str], successOnly: bool): World = {
    lineSources: sources, sweepSources: publishSources, successOnly: successOnly,
    outstanding: required, extraAvailable: true,
    sweepsQueued: 0, pendingReads: 0, greenReads: 0, sweepsWritten: 0,
    green: false, line: "idle", linePending: false, lineSawGreen: false, armed: false,
  }
  action init = all { world' = initially(fixedSources, false), event' = Start }
  action initLegacy = all { world' = initially(previousSources, false), event' = Start }
  action initSuccessOnly = all { world' = initially(fixedSources, true), event' = Start }
  action update(w: World, e: Event): bool = all { world' = w, event' = e }

  // A completion starts a run or replaces the single pending run. Each new run reads the whole line.
  pure def wake(w: World, source: str, succeeded: bool): World =
    if (source.in(w.lineSources) and (source != publisher or not(w.successOnly) or succeeded))
      if (w.line == "idle") w.with("line", "queued") else w.with("linePending", true)
    else w

  pure def completed(w: World, source: str): World =
    wake(w.with("sweepsQueued", w.sweepsQueued + (if (source.in(w.sweepSources)) 1 else 0)), source, true)

  action finishRequired(source: str): bool = all {
    source.in(world.outstanding),
    update(completed(world.with("outstanding", world.outstanding.exclude(Set(source))), source),
      WorkflowCompleted({ source: source })),
  }
  action finishMain = finishRequired("Main PR CI")
  action finishLean = finishRequired("Lean Verify")
  action finishTests = finishRequired("PR readiness tests")
  action finishExtra = {
    nondet source = extraSources.oneOf()
    all { world.extraAvailable,
      update(completed(world.with("extraAvailable", false), source), WorkflowCompleted({ source: source })) }
  }

  // Each CI Success run has its own concurrency group. Read results can wait to be published.
  // Unreadable evidence can also leave the status pending even after the required runs finish.
  action readPending = all {
    world.sweepsQueued > 0,
    update(world.with("sweepsQueued", world.sweepsQueued - 1).with("pendingReads", world.pendingReads + 1), NoChange),
  }
  action readGreen = all {
    world.sweepsQueued > 0, world.outstanding == Set(),
    update(world.with("sweepsQueued", world.sweepsQueued - 1).with("greenReads", world.greenReads + 1), NoChange),
  }
  action writePending = all {
    world.pendingReads > 0,
    update(world.with("pendingReads", world.pendingReads - 1)
      .with("sweepsWritten", world.sweepsWritten + 1).with("green", false), Published({ green: false })),
  }
  action skipWrite = all {
    world.pendingReads > 0,
    update(world.with("pendingReads", world.pendingReads - 1).with("sweepsWritten", world.sweepsWritten + 1), NoChange),
  }
  action writeGreen = all {
    world.greenReads > 0,
    update(world.with("greenReads", world.greenReads - 1)
      .with("sweepsWritten", world.sweepsWritten + 1).with("green", true), Published({ green: true })),
  }
  // The workflow may fail after publishing this head, for example on a write for another head.
  action finishSweep(succeeded: bool): bool = all {
    world.sweepsWritten > 0,
    update(wake(world.with("sweepsWritten", world.sweepsWritten - 1), publisher, succeeded), PublisherCompleted),
  }
  action sweepSucceeded = finishSweep(true)
  action sweepFailed = finishSweep(false)

  action lineReads = all {
    world.line == "queued",
    update(world.with("line", "read").with("lineSawGreen", world.green), LineReads),
  }
  action lineActs = all {
    world.line == "read",
    update(world.with("line", if (world.linePending) "queued" else "idle").with("linePending", false)
      .with("armed", world.armed or world.lineSawGreen).with("lineSawGreen", false), LineActs),
  }

  val quiet = world.outstanding == Set() and world.sweepsQueued == 0 and world.pendingReads == 0
    and world.greenReads == 0 and world.sweepsWritten == 0 and world.line == "idle" and not(world.linePending)
  val greenIsArmed = (quiet and world.green) implies world.armed

  pure def hasWakeWitness(w: World): bool = all {
    w.lineSources == fixedSources, w.sweepSources == publishSources, not(w.successOnly),
    w.outstanding.subseteq(required),
    w.sweepsQueued >= 0, w.pendingReads >= 0, w.greenReads >= 0, w.sweepsWritten >= 0,
    w.outstanding.size() + w.sweepsQueued + w.pendingReads + w.greenReads + w.sweepsWritten
      + (if (w.extraAvailable) 1 else 0) <= 4,
    w.line.in(Set("idle", "queued", "read")),
    w.linePending implies w.line != "idle",
    w.lineSawGreen implies w.line == "read",
    (w.green and not(w.armed)) implies
      (w.sweepsWritten > 0 or w.linePending or w.line == "queued" or w.lineSawGreen),
  }
  val wakeWitness = hasWakeWitness(world)

  // Start from any finite state satisfying the stronger property. Checking one step proves
  // preservation for every such state, and the concrete initializer checks the base case.
  action inductionStart = any {
    all { world' = initially(fixedSources, false), event' = Start },
    {
      nondet outstanding = required.powerset().oneOf()
      nondet extraAvailable = Bool.oneOf()
      nondet sweepsQueued = 0.to(4).oneOf()
      nondet pendingReads = 0.to(4).oneOf()
      nondet greenReads = 0.to(4).oneOf()
      nondet sweepsWritten = 0.to(4).oneOf()
      nondet green = Bool.oneOf()
      nondet line = Set("idle", "queued", "read").oneOf()
      nondet linePending = Bool.oneOf()
      nondet lineSawGreen = Bool.oneOf()
      nondet armed = Bool.oneOf()
      val candidate = {
        lineSources: fixedSources, sweepSources: publishSources, successOnly: false,
        outstanding: outstanding, extraAvailable: extraAvailable,
        sweepsQueued: sweepsQueued, pendingReads: pendingReads, greenReads: greenReads, sweepsWritten: sweepsWritten,
        green: green, line: line, linePending: linePending, lineSawGreen: lineSawGreen, armed: armed,
      }
      all { hasWakeWitness(candidate), world' = candidate, event' = Start }
    },
  }

  // Every non-idle trace has at most 28 steps: four source completions (three required and
  // one optional), up to four sweeps of three steps, and up to six Merge Line runs of two steps.
  action idle = all { quiet, update(world, NoChange) }
  action step = any {
    finishMain, finishLean, finishTests, finishExtra, readPending, readGreen,
    writePending, skipWrite, writeGreen, sweepSucceeded, sweepFailed, lineReads, lineActs, idle,
  }

  action earlyReads = finishLean
    .then(readPending).then(writePending).then(sweepSucceeded)
    .then(finishMain).then(readPending).then(writePending).then(sweepSucceeded)
    .then(finishTests).then(lineReads).then(lineActs).then(lineReads)
    .then(readGreen).then(writeGreen).then(sweepFailed).then(lineActs)

  run wakesAfterPublishTest = init.then(earlyReads).then(lineReads).then(lineActs)
    .expect(quiet and world.green and world.armed)
  run oldTriggersLoseWakeTest = initLegacy.then(earlyReads)
    .expect(quiet and world.green and not(world.armed))
  run successOnlyLosesWakeTest = initSuccessOnly.then(earlyReads)
    .expect(quiet and world.green and not(world.armed))
}

module merge_line_wakeup_induction {
  import merge_line_wakeup as wakeup

  action init = wakeup::inductionStart
  action step = wakeup::step
  val alwaysGreenIsArmed = wakeup::wakeWitness and wakeup::greenIsArmed
}
