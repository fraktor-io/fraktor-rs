// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// #2248: one Ready head in stage 2, with complete Merge Line reads and all non-CI gates clear.
// No schedule or external check_suite delivery is needed. Workflow completion order, a CI Success
// sweep that waits behind another, and a read of pending status held by the active Merge Line run
// can race. publisher_queue.qnt models the queue of CI Success itself (#2211).
// Pekko counterpart: none. This models the CI of this repository only.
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
    // The active CI Success sweep is idle, queued, readPending, readGreen or written.
    sweep: str, sweepWaiting: bool,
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
    sweep: "idle", sweepWaiting: false,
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

  // All sweeps share one queue. A new sweep replaces the waiting one, which GitHub then reports as
  // completed too. The proof does not use that wake, because the sweep that stays completes later.
  pure def startSweep(w: World): World =
    if (w.sweep == "idle") w.with("sweep", "queued") else w.with("sweepWaiting", true)

  pure def completed(w: World, source: str): World =
    wake(if (source.in(w.sweepSources)) startSweep(w) else w, source, true)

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

  // Unreadable evidence can leave the status pending even after the required runs finish.
  action readPending = all {
    world.sweep == "queued", update(world.with("sweep", "readPending"), NoChange),
  }
  action readGreen = all {
    world.sweep == "queued", world.outstanding == Set(),
    update(world.with("sweep", "readGreen"), NoChange),
  }
  action writePending = all {
    world.sweep == "readPending",
    update(world.with("sweep", "written").with("green", false), Published({ green: false })),
  }
  action skipWrite = all {
    world.sweep == "readPending", update(world.with("sweep", "written"), NoChange),
  }
  action writeGreen = all {
    world.sweep == "readGreen",
    update(world.with("sweep", "written").with("green", true), Published({ green: true })),
  }
  // The workflow may fail after publishing this head, for example on a write for another head.
  action finishSweep(succeeded: bool): bool = all {
    world.sweep == "written",
    update(wake(world.with("sweep", if (world.sweepWaiting) "queued" else "idle").with("sweepWaiting", false),
      publisher, succeeded), PublisherCompleted),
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

  val quiet = world.outstanding == Set() and world.sweep == "idle" and not(world.sweepWaiting)
    and world.line == "idle" and not(world.linePending)
  val greenIsArmed = (quiet and world.green) implies world.armed

  pure def hasWakeWitness(w: World): bool = all {
    w.lineSources == fixedSources, w.sweepSources == publishSources, not(w.successOnly),
    w.outstanding.subseteq(required),
    w.sweep.in(Set("idle", "queued", "readPending", "readGreen", "written")),
    w.sweepWaiting implies w.sweep != "idle",
    w.line.in(Set("idle", "queued", "read")),
    w.linePending implies w.line != "idle",
    w.lineSawGreen implies w.line == "read",
    (w.green and not(w.armed)) implies
      (w.sweep == "written" or w.linePending or w.line == "queued" or w.lineSawGreen),
  }
  val wakeWitness = hasWakeWitness(world)

  // Start from any finite state satisfying the stronger property. Checking one step proves
  // preservation for every such state, and the concrete initializer checks the base case.
  action inductionStart = any {
    all { world' = initially(fixedSources, false), event' = Start },
    {
      nondet outstanding = required.powerset().oneOf()
      nondet extraAvailable = Bool.oneOf()
      nondet sweep = Set("idle", "queued", "readPending", "readGreen", "written").oneOf()
      nondet sweepWaiting = Bool.oneOf()
      nondet green = Bool.oneOf()
      nondet line = Set("idle", "queued", "read").oneOf()
      nondet linePending = Bool.oneOf()
      nondet lineSawGreen = Bool.oneOf()
      nondet armed = Bool.oneOf()
      val candidate = {
        lineSources: fixedSources, sweepSources: publishSources, successOnly: false,
        outstanding: outstanding, extraAvailable: extraAvailable,
        sweep: sweep, sweepWaiting: sweepWaiting,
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
