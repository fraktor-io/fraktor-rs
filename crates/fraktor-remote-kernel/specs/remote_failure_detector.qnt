// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
module remote_failure_detector {
  // PhiAccrualFailureDetector.scala:105-226,254-294, DefaultFailureDetectorRegistry.scala:32-89,
  // and RemoteWatcher.scala:139-207,239-246,284-288,305-340. One address and its last watch.
  // Relative monotonic time has integer units. The two-sample window starts at [3, 5].
  // The CDF approximation is strictly increasing in y. Use the phi threshold at y = 2,
  // so the strict comparison is exact on this model without exp, log or floating-point rounding.
  type History = { oldest: int, latest: int }
  type Detector = { history: History, age: int, monitoring: bool }
  type Phase = Unwatched | Watching | Unreachable | Stopped
  type WatchCommand = NoCommand | Watch | Unwatch
  type Observation =
    | NoObservation | SentHeartbeat(Detector) | SyntheticHeartbeat(int) | CheckedAvailability(bool)
    | RecordedHeartbeat(Detector)
  type Watcher = {
    phase: Phase, detector: Detector, uid: int, flight: bool, firstDueIn: int,
    publishing: bool, deferred: WatchCommand, observation: Observation,
  }

  var watcher: Watcher

  pure val firstEstimate = 4
  pure val pause = 2
  pure val minDeviation = 1
  pure val cutoff = 2
  pure val firstResponseGrace = 2
  pure val unscheduled = -1
  pure val seed: History = {
    oldest: firstEstimate - firstEstimate / 4, latest: firstEstimate + firstEstimate / 4,
  }
  pure val freshDetector: Detector = { history: seed, age: 0, monitoring: false }
  pure val fresh: Watcher = {
    phase: Unwatched, detector: freshDetector, uid: 0, flight: false, firstDueIn: unscheduled,
    publishing: false, deferred: NoCommand, observation: NoObservation,
  }

  // With two samples, 2 * mean is their sum and 2 * standard deviation is their absolute
  // difference. Apply the deviation floor before comparing the scaled elapsed time.
  pure def availableWith(d: Detector, margin: int, floor: int, inclusive: bool): bool = {
    val h = d.history
    val deviationTwice = if (h.latest > h.oldest) h.latest - h.oldest else h.oldest - h.latest
    val scaledDeviation = if (deviationTwice >= 2 * floor) deviationTwice else 2 * floor
    val boundary = h.oldest + h.latest + 2 * margin + cutoff * scaledDeviation
    not(d.monitoring) or 2 * d.age < boundary or (inclusive and 2 * d.age == boundary)
  }

  pure def available(d: Detector): bool = availableWith(d, pause, minDeviation, false)

  pure def recordWith(d: Detector, recordOutage: bool, discardOldest: bool): Detector = {
    val h = d.history
    val history = if (not(d.monitoring)) seed
      else if (available(d) or recordOutage)
        { oldest: if (discardOldest) h.latest else h.oldest, latest: d.age }
      else h
    { history: history, age: 0, monitoring: true }
  }

  pure def eligible(w: Watcher): bool = w.phase == Watching and not(w.publishing)

  action init = watcher' = fresh

  pure def withWatch(w: Watcher): Watcher =
    if (w.phase == Unwatched) { ...w, phase: Watching } else w

  pure def withoutWatch(w: Watcher): Watcher = {
    ...w, phase: Unwatched, detector: freshDetector, flight: false, firstDueIn: unscheduled, uid: 0,
    observation: NoObservation,
  }

  action watch = all {
    watcher.phase != Stopped and not(watcher.publishing) and watcher.deferred == NoCommand,
    watcher' = withWatch(watcher),
  }

  action unwatch = all {
    watcher.phase != Stopped and not(watcher.publishing) and watcher.deferred == NoCommand,
    watcher' = withoutWatch(watcher),
  }

  action sendWith(markReceived: bool): bool = {
    val w = watcher
    val schedule = not(w.detector.monitoring) and w.firstDueIn == unscheduled
    all {
      eligible(w),
      watcher' = {
        ...w, flight: true, firstDueIn: if (schedule) firstResponseGrace else w.firstDueIn,
        detector: if (markReceived) recordWith(w.detector, false, true) else w.detector,
        observation: SentHeartbeat(w.detector),
      },
    }
  }

  action sendHeartbeat = sendWith(false)

  action advance(delta: int): bool = {
    val w = watcher
    all {
      w.phase != Stopped and delta > 0,
      watcher' = {
        ...w, observation: NoObservation,
        detector: { ...w.detector, age: if (w.detector.monitoring) w.detector.age + delta else 0 },
        firstDueIn: if (w.firstDueIn == unscheduled) unscheduled
          else if (w.firstDueIn <= delta) 0 else w.firstDueIn - delta,
      },
    }
  }

  action startSyntheticWith(waitForGrace: bool): bool = {
    val w = watcher
    all {
      eligible(w) and not(w.detector.monitoring) and w.firstDueIn >= 0,
      not(waitForGrace) or w.firstDueIn == 0,
      watcher' = {
        ...w, firstDueIn: unscheduled, detector: recordWith(w.detector, false, true),
        observation: SyntheticHeartbeat(w.firstDueIn),
      },
    }
  }

  action expectedFirstHeartbeat = startSyntheticWith(true)

  action receiveWith(uid: int, recordOutage: bool, discardOldest: bool): bool = {
    val w = watcher
    all {
      eligible(w),
      watcher' = {
        ...w, uid: uid, flight: false, firstDueIn: unscheduled,
        detector: recordWith(w.detector, recordOutage, discardOldest),
        observation: RecordedHeartbeat(w.detector),
      },
    }
  }

  action receiveHeartbeat(uid: int): bool = receiveWith(uid, false, true)

  action checkWith(margin: int, floor: int, inclusive: bool): bool = all {
    watcher.phase != Stopped,
    watcher' = { ...watcher, observation: CheckedAvailability(availableWith(watcher.detector, margin, floor, inclusive)) },
  }

  action checkAvailability = checkWith(pause, minDeviation, false)

  action beginTermination = all {
    eligible(watcher) and not(available(watcher.detector)),
    watcher' = { ...watcher, publishing: true },
  }

  // AddressTerminated is published before reapUnreachable records the failure. A watch event
  // arriving during publication waits for that mailbox turn to finish.
  action reenterWith(command: WatchCommand, serialize: bool): bool = {
    val w = watcher
    all {
      w.publishing and w.deferred == NoCommand,
      watcher' = if (serialize) { ...w, deferred: command } else withoutWatch(w),
    }
  }

  action reentrantWatch(command: WatchCommand): bool = reenterWith(command, true)

  action finishTermination = all {
    watcher.publishing,
    watcher' = { ...watcher, phase: Unreachable, publishing: false },
  }

  action handleDeferred = {
    val w = watcher
    val updated = if (w.deferred == Watch) withWatch(w) else withoutWatch(w)
    all {
      not(w.publishing) and w.deferred != NoCommand,
      watcher' = { ...updated, deferred: NoCommand },
    }
  }

  action resetRegistry = all {
    not(watcher.publishing) and watcher.phase != Stopped,
    watcher' = { ...watcher, detector: freshDetector, observation: NoObservation },
  }

  action stopWith(clean: bool): bool = all {
    watcher.phase != Stopped,
    watcher' = if (clean) { ...fresh, phase: Stopped } else { ...watcher, phase: Stopped },
  }

  action stopWatcher = stopWith(true)

  action stoppedIdle = all {
    watcher.phase == Stopped,
    watcher' = watcher,
  }

  action step = {
    nondet delta = Set(1, 2, 4, 8, 10000000000).oneOf()
    nondet uid = Set(1, 2).oneOf()
    nondet command = Set(Watch, Unwatch).oneOf()
    any {
      watch, unwatch, sendHeartbeat, advance(delta), expectedFirstHeartbeat, receiveHeartbeat(uid),
      checkAvailability, beginTermination, reentrantWatch(command), finishTermination,
      handleDeferred, resetRegistry, stopWatcher, stoppedIdle,
    }
  }

  val sendDoesNotCountAsReceipt = match watcher.observation {
    | SentHeartbeat(before) => watcher.flight and watcher.detector == before
    | _ => true
  }

  val syntheticWaitsForGrace = match watcher.observation {
    | SyntheticHeartbeat(before) => before == 0 and watcher.detector.monitoring
    | _ => true
  }

  val historyUsesRecentHealthyIntervals = match watcher.observation {
    | RecordedHeartbeat(before) => watcher.detector == recordWith(before, false, true)
    | _ => true
  }

  val exactAvailabilityBoundary = match watcher.observation {
    | CheckedAvailability(result) => result == available(watcher.detector)
    | _ => true
  }

  val watcherCleanup =
    Set(Unwatched, Stopped).contains(watcher.phase) implies
      not(watcher.flight or watcher.publishing) and watcher.firstDueIn == unscheduled and
        watcher.uid == 0 and watcher.detector == freshDetector

  val publicationIsSerialized =
    watcher.publishing implies watcher.phase == Watching and not(available(watcher.detector))

  val invariant = and {
    sendDoesNotCountAsReceipt, syntheticWaitsForGrace, historyUsesRecentHealthyIntervals,
    exactAvailabilityBoundary, watcherCleanup, publicationIsSerialized,
  }

  action mutantSendIsReceiptStep = any { step, sendWith(true) }
  action mutantStartBeforeGraceStep = any { step, startSyntheticWith(false) }
  action mutantKeepOutageStep = any { step, receiveWith(1, true, true) }
  action mutantWrongEvictionStep = any { step, receiveWith(1, false, false) }
  action mutantInclusiveThresholdStep = any { step, checkWith(pause, minDeviation, true) }
  action mutantNoStdFloorStep = any { step, checkWith(pause, 0, false) }
  action mutantNoPauseStep = any { step, checkWith(0, minDeviation, false) }
  action mutantUnwatchDuringPublishStep = any { step, reenterWith(Unwatch, false) }
  action mutantKeepWorkOnStopStep = any { step, stopWith(false) }

  action startWatching = init.then(watch)
  action firstReply = startWatching.then(sendHeartbeat).then(receiveHeartbeat(1))

  run firstResponseGraceAndSyntheticHeartbeatTest =
    startWatching.then(sendHeartbeat).then(advance(1)).then(checkAvailability)
      .expect(not(watcher.detector.monitoring) and watcher.observation == CheckedAvailability(true))
      .then(sendHeartbeat).expect(watcher.firstDueIn == 1)
      .then(advance(1)).then(expectedFirstHeartbeat)
      .expect(watcher.detector.history == seed and watcher.detector.monitoring and watcher.uid == 0 and watcher.flight)
      .then(advance(8)).then(beginTermination).then(finishTermination)
      .expect(watcher.phase == Unreachable and watcher.uid == 0)

  run inFlightDoesNotResetElapsedTest =
    firstReply.then(advance(4)).then(sendHeartbeat).then(advance(4)).then(checkAvailability)
      .expect(watcher.detector.age == 8 and watcher.observation == CheckedAvailability(false) and watcher.flight)

  run bootstrappedHistoryAndBoundedFifoTest =
    firstReply.expect(watcher.detector.history == { oldest: 3, latest: 5 })
      .then(advance(4)).then(receiveHeartbeat(1)).expect(watcher.detector.history == { oldest: 5, latest: 4 })
      .then(advance(4)).then(receiveHeartbeat(1)).expect(watcher.detector.history == { oldest: 4, latest: 4 })
      .then(receiveHeartbeat(1)).expect(watcher.detector.history == { oldest: 4, latest: 0 })

  run strictCutoffWithPauseAndDeviationFloorTest =
    firstReply.then(advance(7)).then(checkAvailability).expect(watcher.observation == CheckedAvailability(true))
      .then(advance(1)).then(checkAvailability).expect(watcher.observation == CheckedAvailability(false))
      .then(firstReply).then(advance(4)).then(receiveHeartbeat(1)).then(advance(4)).then(receiveHeartbeat(1))
      .then(advance(7)).then(checkAvailability).expect(watcher.observation == CheckedAvailability(true))
      .then(advance(1)).then(checkAvailability).expect(watcher.observation == CheckedAvailability(false))

  run lateHeartbeatRecoversWithoutTrainingOnOutageTest =
    firstReply.then(advance(10000000000)).then(checkAvailability)
      .expect(watcher.observation == CheckedAvailability(false))
      .then(receiveHeartbeat(1)).then(checkAvailability)
      .expect(watcher.observation == CheckedAvailability(true) and watcher.detector.history == seed)
      .then(advance(8)).then(checkAvailability).expect(watcher.observation == CheckedAvailability(false))

  run registryResetAndStopCleanupTest =
    firstReply.then(advance(4)).then(receiveHeartbeat(1)).then(resetRegistry)
      .expect(watcher.detector == freshDetector)
      .then(receiveHeartbeat(2)).expect(watcher.detector.history == seed and watcher.uid == 2)
      .then(unwatch).expect(watcherCleanup)
      .then(watch).then(sendHeartbeat).then(stopWatcher)
      .then(step)
      .expect(watcher.phase == Stopped and watcherCleanup and watcher.deferred == NoCommand)

  run terminationCallbackDefersWatchChangesTest =
    firstReply.then(advance(8)).then(beginTermination).then(reentrantWatch(Watch))
      .expect(watcher.publishing and watcher.deferred == Watch)
      .then(finishTermination).then(handleDeferred).expect(watcher.phase == Unreachable)
      .then(unwatch).then(watch).then(sendHeartbeat).then(receiveHeartbeat(2))
      .expect(watcher.phase == Watching and watcher.uid == 2 and available(watcher.detector))
      .then(advance(8)).then(beginTermination).then(reentrantWatch(Unwatch))
      .expect(watcher.publishing and watcher.deferred == Unwatch)
      .then(finishTermination).then(handleDeferred).expect(watcher.phase == Unwatched and watcherCleanup)

  run bugSendStartsDetectorTest = startWatching.then(sendWith(true)).expect(not(sendDoesNotCountAsReceipt))

  run bugSyntheticBeforeGraceTest =
    startWatching.then(sendHeartbeat).then(startSyntheticWith(false)).expect(not(syntheticWaitsForGrace))

  run bugRecordOutageInHistoryTest =
    firstReply.then(advance(8)).then(receiveWith(1, true, true)).expect(not(historyUsesRecentHealthyIntervals))

  run bugEvictNewestSampleTest =
    firstReply.then(advance(4)).then(receiveWith(1, false, false)).expect(not(historyUsesRecentHealthyIntervals))

  run bugAcceptAtThresholdTest =
    firstReply.then(advance(8)).then(checkWith(pause, minDeviation, true)).expect(not(exactAvailabilityBoundary))

  run bugIgnoreMinDeviationTest =
    firstReply.then(advance(4)).then(receiveHeartbeat(1)).then(advance(4)).then(receiveHeartbeat(1))
      .then(advance(7)).then(checkWith(pause, 0, false)).expect(not(exactAvailabilityBoundary))

  run bugIgnoreAcceptablePauseTest =
    firstReply.then(advance(7)).then(checkWith(0, minDeviation, false)).expect(not(exactAvailabilityBoundary))

  run bugReentrantUnwatchDuringPublicationTest =
    firstReply.then(advance(8)).then(beginTermination).then(reenterWith(Unwatch, false))
      .expect(not(publicationIsSerialized))

  run bugKeepUnexecutedHeartbeatOnStopTest =
    startWatching.then(sendHeartbeat).then(stopWith(false)).expect(not(watcherCleanup))
}
