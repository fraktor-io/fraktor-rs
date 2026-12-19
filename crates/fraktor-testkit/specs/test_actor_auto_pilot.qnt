// spec-kind: interface
// TestActor AutoPilot lifecycle and queue forwarding
// (crates/fraktor-testkit/src/test_kit/test_actor.rs), clean-room model from
// Pekko v2.0.0 TestKit.scala:130-149 and TestProbeSpec.scala:126-149:
//
// - `SetAutoPilot` installs a pilot in mailbox order (replacing any existing
//   pilot and dropping the previous pilot).
// - For every non-control message, `TestActor` runs the installed pilot first
//   (via `self.pilot.take()`), then consults the ignore filter, and finally
//   queues the message if not ignored.
// - Returning `KeepRunning` keeps the pilot installed; returning `NoAutoPilot`
//   removes and drops the pilot while still letting the triggering message
//   enter the queue.
// - Stopping the test actor sends the messages left in its queue and in its
//   mailbox to dead letters (TestKit.scala:144-149, Mailbox.scala:354-368).
// - Rust-specific abnormal transitions:
//   1. In-flight / deferred callback & re-entrancy: a pilot that sends a
//      follow-up message to the probe itself inside `run()` does not deadlock
//      or alias `self.pilot`; the triggering message is queued first and the
//      follow-up message is handled on the next mailbox turn.
//   2. Unexecuted Drop: replacing a pilot, returning `NoAutoPilot`, or
//      stopping the probe drops the installed pilot exactly once
//      (`installedPilots == droppedPilots + activePilots`).
//
// Two forms of the self-send. Pekko's `testActor` runs on the calling-thread
// dispatcher (TestKit.scala:188-198), whose loop takes the follow-up right
// after the trigger on the same thread (CallingThreadDispatcher.scala:279-310),
// so a sender's `tell` returns only after both turns: `sendTriggerSelfMessage`.
// A system without the testkit's dispatchers runs the test actor on the
// default one (test_kit_base.rs:658-664); there the follow-up can wait in the
// mailbox after the trigger's turn: `sendTriggerSelfHeld` leaves it in
// `pendingFollowups` until `handlePendingFollowup`. Pekko's test thread cannot
// observe that state.
//
// The follow-up's turn before the sender's `tell` returns is Pekko's result
// on the calling-thread dispatcher, and `sendTriggerSelfMessage` keeps it.
//
// A stop and a waiting follow-up. In Pekko the two race when the stop comes
// from inside the pilot's `run()` or from another thread: the stop reaches the
// test actor through its guardian (ActorSystem.scala:970-978) as a `Terminate`
// dispatched on the guardian's thread, while the calling-thread loop handles
// the system messages already enqueued before each message it takes
// (CallingThreadDispatcher.scala:223-310). The replay stops the probe from the
// test thread while the follow-up waits after `sendTriggerSelfHeld`, and its
// single-threaded drive decides the order. The model fixes no order between
// `handlePendingFollowup` and `completeStop`. It keeps only what holds in
// both: every message ends in exactly one of the queue, the mailbox and dead
// letters, the pilot is dropped exactly once, and no pilot runs after the
// stop.
module test_actor_auto_pilot {
  // 0 = None, 1 = PilotA, 2 = PilotB
  pure val PILOT_NONE = 0
  pure val PILOT_A = 1
  pure val PILOT_B = 2

  var running: bool
  var pilotKind: int
  var ignoreFiltered: bool
  var sent: int
  var ignoredMessages: int
  var queued: List[str]
  var forwardedA: List[str]
  var forwardedB: List[str]
  var installedPilots: int
  var droppedPilots: int
  var expectedPilotKind: int
  var pendingFollowups: int
  // Whether the last self-send left its follow-up in the mailbox.
  var selfSendHeld: bool
  var stopRequested: bool
  var deadLettered: List[str]
  var ops: int

  // No follow-up waits in the mailbox and no stop is on its way.
  val quiescent = pendingFollowups == 0 and not(stopRequested)

  action init = all {
    running' = true,
    pilotKind' = PILOT_NONE,
    ignoreFiltered' = false,
    sent' = 0,
    ignoredMessages' = 0,
    queued' = [],
    forwardedA' = [],
    forwardedB' = [],
    installedPilots' = 0,
    droppedPilots' = 0,
    expectedPilotKind' = PILOT_NONE,
    pendingFollowups' = 0,
    selfSendHeld' = false,
    stopRequested' = false,
    deadLettered' = [],
    ops' = 0,
  }

  action installPilot(kind: int): bool = all {
    running,
    quiescent,
    kind == PILOT_A or kind == PILOT_B,
    ops < 7,
    val hadPilot = pilotKind != PILOT_NONE
    all {
      pilotKind' = kind,
      installedPilots' = installedPilots + 1,
      droppedPilots' = if (hadPilot) droppedPilots + 1 else droppedPilots,
      running' = running,
      ignoreFiltered' = ignoreFiltered,
      sent' = sent,
      ignoredMessages' = ignoredMessages,
      queued' = queued,
      forwardedA' = forwardedA,
      forwardedB' = forwardedB,
      expectedPilotKind' = kind,
      pendingFollowups' = pendingFollowups,
      selfSendHeld' = selfSendHeld,
      stopRequested' = stopRequested,
      deadLettered' = deadLettered,
      ops' = ops + 1,
    }
  }

  action setIgnoreFilter(active: bool): bool = all {
    running,
    quiescent,
    ops < 7,
    ignoreFiltered' = active,
    running' = running,
    pilotKind' = pilotKind,
    sent' = sent,
    ignoredMessages' = ignoredMessages,
    queued' = queued,
    forwardedA' = forwardedA,
    forwardedB' = forwardedB,
    installedPilots' = installedPilots,
    droppedPilots' = droppedPilots,
    expectedPilotKind' = expectedPilotKind,
    pendingFollowups' = pendingFollowups,
    selfSendHeld' = selfSendHeld,
    stopRequested' = stopRequested,
    deadLettered' = deadLettered,
    ops' = ops + 1,
  }

  // Plain message: pilot forwards (if active), message enters queue unless ignored.
  action sendPlain(ignored: bool): bool = all {
    running,
    quiescent,
    ops < 7,
    not(ignored) or ignoreFiltered,
    val payload = if (ignored) "ignored" else "plain"
    all {
      sent' = sent + 1,
      ignoredMessages' = if (ignored) ignoredMessages + 1 else ignoredMessages,
      queued' = if (ignored) queued else queued.append(payload),
      forwardedA' = if (pilotKind == PILOT_A) forwardedA.append(payload) else forwardedA,
      forwardedB' = if (pilotKind == PILOT_B) forwardedB.append(payload) else forwardedB,
      running' = running,
      pilotKind' = pilotKind,
      ignoreFiltered' = ignoreFiltered,
      installedPilots' = installedPilots,
      droppedPilots' = droppedPilots,
      expectedPilotKind' = expectedPilotKind,
      pendingFollowups' = pendingFollowups,
      selfSendHeld' = selfSendHeld,
      stopRequested' = stopRequested,
      deadLettered' = deadLettered,
      ops' = ops + 1,
    }
  }

  // Stop message for the active pilot: pilot returns NoAutoPilot (does not
  // forward, drops itself), and the message still enters the queue.
  action sendStopToPilot = all {
    running,
    quiescent,
    pilotKind != PILOT_NONE,
    ops < 7,
    sent' = sent + 1,
    ignoredMessages' = ignoredMessages,
    queued' = queued.append("stop-pilot"),
    pilotKind' = PILOT_NONE,
    droppedPilots' = droppedPilots + 1,
    running' = running,
    ignoreFiltered' = ignoreFiltered,
    forwardedA' = forwardedA,
    forwardedB' = forwardedB,
    installedPilots' = installedPilots,
    expectedPilotKind' = PILOT_NONE,
    pendingFollowups' = pendingFollowups,
    selfSendHeld' = selfSendHeld,
    stopRequested' = stopRequested,
    deadLettered' = deadLettered,
    ops' = ops + 1,
  }

  // Rust abnormal transitions 1 & 3 (in-flight deferred / callback re-entrancy)
  // on the calling-thread dispatcher: the active pilot sends a follow-up to the
  // probe itself inside `run()` and returns KeepRunning, and the sender's
  // `tell` returns after both turns. Both messages enter the queue, and the
  // pilot forwards both.
  action sendTriggerSelfMessage = all {
    running,
    quiescent,
    pilotKind != PILOT_NONE,
    ops < 7,
    all {
      sent' = sent + 2,
      ignoredMessages' = ignoredMessages,
      queued' = queued.append("trigger-self").append("self-followup"),
      forwardedA' = if (pilotKind == PILOT_A) forwardedA.append("trigger-self").append("self-followup") else forwardedA,
      forwardedB' = if (pilotKind == PILOT_B) forwardedB.append("trigger-self").append("self-followup") else forwardedB,
      running' = running,
      pilotKind' = pilotKind,
      ignoreFiltered' = ignoreFiltered,
      installedPilots' = installedPilots,
      droppedPilots' = droppedPilots,
      expectedPilotKind' = expectedPilotKind,
      pendingFollowups' = pendingFollowups,
      selfSendHeld' = false,
      stopRequested' = stopRequested,
      deadLettered' = deadLettered,
      ops' = ops + 1,
    }
  }

  // The same self-send on the default dispatcher, seen after the trigger's
  // turn: the trigger is forwarded and queued, and the follow-up the pilot
  // sent waits in the mailbox.
  action sendTriggerSelfHeld = all {
    running,
    quiescent,
    pilotKind != PILOT_NONE,
    ops < 7,
    all {
      sent' = sent + 2,
      ignoredMessages' = ignoredMessages,
      queued' = queued.append("trigger-self"),
      forwardedA' = if (pilotKind == PILOT_A) forwardedA.append("trigger-self") else forwardedA,
      forwardedB' = if (pilotKind == PILOT_B) forwardedB.append("trigger-self") else forwardedB,
      running' = running,
      pilotKind' = pilotKind,
      ignoreFiltered' = ignoreFiltered,
      installedPilots' = installedPilots,
      droppedPilots' = droppedPilots,
      expectedPilotKind' = expectedPilotKind,
      pendingFollowups' = 1,
      selfSendHeld' = true,
      stopRequested' = stopRequested,
      deadLettered' = deadLettered,
      ops' = ops + 1,
    }
  }

  // The waiting follow-up takes its turn before any stop: the installed pilot
  // runs on it, and it enters the queue.
  action handlePendingFollowup = all {
    running,
    pendingFollowups > 0,
    ops < 7,
    all {
      sent' = sent,
      ignoredMessages' = ignoredMessages,
      queued' = queued.append("self-followup"),
      forwardedA' = if (pilotKind == PILOT_A) forwardedA.append("self-followup") else forwardedA,
      forwardedB' = if (pilotKind == PILOT_B) forwardedB.append("self-followup") else forwardedB,
      running' = running,
      pilotKind' = pilotKind,
      ignoreFiltered' = ignoreFiltered,
      installedPilots' = installedPilots,
      droppedPilots' = droppedPilots,
      expectedPilotKind' = expectedPilotKind,
      pendingFollowups' = 0,
      selfSendHeld' = selfSendHeld,
      stopRequested' = stopRequested,
      deadLettered' = deadLettered,
      ops' = ops + 1,
    }
  }

  // A stop asked for while the follow-up waits: it travels through the
  // guardian and has not reached the probe yet.
  action requestStop = all {
    running,
    pendingFollowups > 0,
    not(stopRequested),
    ops < 7,
    stopRequested' = true,
    running' = running,
    pilotKind' = pilotKind,
    ignoreFiltered' = ignoreFiltered,
    sent' = sent,
    ignoredMessages' = ignoredMessages,
    queued' = queued,
    forwardedA' = forwardedA,
    forwardedB' = forwardedB,
    installedPilots' = installedPilots,
    droppedPilots' = droppedPilots,
    expectedPilotKind' = expectedPilotKind,
    pendingFollowups' = pendingFollowups,
    selfSendHeld' = selfSendHeld,
    deadLettered' = deadLettered,
    ops' = ops + 1,
  }

  // The requested stop reaches the probe: the pilot is dropped exactly once,
  // and a follow-up still waiting goes to dead letters without reaching it.
  action completeStop = all {
    running,
    stopRequested,
    ops < 7,
    all {
      running' = false,
      droppedPilots' = droppedPilots + activePilots,
      pilotKind' = PILOT_NONE,
      expectedPilotKind' = PILOT_NONE,
      deadLettered' = if (pendingFollowups > 0) deadLettered.append("self-followup") else deadLettered,
      pendingFollowups' = 0,
      selfSendHeld' = selfSendHeld,
      stopRequested' = false,
      ignoreFiltered' = ignoreFiltered,
      sent' = sent,
      ignoredMessages' = ignoredMessages,
      queued' = queued,
      forwardedA' = forwardedA,
      forwardedB' = forwardedB,
      installedPilots' = installedPilots,
      ops' = ops + 1,
    }
  }

  // Rust abnormal transition 2 (Drop): stopping the probe drops any active pilot.
  action stopProbe = all {
    running,
    quiescent,
    ops < 7,
    val hadPilot = pilotKind != PILOT_NONE
    all {
      running' = false,
      pilotKind' = PILOT_NONE,
      droppedPilots' = if (hadPilot) droppedPilots + 1 else droppedPilots,
      ignoreFiltered' = ignoreFiltered,
      sent' = sent,
      ignoredMessages' = ignoredMessages,
      queued' = queued,
      forwardedA' = forwardedA,
      forwardedB' = forwardedB,
      installedPilots' = installedPilots,
      expectedPilotKind' = PILOT_NONE,
      pendingFollowups' = pendingFollowups,
      selfSendHeld' = selfSendHeld,
      stopRequested' = stopRequested,
      deadLettered' = deadLettered,
      ops' = ops + 1,
    }
  }

  // A message sent to the stopped probe goes to dead letters.
  action sendAfterStop = all {
    not(running),
    ops < 7,
    sent' = sent + 1,
    deadLettered' = deadLettered.append("plain"),
    running' = running,
    pilotKind' = pilotKind,
    ignoreFiltered' = ignoreFiltered,
    ignoredMessages' = ignoredMessages,
    queued' = queued,
    forwardedA' = forwardedA,
    forwardedB' = forwardedB,
    installedPilots' = installedPilots,
    droppedPilots' = droppedPilots,
    expectedPilotKind' = expectedPilotKind,
    pendingFollowups' = pendingFollowups,
    selfSendHeld' = selfSendHeld,
    stopRequested' = stopRequested,
    ops' = ops + 1,
  }

  action idle = all {
    ops >= 7 or not(running),
    running' = running,
    pilotKind' = pilotKind,
    ignoreFiltered' = ignoreFiltered,
    sent' = sent,
    ignoredMessages' = ignoredMessages,
    queued' = queued,
    forwardedA' = forwardedA,
    forwardedB' = forwardedB,
    installedPilots' = installedPilots,
    droppedPilots' = droppedPilots,
    expectedPilotKind' = expectedPilotKind,
    pendingFollowups' = pendingFollowups,
    selfSendHeld' = selfSendHeld,
    stopRequested' = stopRequested,
    deadLettered' = deadLettered,
    ops' = ops,
  }

  action step = any {
    installPilot(PILOT_A),
    installPilot(PILOT_B),
    setIgnoreFilter(true),
    setIgnoreFilter(false),
    sendPlain(false),
    sendPlain(true),
    sendStopToPilot,
    sendTriggerSelfMessage,
    sendTriggerSelfHeld,
    handlePendingFollowup,
    requestStop,
    completeStop,
    stopProbe,
    idle,
  }

  val activePilots = if (pilotKind == PILOT_NONE) 0 else 1
  val pilotDropAccounting = installedPilots == droppedPilots + activePilots
  val pilotActivityMatchesContract = pilotKind == expectedPilotKind
  val noPilotWhenStopped = not(running) implies pilotKind == PILOT_NONE
  val forwardedWithinSent = forwardedA.length() + forwardedB.length() <= sent
  // Every message sent to the probe and not ignored is in exactly one place:
  // taken from its queue, waiting in its mailbox, or in dead letters.
  val queuedMatchesFilter =
    queued.length() + pendingFollowups + deadLettered.length() == sent - ignoredMessages
  val pendingOnlyWhileRunning = pendingFollowups > 0 implies running
  // On the calling-thread dispatcher the follow-up's turn ends before the
  // sender's `tell` returns: only a held self-send leaves one waiting.
  val pendingOnlyAfterHeldSelfSend = pendingFollowups > 0 implies selfSendHeld

  val invariant =
    pilotDropAccounting
      and pilotActivityMatchesContract
      and noPilotWhenStopped
      and forwardedWithinSent
      and queuedMatchesFilter
      and pendingOnlyWhileRunning
      and pendingOnlyAfterHeldSelfSend

  // Pekko TestProbeSpec.scala:126 ("have an AutoPilot")
  run haveAnAutoPilotTest =
    init
      .then(installPilot(PILOT_A))
      .then(sendPlain(false))
      .then(sendPlain(false))
      .then(sendStopToPilot)
      .then(sendPlain(false))
      .expect(pilotKind == PILOT_NONE and forwardedA == ["plain", "plain"]
        and queued == ["plain", "plain", "stop-pilot", "plain"] and droppedPilots == 1 and invariant)

  // Replacing an active pilot drops the old one and routes subsequent messages to the new pilot.
  run replaceAutoPilotTest =
    init
      .then(installPilot(PILOT_A))
      .then(sendPlain(false))
      .then(installPilot(PILOT_B))
      .then(sendPlain(false))
      .then(sendStopToPilot)
      .expect(pilotKind == PILOT_NONE and forwardedA == ["plain"] and forwardedB == ["plain"]
        and queued == ["plain", "plain", "stop-pilot"] and installedPilots == 2 and droppedPilots == 2 and invariant)

  // Pilot runs before ignore filter: ignored message is forwarded by pilot, not queued.
  run pilotRunsBeforeIgnoreFilterTest =
    init
      .then(installPilot(PILOT_A))
      .then(setIgnoreFilter(true))
      .then(sendPlain(true))
      .then(sendPlain(false))
      .expect(forwardedA == ["ignored", "plain"] and queued == ["plain"] and invariant)

  // Rust abnormal transitions 1 & 3: pilot sends a follow-up to self inside
  // run(), and the follow-up waits in the mailbox for its own turn.
  run pilotSelfSendReentrancyTest =
    init
      .then(installPilot(PILOT_A))
      .then(sendTriggerSelfHeld)
      .expect(pendingFollowups == 1 and forwardedA == ["trigger-self"] and queued == ["trigger-self"]
        and pilotKind == PILOT_A and droppedPilots == 0 and invariant)
      .then(handlePendingFollowup)
      .then(sendStopToPilot)
      .expect(pilotKind == PILOT_NONE and forwardedA == ["trigger-self", "self-followup"]
        and queued == ["trigger-self", "self-followup", "stop-pilot"] and droppedPilots == 1 and invariant)

  // A sender's tell returns after the follow-up's turn, so a stop from the
  // test thread finds nothing waiting: the follow-up is forwarded and queued.
  run stopAfterSelfSendTest =
    init
      .then(installPilot(PILOT_A))
      .then(sendTriggerSelfMessage)
      .then(stopProbe)
      .then(sendAfterStop)
      .expect(not(running) and droppedPilots == 1 and forwardedA == ["trigger-self", "self-followup"]
        and queued == ["trigger-self", "self-followup"] and deadLettered == ["plain"] and invariant)

  // Rust abnormal transitions 1 & 2: a stop requested while the follow-up
  // waits. This order is the drive's, and the model allows the reverse: only
  // the invariant checks the reverse order, which the replay cannot produce.
  run stopWhileFollowupPendingTest =
    init
      .then(installPilot(PILOT_A))
      .then(sendTriggerSelfHeld)
      .then(requestStop)
      .expect(running and pendingFollowups == 1 and pilotKind == PILOT_A and invariant)
      .then(handlePendingFollowup)
      .then(completeStop)
      .then(sendAfterStop)
      .expect(not(running) and pilotKind == PILOT_NONE and installedPilots == 1 and droppedPilots == 1
        and forwardedA == ["trigger-self", "self-followup"] and queued == ["trigger-self", "self-followup"]
        and deadLettered == ["plain"] and invariant)

  // Rust abnormal transition 2: stopping the probe drops the installed pilot.
  run stopProbeDropsActivePilotTest =
    init
      .then(installPilot(PILOT_A))
      .then(sendPlain(false))
      .then(stopProbe)
      .then(sendAfterStop)
      .expect(not(running) and pilotKind == PILOT_NONE and installedPilots == 1 and droppedPilots == 1
        and forwardedA == ["plain"] and queued == ["plain"] and deadLettered == ["plain"] and invariant)
}
