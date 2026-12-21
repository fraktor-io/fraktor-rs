// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
module remote_idle_shutdown {
  // ordinary and control track shutdown::OutboundStreamState.
  // tPhase tracks shutdown::TransportShutdownPhase.
  // Pekko v2.0.0 Artery outbound idle shutdown (Association.scala:549-760, 1210-1238) and
  // coordinated transport shutdown (ArteryTransport.scala:643-705) (#443).
  // One time unit is 250 ms: stop-idle 1 s, connection-timeout 2 s, quarantine-idle 4 s,
  // stop-quarantined-after-idle 3 s, remove-quarantined-association-after 1 s.
  pure val STOP_IDLE = 4
  pure val INTERVAL = 2
  pure val INITIAL_DELAY = 12
  pure val QUARANTINE_IDLE = 16
  pure val STOP_QUARANTINED = 12
  pure val REMOVE_AFTER = 4

  var now: int
  var lastTraffic: int
  var lastUsed: int
  var ordinary: str
  var control: str
  var killSwitch: bool
  var idleNext: int
  var stopNext: int
  var peerUid: int
  var quarantined: Set[int]
  var compression: Set[int]
  var tPhase: str
  var pending: int
  var timeoutArmed: bool
  var tsCount: int

  val removed: bool = control == "removed"
  val currentQuarantined: bool = peerUid != 0 and quarantined.contains(peerUid)

  action keepTransport: bool = all {
    tPhase' = tPhase, pending' = pending, timeoutArmed' = timeoutArmed, tsCount' = tsCount,
  }
  action keepTimers: bool = all { idleNext' = idleNext, stopNext' = stopNext }
  action keepQuarantine: bool = all { peerUid' = peerUid, quarantined' = quarantined, compression' = compression }
  action keepStreams: bool = all { ordinary' = ordinary, control' = control, killSwitch' = killSwitch }
  action keepAssociation: bool = all {
    now' = now, lastTraffic' = lastTraffic, lastUsed' = lastUsed, keepStreams, keepTimers, keepQuarantine,
  }

  action init: bool = all {
    now' = 0, lastTraffic' = 0, lastUsed' = 0, ordinary' = "active", control' = "active", killSwitch' = true,
    idleNext' = INITIAL_DELAY, stopNext' = -1, peerUid' = 0, quarantined' = Set(), compression' = Set(),
    tPhase' = "running", pending' = 0, timeoutArmed' = false, tsCount' = 0,
  }

  // A new UID is a new incarnation: it resets the idle age and cancels stop-quarantined-after-idle.
  action handshake(uid: int): bool = all {
    not(removed), not(quarantined.contains(uid)), keepTransport, keepStreams,
    val newIncarnation = peerUid != 0 and peerUid != uid
    all {
      now' = now, lastTraffic' = lastTraffic, lastUsed' = if (newIncarnation) now else lastUsed,
      idleNext' = idleNext, stopNext' = if (newIncarnation) -1 else stopNext,
    },
    peerUid' = uid, quarantined' = quarantined,
    compression' = compression.exclude(if (peerUid != 0 and peerUid != uid) Set(peerUid) else Set()).union(Set(uid)),
  }
  action elapse(d: int): bool = all {
    idleNext < 0 or now + d < idleNext, stopNext < 0 or now + d < stopNext, now + d <= 40,
    keepTransport, keepStreams, keepTimers, keepQuarantine,
    now' = now + d, lastTraffic' = lastTraffic, lastUsed' = lastUsed,
  }
  action send: bool = all {
    not(removed), not(currentQuarantined), keepTransport, keepTimers, keepQuarantine,
    now' = now, lastUsed' = now, lastTraffic' = now,
    ordinary' = "active", control' = control, killSwitch' = killSwitch,
  }
  // Rematerializing the control stream re-arms an idle timer cancelled by a quarantine abort.
  // Injected control messages bypass OutboundHandshake, so they keep the idle age; a send to a
  // quarantined peer restarts stop-quarantined-after-idle (Association.sendControl).
  action sendControl: bool = all {
    not(removed), keepTransport, keepQuarantine,
    idleNext' = if (idleNext < 0) now + INITIAL_DELAY else idleNext,
    stopNext' = if (currentQuarantined) now + STOP_QUARANTINED else stopNext,
    now' = now, lastTraffic' = lastTraffic, lastUsed' = lastUsed,
    ordinary' = ordinary, control' = "active", killSwitch' = true,
  }
  action quarantine: bool = all {
    not(removed), peerUid != 0, not(quarantined.contains(peerUid)), keepTransport, keepStreams,
    now' = now, lastTraffic' = lastTraffic, lastUsed' = now,
    peerUid' = peerUid, quarantined' = quarantined.union(Set(peerUid)), compression' = compression.exclude(Set(peerUid)),
    idleNext' = idleNext, stopNext' = now + STOP_QUARANTINED,
  }
  // Fires every timer due at or before `earliest + delay` in deadline order; the idle timer wins ties.
  // `delay == 0` fires at the earliest armed deadline; `delay > 0` models late fixed-delay delivery.
  action fireTimers(delay: int): bool = {
    val earliest = if (idleNext < 0) stopNext else if (stopNext < 0) idleNext else if (idleNext <= stopNext) idleNext else stopNext
    val t = earliest + delay
    val idleDue0 = idleNext >= 0 and idleNext <= t
    val stopDue0 = stopNext >= 0 and stopNext <= t
    val stopFirst = stopDue0 and (not(idleDue0) or stopNext < idleNext)
    val stopFirstAbort = stopFirst and currentQuarantined
    val idleRuns = idleDue0 and not(stopFirstAbort)
    val idleFor = t - lastUsed
    val idleQuarantine = idleRuns and idleFor >= QUARANTINE_IDLE and not(currentQuarantined)
    val idleMark = idleQuarantine and peerUid != 0
    val idleAbort = idleQuarantine and peerUid == 0
    val idleStop = idleRuns and not(idleQuarantine) and idleFor >= STOP_IDLE
    val q1 = if (idleMark) quarantined.union(Set(peerUid)) else quarantined
    val stop1 = if (idleMark) t + STOP_QUARANTINED else if (stopFirst) -1 else stopNext
    val stopAfterDue = stop1 >= 0 and stop1 <= t
    val abort = stopFirstAbort or idleAbort or (stopAfterDue and peerUid != 0 and q1.contains(peerUid))
    val ord1 = if (idleStop and ordinary == "active") "stopped_idle" else ordinary
    all {
      earliest >= 0, delay >= 0, delay == 0 or t <= 40,
      keepTransport, lastTraffic' = lastTraffic, lastUsed' = if (idleMark) t else lastUsed, now' = t,
      peerUid' = peerUid,
      quarantined' = q1, compression' = if (idleMark) compression.exclude(Set(peerUid)) else compression,
      idleNext' = if (abort) -1 else if (idleRuns) t + INTERVAL else idleNext,
      stopNext' = if (stopAfterDue) -1 else stop1,
      ordinary' = if (abort and ord1 == "active") "stopped_quarantined" else ord1,
      control' = if (abort and control == "active") "stopped_quarantined" else control,
      killSwitch' = if (abort or (idleStop and control == "active")) false else killSwitch,
    }
  }
  // A deferred timer callback with nothing due must not change any state.
  action staleTick: bool = all {
    idleNext < 0 or now < idleNext, stopNext < 0 or now < stopNext, keepTransport, keepAssociation,
  }
  action removeUnused: bool = all {
    not(removed), now - lastUsed >= REMOVE_AFTER, peerUid == 0 or currentQuarantined,
    keepTransport, keepQuarantine, now' = now, lastTraffic' = lastTraffic, lastUsed' = lastUsed,
    ordinary' = "removed", control' = "removed", killSwitch' = false, idleNext' = -1, stopNext' = -1,
  }

  action registerStream: bool = all {
    tPhase == "running", pending < 2, keepAssociation,
    tPhase' = tPhase, pending' = pending + 1, timeoutArmed' = timeoutArmed, tsCount' = tsCount,
  }
  action transportShutdown: bool = all {
    keepAssociation, pending' = pending, timeoutArmed' = timeoutArmed, tsCount' = tsCount,
    tPhase' = if (tPhase == "running") "flushing" else tPhase,
  }
  action beginTransportShutdown: bool = all {
    keepAssociation, pending' = pending, tPhase' = "shutting_down", timeoutArmed' = false, tsCount' = tsCount + 1,
  }
  action flushFinished(scheduled: bool): bool = all {
    tPhase == "flushing",
    if (pending == 0 or not(scheduled)) beginTransportShutdown
    else all { keepAssociation, tPhase' = "draining", pending' = pending, timeoutArmed' = true, tsCount' = tsCount },
  }
  action streamCompleted: bool = all {
    pending > 0,
    val last = tPhase == "draining" and pending == 1
    all {
      keepAssociation, pending' = pending - 1,
      tPhase' = if (last) "shutting_down" else tPhase,
      timeoutArmed' = if (last) false else timeoutArmed,
      tsCount' = if (last) tsCount + 1 else tsCount,
    },
  }
  action streamsTimeout: bool =
    if (tPhase == "draining") beginTransportShutdown else all { keepAssociation, keepTransport }
  action transportShutdownFinished: bool = all {
    keepAssociation, pending' = pending, timeoutArmed' = timeoutArmed, tsCount' = tsCount,
    tPhase' = if (tPhase == "shutting_down") "terminated" else tPhase,
  }

  action step: bool = {
    nondet uid = Set(1, 2).oneOf()
    nondet d = Set(1, 2, 3).oneOf()
    nondet delay = Set(0, 1, 2).oneOf()
    nondet scheduled = Set(true, false).oneOf()
    any {
      handshake(uid), elapse(d), send, sendControl, quarantine, fireTimers(delay), staleTick, removeUnused,
      registerStream, transportShutdown, flushFinished(scheduled), streamCompleted, streamsTimeout,
      transportShutdownFinished,
    }
  }

  val idleStopRespectsTraffic: bool = ordinary == "stopped_idle" implies now - lastTraffic >= STOP_IDLE
  val timersInFuture: bool = (idleNext < 0 or idleNext > now) and (stopNext < 0 or stopNext > now)
  val removedHasNoTimers: bool = removed implies (idleNext < 0 and stopNext < 0 and not(killSwitch))
  val removalRequiresQuarantineOrUnknown: bool = removed implies (peerUid == 0 or currentQuarantined)
  val quarantinedHasNoCompression: bool = currentQuarantined implies not(compression.contains(peerUid))
  val transportShutdownAtMostOnce: bool = tsCount <= 1
  val terminalIsClean: bool =
    (tPhase == "shutting_down" or tPhase == "terminated") implies (not(timeoutArmed) and tsCount == 1)
  val invariant: bool = and {
    idleStopRespectsTraffic, timersInFuture, removedHasNoTimers, removalRequiresQuarantineOrUnknown,
    quarantinedHasNoCompression, transportShutdownAtMostOnce, terminalIsClean, pending >= 0,
  }

  run idleStopAndResumeTest =
    init.then(handshake(1)).then(send).then(elapse(3)).then(send).then(fireTimers(0)).then(fireTimers(0))
      .then(sendControl).then(fireTimers(0)).then(fireTimers(0)).then(send)

  run idleQuarantineTest =
    init.then(handshake(1)).then(fireTimers(0)).then(fireTimers(0)).then(fireTimers(0)).then(staleTick)
      .then(handshake(2)).then(send)

  run quarantineRemovalTest =
    init.then(handshake(1)).then(send).then(elapse(3)).then(quarantine).then(elapse(2)).then(sendControl)
      .then(fireTimers(0)).then(fireTimers(0)).then(fireTimers(0)).then(fireTimers(0)).then(removeUnused).then(staleTick)

  run abortRearmTest =
    init.then(handshake(1)).then(send).then(elapse(3)).then(quarantine).then(fireTimers(0)).then(fireTimers(0))
      .then(fireTimers(0)).then(handshake(2)).then(sendControl).then(send)

  run unknownPeerRemovalTest =
    init.then(elapse(3)).then(elapse(2)).then(removeUnused).then(staleTick)

  run transportStreamsTimeoutTest =
    init.then(registerStream).then(transportShutdown).then(transportShutdown).then(flushFinished(true))
      .then(streamsTimeout).then(streamsTimeout).then(streamCompleted).then(transportShutdownFinished)
      .then(transportShutdown)

  run transportSchedulerUnavailableTest =
    init.then(registerStream).then(transportShutdown).then(flushFinished(false)).then(transportShutdownFinished)

  run delayedTimerDeliveryTest =
    init.then(handshake(1)).then(send).then(fireTimers(2))
      .then(fireTimers(2)).then(fireTimers(2)).then(sendControl).then(fireTimers(2))

  run delayedTimerStopAndResumeTest =
    init.then(handshake(1)).then(send).then(fireTimers(2)).then(send)
      .then(fireTimers(2)).then(send)

  action fireTimersFixedRate(delay: int): bool = {
    val earliest = if (idleNext < 0) stopNext else if (stopNext < 0) idleNext else if (idleNext <= stopNext) idleNext else stopNext
    val t = earliest + delay
    all {
      earliest >= 0, delay > 0, idleNext >= 0, idleNext <= t,
      keepTransport, keepQuarantine,
      now' = t, lastTraffic' = lastTraffic, lastUsed' = lastUsed,
      ordinary' = if (t - lastUsed >= STOP_IDLE and ordinary == "active") "stopped_idle" else ordinary,
      control' = control, killSwitch' = if (t - lastUsed >= STOP_IDLE) false else killSwitch,
      idleNext' = idleNext + INTERVAL, stopNext' = stopNext,
    }
  }

  action quarantineKeepingCompression: bool = all {
    not(removed), peerUid != 0, not(quarantined.contains(peerUid)), keepTransport, keepStreams,
    now' = now, lastTraffic' = lastTraffic, lastUsed' = now,
    peerUid' = peerUid, quarantined' = quarantined.union(Set(peerUid)), compression' = compression,
    idleNext' = idleNext, stopNext' = now + STOP_QUARANTINED,
  }

  run quarantinedEchoControlRestartTest =
    init.then(handshake(1)).then(send).then(quarantine).then(elapse(2)).then(sendControl)
      .then(fireTimers(0)).then(fireTimers(0))

  run bugDelayedTimerFixedRateTest =
    init.then(handshake(1)).then(send).then(fireTimersFixedRate(2)).expect(not(timersInFuture))

  run bugQuarantineKeepsCompressionTest =
    init.then(handshake(1)).then(send).then(quarantineKeepingCompression).expect(not(quarantinedHasNoCompression))
}
