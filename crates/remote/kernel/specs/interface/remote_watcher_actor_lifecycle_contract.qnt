// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// A single watch from actor startup through the first reply deadline and shutdown.
// The first probe arms the grace timer. Its expiry starts failure detection. Only
// a subsequent reaper tick with an expired detector can quarantine the peer.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: remote/src/main/scala/org/apache/pekko/remote/RemoteActorRefProvider.scala:176-177, remote/src/main/scala/org/apache/pekko/remote/RemoteWatcher.scala:104-203, remote/src/main/scala/org/apache/pekko/remote/RemoteWatcher.scala:221-288, remote/src/main/scala/org/apache/pekko/remote/RemoteWatcher.scala:305-324
// spec: remote/src/test/scala/org/apache/pekko/remote/artery/RemoteWatcherSpec.scala:111-240
// Differences: none.
module remote_watcher_actor_lifecycle_contract {
  // fraktor-added: bound the walk to one peer, two heartbeat periods and a tick after stop.
  type Stage = New | Ready | Refused | Watching | Probing | Answered | Silent | Healthy | Reaped | Repeated | Stopped

  // fraktor-added: stage and enabled select inputs. The other fields are observable per incarnation.
  type State = {
    stage: Stage, enabled: bool, running: bool, periodic: int, watches: int, warnings: int,
    probes: int, timers: int, replies: int, samples: int, quarantines: int, reports: int, lateTicks: int,
  }

  // fraktor-added: one state per system actor.
  var state: State

  // fraktor-added: no actor and no effects before creation.
  pure val initial: State = {
    stage: New, enabled: false, running: false, periodic: 0, watches: 0, warnings: 0,
    probes: 0, timers: 0, replies: 0, samples: 0, quarantines: 0, reports: 0, lateTicks: 0,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteActorRefProvider.scala:176-177
  pure def allowed(cluster: bool, unsafeOverride: bool): bool = cluster or unsafeOverride

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteWatcher.scala:142-149
  pure def started(cluster: bool, unsafeOverride: bool): State =
    { ...initial, stage: Ready, enabled: allowed(cluster, unsafeOverride), running: true, periodic: 2 }

  // fraktor-added: begin outside the actor lifetime.
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteWatcher.scala:142-144
  action start: bool = {
    nondet cluster = Bool.oneOf()
    nondet unsafeOverride = Bool.oneOf()
    all { state.stage == New, state' = started(cluster, unsafeOverride) }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteWatcher.scala:221-247
  action watchRemote: bool = all {
    state.stage == Ready,
    state' = if (state.enabled) { ...state, stage: Watching, watches: 1 }
             else { ...state, stage: Refused, warnings: 1 },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteWatcher.scala:179-193
  action receiveHeartbeatRsp: bool = all {
    state.stage == Probing,
    state' = { ...state, stage: Answered, samples: 1, replies: 1 },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteWatcher.scala:320-324
  action firstHeartbeatTimeout: bool = all {
    state.stage == Probing or state.stage == Answered,
    state' = if (state.stage == Answered) { ...state, stage: Healthy }
             else { ...state, stage: Silent, samples: 1 },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteWatcher.scala:146-150
  action stop: bool = all {
    Set(Refused, Probing, Repeated, Reaped).contains(state.stage),
    state' = { ...initial, stage: Stopped },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteWatcher.scala:195-203
  action advancePeriodicTick: bool = all {
    Set(Watching, Silent, Healthy, Stopped).contains(state.stage),
    state' = match state.stage {
      | Watching => { ...state, stage: Probing, probes: 1, timers: 1 }
      | Silent => { ...state, stage: Reaped, quarantines: 1, reports: 1 }
      | Healthy => { ...state, stage: Repeated, probes: 2 }
      | _ => initial
    },
  }

  // fraktor-added: the threaded replay fixes the provider and follows the missing-reply scenario.
  action startCluster: bool = all {
    state.stage == New,
    state' = started(true, false),
  }

  // fraktor-added: let the first detector deadline pass before ending the threaded run.
  action stopReaped: bool = all { state.stage == Reaped, stop }

  // fraktor-added: one complete walk including an advance beyond both cancellation deadlines.
  action backgroundStep: bool =
    any { startCluster, watchRemote, firstHeartbeatTimeout, advancePeriodicTick, stopReaped }

  // fraktor-added: the scheduler can be advanced after stopping, including with a pending one-shot.
  action step: bool = any { start, watchRemote, receiveHeartbeatRsp, firstHeartbeatTimeout, stop, advancePeriodicTick }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteWatcher.scala:142-150
  val invariant: bool = and {
    state.periodic == (if (state.running) 2 else 0),
    state.lateTicks == 0,
    state.watches > 0 implies state.enabled,
    state.quarantines == state.reports,
    state.reports > 0 implies (state.samples == 1 and state.replies == 0),
    state.probes > 0 implies state.timers == 1,
  }

  // fraktor-added: missed first reply, expired detector, then a tick after shutdown.
  run missingFirstReplyTest = init.then(state' = started(true, false)).then(watchRemote)
    .then(advancePeriodicTick).then(firstHeartbeatTimeout).then(advancePeriodicTick)
    .expect(state.reports == 1).then(stop).then(advancePeriodicTick).expect(state == initial)

  // fraktor-added: a response before expiry suppresses the extra sample.
  run timelyReplyTest = init.then(state' = started(false, true)).then(watchRemote)
    .then(advancePeriodicTick).then(receiveHeartbeatRsp).then(firstHeartbeatTimeout).then(advancePeriodicTick)
    .expect(state.samples == 1 and state.probes == 2 and state.reports == 0)

  // fraktor-added: outside a cluster both settings default to false.
  run deniedTest = init.then(state' = started(false, false)).then(watchRemote)
    .expect(state.watches == 0 and state.warnings == 1)

  // fraktor-added: a pending first-response timer cannot restart a stopped actor.
  run stopBeforeDeadlineTest = init.then(state' = started(true, true)).then(watchRemote)
    .then(advancePeriodicTick).then(stop).then(advancePeriodicTick).expect(state == initial)
}
