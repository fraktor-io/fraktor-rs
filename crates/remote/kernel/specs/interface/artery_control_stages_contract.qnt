// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// One control, one ordinary message and a one-entry delivery window.
// Model bounds: one sender, three sequence numbers, one resend, sixteen reachable states.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: remote/src/main/scala/org/apache/pekko/remote/artery/Control.scala:121-258, remote/src/main/scala/org/apache/pekko/remote/artery/SystemMessageDelivery.scala:83-330, remote/src/main/scala/org/apache/pekko/remote/artery/SystemMessageDelivery.scala:342-420
// spec: remote/src/test/scala/org/apache/pekko/remote/artery/OutboundControlJunctionSpec.scala:44-69, remote/src/test/scala/org/apache/pekko/remote/artery/InboundControlJunctionSpec.scala:54-82, remote/src/test/scala/org/apache/pekko/remote/artery/SystemMessageAckerSpec.scala:54-131, remote/src/test/scala/org/apache/pekko/remote/artery/SystemMessageDeliverySpec.scala:196-331
// Differences: none.
module artery_control_stages_contract {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/SystemMessageDelivery.scala:147-156
  type Phase = Idle | Injected | Sent | Observed | Routed | Missing | Accepted | Repeated | Pending | Quarantined | Resent | Drained
    | Expired | Disposed | Closed | Finished

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/SystemMessageDelivery.scala:373-411
  type State = {
    phase: Phase, controls: int, ordinary: int, notified: int, forwarded: int,
    nacks: int, delivered: int, ack: int, sequence: int, dead: int, quarantined: bool,
    resent: int, completed: bool, expired: bool, disposed: bool, closed: bool, late: bool
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/SystemMessageDelivery.scala:99-104
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/SystemMessageDelivery.scala:99-104
  pure val initial: State = {
    phase: Idle, controls: 0, ordinary: 0, notified: 0, forwarded: 0, nacks: 0, delivered: 0,
    ack: 0, sequence: 0, dead: 0, quarantined: false, resent: 0, completed: false, expired: false, disposed: false, closed: false, late: false
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/SystemMessageDelivery.scala:99-104
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Control.scala:215-250
  action inject: bool = all {
    state.phase == Idle,
    state' = { ...state, phase: Injected, controls: 1 }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Control.scala:220-233
  action ordinary: bool = all {
    state.phase == Injected,
    state' = { ...state, phase: Sent, ordinary: 1 }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Control.scala:150-157
  action intercept: bool = all {
    state.phase == Sent,
    state' = { ...state, phase: Observed, notified: 1 }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Control.scala:155-157
  action pass: bool = all {
    state.phase == Observed,
    state' = { ...state, phase: Routed, forwarded: 1 }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/SystemMessageDelivery.scala:392-407
  action gap: bool = {
    nondet incoming = Set(2, 3).oneOf()
    all {
      state.phase == Routed,
      incoming > state.ack + 1,
      state' = { ...state, phase: Missing, nacks: state.nacks + 1 }
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/SystemMessageDelivery.scala:373-382
  action accept: bool = all {
    state.phase == Missing,
    state' = { ...state, phase: Accepted, delivered: 1, ack: 1 }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/SystemMessageDelivery.scala:383-391
  action duplicate: bool = all {
    state.phase == Accepted,
    state' = { ...state, phase: Repeated, ack: 1 }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/SystemMessageDelivery.scala:246-267
  action send: bool = all {
    state.phase == Repeated,
    state' = { ...state, phase: Pending, sequence: 1 }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/SystemMessageDelivery.scala:268-272
  action overflow: bool = all {
    state.phase == Pending,
    state' = { ...state, phase: Quarantined, dead: 1, quarantined: true }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/SystemMessageDelivery.scala:147-156
  action tick: bool = all {
    state.phase == Quarantined,
    state' = { ...state, phase: Resent, resent: 1 }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/SystemMessageDelivery.scala:195-213
  action acknowledge: bool = all {
    state.phase == Resent,
    state' = { ...state, phase: Drained, completed: true }
  }

  // The remaining actions exercise fresh materializations sharing the same control subject.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/SystemMessageDelivery.scala:295-300
  action expire: bool = all {
    state.phase == Drained,
    state' = { ...state, phase: Expired, expired: true }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/SystemMessageDelivery.scala:131-138
  action dispose: bool = all {
    state.phase == Expired,
    state' = { ...state, phase: Disposed, disposed: true }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/SystemMessageDelivery.scala:171-177
  action close: bool = all {
    state.phase == Disposed,
    state' = { ...state, phase: Closed, closed: true }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/SystemMessageDelivery.scala:122-129
  action attachLate: bool = all {
    state.phase == Closed,
    state' = { ...state, phase: Finished, late: true }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/SystemMessageDelivery.scala:208-209
  action finish: bool = all { state.phase == Finished, state' = state }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/artery/SystemMessageDeliverySpec.scala:259-287
  action step: bool = any {
    inject, ordinary, intercept, pass, gap, accept,
    duplicate, send, overflow, tick, acknowledge, expire, dispose, close, attachLate, finish
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Control.scala:150-157
  val invariant: bool = all {
    state.ordinary <= state.controls,
    state.phase == Observed implies state.forwarded == 0,
    state.delivered == state.ack,
    state.dead == 1 iff state.quarantined,
    state.completed implies (state.resent == 1 and state.sequence == 1),
    state.late implies state.closed,
    state.closed implies state.disposed,
    state.disposed implies state.expired
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/artery/SystemMessageDeliverySpec.scala:259-287
  run recoverTest = init
    .then(inject).then(ordinary).then(intercept).then(pass).then(gap).then(accept).then(duplicate).then(send).then(overflow).then(tick).then(acknowledge)
    .then(expire).then(dispose).then(close).then(attachLate)
    .expect(invariant and state.completed and state.late and state.notified == 1 and state.nacks == 1)
}
