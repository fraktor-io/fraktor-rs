// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// Two walks over the stages of the control stream. `controlStep` follows one control, one ordinary message
// and a one-entry delivery window. `deliveryStep` follows a delivery stage whose outlet has demand only when
// a step says so, with the messages it does not number and with new incarnations of the peer.
// Model bounds: one sender, three sequence numbers, one pending message and one queued entry, three
// incarnations. The buffer of `deliveryStep` has room for one more. A UID stands for a unique address.
//
// Left out: log lines and the text of a quarantine reason, a reply before the peer is known (Pekko compares
// the address then, but nothing is pending before the handshake), and two systems that share a UID.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: remote/src/main/scala/org/apache/pekko/remote/artery/Control.scala:121-258, remote/src/main/scala/org/apache/pekko/remote/artery/SystemMessageDelivery.scala:83-330, remote/src/main/scala/org/apache/pekko/remote/artery/SystemMessageDelivery.scala:342-420
// spec: remote/src/test/scala/org/apache/pekko/remote/artery/OutboundControlJunctionSpec.scala:44-69, remote/src/test/scala/org/apache/pekko/remote/artery/InboundControlJunctionSpec.scala:54-82, remote/src/test/scala/org/apache/pekko/remote/artery/SystemMessageAckerSpec.scala:54-131, remote/src/test/scala/org/apache/pekko/remote/artery/SystemMessageDeliverySpec.scala:196-331
// Differences: none.
module artery_control_stages_contract {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/SystemMessageDelivery.scala:147-156
  type Phase = Idle | Injected | Sent | Observed | Routed | Missing | Accepted | Repeated | Pending | Quarantined | Resent | Drained
    | Expired | Disposed | Closed | Finished
    | Requested | Passed | Numbered | Retried | Refused | Taken | Held | Released | Renewed | Kept | Restarted
    | Cleared | Renumbered | Replaced | Settled

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/SystemMessageDelivery.scala:274-291
  // What the delivery stage pushed last, or the entry that waits in its resend queue.
  type Item = Nothing | Request | Plain | System(int)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/SystemMessageDelivery.scala:373-411
  type State = {
    phase: Phase, controls: int, ordinary: int, notified: int, forwarded: int,
    nacks: int, delivered: int, ack: int, sequence: int, dead: int, quarantined: bool,
    resent: int, completed: bool, expired: bool, disposed: bool, closed: bool, late: bool,
    association: int, seen: int, highest: int, pending: int, waiting: Item, demand: bool,
    pushes: int, last: Item, offered: int, lost: int, accepted: int, answers: int
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/SystemMessageDelivery.scala:99-104
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/SystemMessageDelivery.scala:99-104
  pure val initial: State = {
    phase: Idle, controls: 0, ordinary: 0, notified: 0, forwarded: 0, nacks: 0, delivered: 0,
    ack: 0, sequence: 0, dead: 0, quarantined: false, resent: 0, completed: false, expired: false, disposed: false, closed: false, late: false,
    association: 1, seen: 1, highest: 0, pending: 0, waiting: Nothing, demand: false,
    pushes: 0, last: Nothing, offered: 0, lost: 0, accepted: 0, answers: 0
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/SystemMessageDelivery.scala:218-219
  // A push uses up the demand.
  pure def push(s: State, sent: Item): State = { ...s, last: sent, pushes: s.pushes + 1, demand: false }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/SystemMessageDelivery.scala:302-316
  // The pending message goes to the dead letters. Nobody is quarantined.
  pure def clear(s: State): State = {
    ...s, lost: s.lost + s.pending, pending: 0, highest: 0, waiting: Nothing, seen: s.association
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/SystemMessageDelivery.scala:215-236
  // The entry is taken before a new incarnation clears the stage, so it is still pushed.
  pure def resend(s: State): State =
    if (not(s.demand) or s.waiting == Nothing) s
    else {
      val taken = { ...s, waiting: Nothing }
      push(if (s.seen == s.association) taken else clear(taken), s.waiting)
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/SystemMessageDelivery.scala:319-326
  pure def ask(s: State): State = resend({ ...s, demand: true })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/SystemMessageDelivery.scala:147-156
  pure def resendTick(s: State): State =
    if (s.waiting == Nothing and s.pending > 0) resend({ ...s, waiting: System(s.highest) }) else s

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/SystemMessageDelivery.scala:274-277
  pure def pushRequest(s: State): State = if (s.demand) push(s, Request) else s

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/SystemMessageDelivery.scala:284-291
  pure def pushOther(s: State): State =
    if (s.demand and s.waiting == Nothing) push(s, Plain) else resend({ ...s, waiting: Plain })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/SystemMessageDelivery.scala:246-267
  pure def pushSystem(s: State): State = {
    val ready = if (s.highest == 0) { ...s, seen: s.association } else if (s.seen == s.association) s else clear(s)
    val numbered = { ...ready, highest: ready.highest + 1, pending: ready.pending + 1, offered: ready.offered + 1 }
    if (numbered.demand and numbered.waiting == Nothing) push(numbered, System(numbered.highest))
    else resend({ ...numbered, waiting: System(numbered.highest) })
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/SystemMessageDelivery.scala:278-283
  pure def pushClear(s: State, incarnation: int): State = if (incarnation <= s.seen) clear(s) else s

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
  action retry: bool = all {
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
  action finish: bool = all { state.phase == Finished or state.phase == Settled, state' = state }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/SystemMessageDelivery.scala:274-277
  action passRequest: bool = all {
    state.phase == Idle,
    state' = { ...pushRequest(ask(state)), phase: Requested }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/SystemMessageDelivery.scala:284-291
  // The acker of the other system passes the message on as well, without a reply (409-412).
  action passOther: bool = all {
    state.phase == Requested,
    state' = { ...pushOther(ask(state)), phase: Passed, accepted: state.accepted + 1 }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/SystemMessageDelivery.scala:246-267
  action number: bool = all {
    state.phase == Passed,
    state' = { ...pushSystem(ask(state)), phase: Numbered }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/SystemMessageDelivery.scala:147-156
  // The tick uses the demand while the stage waits for its next element.
  action tickFirst: bool = all {
    state.phase == Numbered,
    state' = { ...resendTick(ask(state)), phase: Retried }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/SystemMessageDelivery.scala:274-277
  action refuseRequest: bool = all {
    state.phase == Retried,
    state' = { ...pushRequest(state), phase: Refused }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/SystemMessageDelivery.scala:147-156
  action tickAgain: bool = all {
    state.phase == Refused,
    state' = { ...resendTick(ask(state)), phase: Taken }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/SystemMessageDelivery.scala:284-291
  action holdOther: bool = all {
    state.phase == Taken,
    state' = { ...pushOther(state), phase: Held }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/SystemMessageDelivery.scala:319-326
  action releaseOther: bool = all {
    state.phase == Held,
    state' = { ...ask(state), phase: Released }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/SystemMessageDelivery.scala:56-68
  action renew: bool = all {
    state.phase == Released,
    state' = { ...state, phase: Renewed, association: 2 }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/SystemMessageDelivery.scala:278-283
  // The stage has not seen the second incarnation yet, so a notice for it changes nothing.
  action ignoreClear: bool = {
    nondet notice = Set(2, 3).oneOf()
    all {
      state.phase == Renewed,
      state' = { ...pushClear(ask(state), notice), phase: Kept }
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/SystemMessageDelivery.scala:246-254
  action restart: bool = all {
    state.phase == Kept,
    state' = { ...pushSystem(state), phase: Restarted }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/SystemMessageDelivery.scala:278-283
  action consumeClear: bool = {
    nondet notice = Set(1, 2).oneOf()
    all {
      state.phase == Restarted,
      state' = { ...pushClear(ask(state), notice), phase: Cleared }
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/SystemMessageDelivery.scala:246-267
  action renumber: bool = all {
    state.phase == Cleared,
    state' = { ...pushSystem(state), phase: Renumbered }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/SystemMessageDelivery.scala:228-233
  action replace: bool = all {
    state.phase == Renumbered,
    state' = { ...resendTick(ask({ ...state, association: 3 })), phase: Replaced }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/SystemMessageDelivery.scala:246-267
  action settle: bool = all {
    state.phase == Replaced,
    state' = { ...pushSystem(ask(state)), phase: Settled }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/artery/SystemMessageDeliverySpec.scala:259-287
  action controlStep: bool = any {
    inject, ordinary, intercept, pass, gap, accept,
    duplicate, send, overflow, retry, acknowledge, expire, dispose, close, attachLate, finish
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/SystemMessageDelivery.scala:243-326
  action deliveryStep: bool = any {
    passRequest, passOther, number, tickFirst, refuseRequest, tickAgain, holdOther, releaseOther,
    renew, ignoreClear, restart, consumeClear, renumber, replace, settle, finish
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/SystemMessageDelivery.scala:83-420
  action step: bool = any { controlStep, deliveryStep }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Control.scala:150-157
  val invariant: bool = all {
    state.ordinary <= state.controls,
    state.phase == Observed implies state.forwarded == 0,
    state.delivered == state.ack,
    state.dead == 1 iff state.quarantined,
    state.completed implies (state.resent == 1 and state.sequence == 1),
    state.late implies state.closed,
    state.closed implies state.disposed,
    state.disposed implies state.expired,
    state.offered == state.pending + state.lost,
    state.highest == 0 implies state.pending == 0,
    state.seen <= state.association,
    state.answers == 0
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/artery/SystemMessageDeliverySpec.scala:259-287
  run recoverTest = init
    .then(inject).then(ordinary).then(intercept).then(pass).then(gap).then(accept).then(duplicate).then(send).then(overflow).then(retry).then(acknowledge)
    .then(expire).then(dispose).then(close).then(attachLate)
    .expect(invariant and state.completed and state.late and state.notified == 1 and state.nacks == 1)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/SystemMessageDelivery.scala:243-326
  run deliveryTest = init
    .then(passRequest).expect(state.last == Request)
    .then(passOther).expect(state.last == Plain and state.accepted == 1)
    .then(number).expect(state.last == System(1))
    .then(tickFirst).expect(state.last == System(1) and state.pushes == 4)
    .then(refuseRequest).expect(state.pushes == 4)
    .then(tickAgain).then(holdOther).expect(state.pushes == 5)
    .then(releaseOther).expect(state.last == Plain and state.pushes == 6)
    .then(renew).then(ignoreClear).expect(state.pending == 1 and state.lost == 0)
    .then(restart).expect(state.last == System(1) and state.lost == 1)
    .then(consumeClear).expect(state.pending == 0 and state.lost == 2)
    .then(renumber).expect(state.last == System(1))
    .then(replace).expect(state.last == System(1) and state.pending == 0 and state.lost == 3)
    .then(settle).expect(invariant and state.last == System(1) and state.pushes == 10)
}
