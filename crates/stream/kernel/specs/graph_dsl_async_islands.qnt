// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Quint specification of GraphDsl cross-island async boundary handoff (#114).
// Sources (Pekko v2.0.0, commit 9fbd2283b1cf701c90a1223bf621942c191db61f):
//   - PhasedFusingActorMaterializer.scala:573-576,795-827; ActorGraphInterpreter.scala:153-325,426-607
module graph_dsl_async_islands {
  pure val BUFFER_CAP = 2
  pure val BATCH_SIZE = 1
  pure val MAX_ELEMS = 3

  type State = {
    upInit: bool, downInit: bool, upDemand: int, upSent: int, upDone: bool, upFailed: bool,
    upCancelled: bool, upCancelHasCause: bool, toDownQueue: int, pendingComplete: bool,
    pendingError: bool, toUpReq: int, pendingCancel: bool, pendingCancelCause: bool,
    downBuffered: int, downInFlight: int, downDelivered: int, downCompleted: bool,
    downFailed: bool, downFailedByUpstream: bool, downCancelled: bool,
  }
  var st: State
  pure val initial: State = {
    upInit: false, downInit: false, upDemand: 0, upSent: 0, upDone: false, upFailed: false,
    upCancelled: false, upCancelHasCause: false, toDownQueue: 0, pendingComplete: false,
    pendingError: false, toUpReq: 0, pendingCancel: false, pendingCancelCause: false,
    downBuffered: 0, downInFlight: 0, downDelivered: 0, downCompleted: false,
    downFailed: false, downFailedByUpstream: false, downCancelled: false,
  }

  action init: bool = st' = initial
  action initDownstream: bool = all { not(st.downInit), st' = { ...st, downInit: true, toUpReq: st.toUpReq + BUFFER_CAP, downInFlight: BUFFER_CAP } }
  action initUpstream: bool = all { not(st.upInit), st' = { ...st, upInit: true } }
  action deliverRequestToUpstream: bool = all { st.upInit, st.toUpReq > 0, not(st.upDone), not(st.upCancelled), st' = { ...st, upDemand: st.upDemand + st.toUpReq, toUpReq: 0 } }
  action upstreamPushElement: bool = all { st.upInit, st.upDemand > 0, st.upSent < MAX_ELEMS, not(st.upDone), not(st.upCancelled), st' = { ...st, upDemand: st.upDemand - 1, upSent: st.upSent + 1, toDownQueue: st.toDownQueue + 1 } }
  action upstreamComplete: bool = all { st.upInit, not(st.upDone), not(st.upCancelled), st' = { ...st, upDone: true, pendingComplete: true } }
  action upstreamFail: bool = all { st.upInit, not(st.upDone), not(st.upCancelled), st' = { ...st, upDone: true, upFailed: true, pendingError: true } }
  action downstreamReceiveElement: bool = all {
    st.downInit, st.toDownQueue > 0, not(st.downCancelled), not(st.downCompleted), not(st.downFailed),
    st.downBuffered < BUFFER_CAP, st.downInFlight > 0,
    st' = {
      ...st, toDownQueue: st.toDownQueue - 1, downInFlight: st.downInFlight - 1,
      downBuffered: st.downBuffered + 1,
    },
  }
  action downstreamConsumeElement: bool = all {
    st.downInit, st.downBuffered > 0, not(st.downCancelled), not(st.downCompleted), not(st.downFailed),
    val canRep = not(st.pendingComplete) and not(st.pendingError)
    st' = {
      ...st, downBuffered: st.downBuffered - 1, downDelivered: st.downDelivered + 1,
      toUpReq: if (canRep) st.toUpReq + BATCH_SIZE else st.toUpReq,
      downInFlight: if (canRep) st.downInFlight + BATCH_SIZE else st.downInFlight,
    },
  }
  action downstreamReceiveComplete: bool = all { st.downInit, st.pendingComplete, st.toDownQueue == 0, st.downBuffered == 0, not(st.downCancelled), not(st.downCompleted), not(st.downFailed), st' = { ...st, pendingComplete: false, downCompleted: true } }
  action downstreamReceiveError: bool = all { st.downInit, st.pendingError, not(st.downCancelled), not(st.downCompleted), not(st.downFailed), st' = { ...st, pendingError: false, toDownQueue: 0, downBuffered: 0, downFailed: true, downFailedByUpstream: true } }
  action downstreamCancelNormal: bool = all { st.downInit, not(st.downCancelled), not(st.downCompleted), not(st.downFailed), st' = { ...st, downCancelled: true, downBuffered: 0, toDownQueue: 0, pendingCancel: true, pendingCancelCause: false } }
  action downstreamFailEarly: bool = all { st.downInit, not(st.downCancelled), not(st.downCompleted), not(st.downFailed), st' = { ...st, downCancelled: true, downFailed: true, downBuffered: 0, toDownQueue: 0, pendingCancel: true, pendingCancelCause: true } }
  action deliverCancelToUpstream: bool = all {
    st.upInit, st.pendingCancel, not(st.upCancelled),
    st' = {
      ...st, upCancelled: true, pendingCancel: false, toUpReq: 0,
      upCancelHasCause: st.pendingCancelCause,
    },
  }
  action finished: bool = all {
    st.upInit, st.downInit, (st.downCompleted or st.downFailed or st.downCancelled),
    (st.upDone or st.upCancelled), not(st.pendingCancel), st' = st,
  }
  action step: bool = any {
    initDownstream, initUpstream, deliverRequestToUpstream, upstreamPushElement, upstreamComplete,
    upstreamFail, downstreamReceiveElement, downstreamConsumeElement, downstreamReceiveComplete,
    downstreamReceiveError, downstreamCancelNormal, downstreamFailEarly, deliverCancelToUpstream, finished,
  }

  val bufferWithinCapacity = st.downBuffered >= 0 and st.downBuffered <= BUFFER_CAP
  val deliveredBoundedBySent = st.downDelivered >= 0 and st.downDelivered <= st.upSent
  val completeOnlyAfterDrain = st.downCompleted implies (st.downBuffered == 0 and st.downDelivered == st.upSent)
  val errorClearsBuffer = st.downFailedByUpstream implies (st.downBuffered == 0 and st.downDelivered <= st.upSent)
  val cancelCausePropagated = (st.upCancelled and st.downFailed and not(st.downFailedByUpstream)) implies st.upCancelHasCause
  val invariant = and {
    bufferWithinCapacity, deliveredBoundedBySent, completeOnlyAfterDrain, errorClearsBuffer, cancelCausePropagated,
  }

  run normalDrainAndCompleteTest = init.then(initDownstream).then(initUpstream).then(deliverRequestToUpstream)
    .then(upstreamPushElement).then(upstreamPushElement)
    .then(downstreamReceiveElement).then(downstreamReceiveElement).then(downstreamConsumeElement)
    .then(deliverRequestToUpstream).then(upstreamPushElement)
    .then(downstreamConsumeElement).then(downstreamReceiveElement).then(downstreamConsumeElement)
    .then(upstreamComplete).then(downstreamReceiveComplete).expect(st.downCompleted and st.downDelivered == 3)

  run upstreamErrorDiscardsBufferTest = init.then(initDownstream).then(initUpstream).then(deliverRequestToUpstream)
    .then(upstreamPushElement).then(upstreamPushElement)
    .then(downstreamReceiveElement).then(downstreamReceiveElement).then(downstreamConsumeElement)
    .then(upstreamFail).then(downstreamReceiveError)
    .expect(st.downFailed and st.downBuffered == 0 and st.downDelivered == 1)

  run downstreamErrorBeforeUpstreamInitTest = init.then(initDownstream).then(downstreamFailEarly)
    .then(initUpstream).then(deliverCancelToUpstream).expect(st.upCancelled and st.upCancelHasCause)

  run cancelWithInFlightElementsTest = init.then(initDownstream).then(initUpstream).then(deliverRequestToUpstream)
    .then(upstreamPushElement).then(upstreamPushElement)
    .then(downstreamReceiveElement).then(downstreamReceiveElement)
    .then(downstreamConsumeElement).then(downstreamCancelNormal).then(deliverCancelToUpstream)
    .expect(st.upCancelled and not(st.upCancelHasCause) and st.downDelivered == 1)
}
