// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
module remote_control_junction {
  // Pekko v2.0.0 Control.scala:86-258 and ArteryTransport.scala:1039-1118.
  var inObservers: int
  var inDemand: int
  var inTotalRequested: int
  var inForwarded: int
  var inNotified: int
  var inStopped: bool
  var maxControlBuf: int
  var outBufLen: int
  var outDemand: int
  var outTotalRequested: int
  var outEmitted: int
  var outDroppedControl: int
  var outStopped: bool
  var lastControlBuffered: bool
  var outLanes: int
  var inLanes: int
  var lastOutboundIdx: int
  var lastInboundLane: int

  pure def pathOutHash(pathId: int): int = if (pathId == 0) 601694470 else if (pathId == 1) 601694501 else 601694532
  pure def pathInHash(pathId: int): int = if (pathId == 0) 954071468 else if (pathId == 1) 954072181 else 954072894
  pure def computeOutboundIdx(pathId: int, lanes: int): int = if (lanes <= 1) 2 else 2 + (pathOutHash(pathId) % lanes)
  pure def computeInboundLane(pathId: int, lanes: int): int = if (lanes <= 1) 0 else (pathInHash(pathId) % lanes)

  action keepIn: bool = all {
    inObservers' = inObservers, inDemand' = inDemand, inTotalRequested' = inTotalRequested,
    inForwarded' = inForwarded, inNotified' = inNotified, inStopped' = inStopped,
  }
  action keepOut: bool = all {
    maxControlBuf' = maxControlBuf, outBufLen' = outBufLen, outDemand' = outDemand,
    outTotalRequested' = outTotalRequested, outEmitted' = outEmitted,
    outDroppedControl' = outDroppedControl, outStopped' = outStopped, lastControlBuffered' = false,
  }
  action keepLanes: bool = all {
    outLanes' = outLanes, inLanes' = inLanes, lastOutboundIdx' = lastOutboundIdx, lastInboundLane' = lastInboundLane,
  }

  action initWith(cap: int, oLanes: int, iLanes: int): bool = all {
    inObservers' = 0, inDemand' = 0, inTotalRequested' = 0, inForwarded' = 0, inNotified' = 0, inStopped' = false,
    maxControlBuf' = cap, outBufLen' = 0, outDemand' = 0, outTotalRequested' = 0, outEmitted' = 0,
    outDroppedControl' = 0, outStopped' = false, lastControlBuffered' = false,
    outLanes' = oLanes, inLanes' = iLanes, lastOutboundIdx' = 2, lastInboundLane' = 0,
  }
  action init: bool = {
    nondet cap = Set(1, 2).oneOf()
    nondet ol = Set(1, 3).oneOf()
    nondet il = Set(1, 3).oneOf()
    initWith(cap, ol, il)
  }

  action attachObserver: bool = all {
    not(inStopped), inObservers < 3, inObservers' = inObservers + 1,
    inDemand' = inDemand, inTotalRequested' = inTotalRequested,
    inForwarded' = inForwarded, inNotified' = inNotified, inStopped' = inStopped, keepOut, keepLanes,
  }
  action detachObserver: bool = all {
    inObservers > 0, inObservers' = inObservers - 1,
    inDemand' = inDemand, inTotalRequested' = inTotalRequested,
    inForwarded' = inForwarded, inNotified' = inNotified, inStopped' = inStopped, keepOut, keepLanes,
  }
  action requestInbound(n: int): bool = all {
    not(inStopped), n > 0, inDemand + n <= 12,
    inObservers' = inObservers, inDemand' = inDemand + n, inTotalRequested' = inTotalRequested + n,
    inForwarded' = inForwarded, inNotified' = inNotified, inStopped' = inStopped, keepOut, keepLanes,
  }
  action pushInboundOrdinary: bool = all {
    not(inStopped), inDemand > 0,
    inObservers' = inObservers, inDemand' = inDemand - 1, inTotalRequested' = inTotalRequested,
    inForwarded' = inForwarded + 1, inNotified' = inNotified, inStopped' = inStopped, keepOut, keepLanes,
  }
  action pushInboundControl: bool = all {
    not(inStopped),
    inObservers' = inObservers, inDemand' = inDemand, inTotalRequested' = inTotalRequested,
    inForwarded' = inForwarded, inNotified' = inNotified + inObservers, inStopped' = inStopped, keepOut, keepLanes,
  }
  action stopInbound: bool = all {
    inObservers' = 0, inDemand' = 0, inTotalRequested' = inTotalRequested,
    inForwarded' = inForwarded, inNotified' = inNotified, inStopped' = true, keepOut, keepLanes,
  }

  action sendControl: bool = all {
    not(outStopped), keepIn, keepLanes,
    maxControlBuf' = maxControlBuf, outTotalRequested' = outTotalRequested, outStopped' = outStopped,
    if (outBufLen == 0 and outDemand > 0) all {
      outBufLen' = 0, outDemand' = outDemand - 1, outEmitted' = outEmitted + 1,
      outDroppedControl' = outDroppedControl, lastControlBuffered' = false,
    } else if (outBufLen < maxControlBuf) all {
      outBufLen' = outBufLen + 1, outDemand' = outDemand, outEmitted' = outEmitted,
      outDroppedControl' = outDroppedControl, lastControlBuffered' = true,
    } else all {
      outBufLen' = outBufLen, outDemand' = outDemand, outEmitted' = outEmitted,
      outDroppedControl' = outDroppedControl + 1, lastControlBuffered' = false,
    },
  }
  action pushOutboundOrdinary: bool = all {
    not(outStopped), outBufLen < 4, keepIn, keepLanes,
    maxControlBuf' = maxControlBuf, outTotalRequested' = outTotalRequested,
    outDroppedControl' = outDroppedControl, outStopped' = outStopped, lastControlBuffered' = false,
    if (outBufLen == 0 and outDemand > 0) all {
      outBufLen' = 0, outDemand' = outDemand - 1, outEmitted' = outEmitted + 1,
    } else all {
      outBufLen' = outBufLen + 1, outDemand' = outDemand, outEmitted' = outEmitted,
    },
  }
  action requestOutbound(n: int): bool = {
    val totalDemand = outDemand + n
    val drain = if (outBufLen < totalDemand) outBufLen else totalDemand
    all {
      not(outStopped), n > 0, totalDemand <= 12, keepIn, keepLanes,
      maxControlBuf' = maxControlBuf, outBufLen' = outBufLen - drain, outDemand' = totalDemand - drain,
      outTotalRequested' = outTotalRequested + n, outEmitted' = outEmitted + drain,
      outDroppedControl' = outDroppedControl, outStopped' = outStopped, lastControlBuffered' = false,
    }
  }
  action stopOutbound: bool = all {
    keepIn, keepLanes, maxControlBuf' = maxControlBuf, outBufLen' = 0, outDemand' = 0,
    outTotalRequested' = outTotalRequested, outEmitted' = outEmitted,
    outDroppedControl' = outDroppedControl, outStopped' = true, lastControlBuffered' = false,
  }
  action routeSelection(pathId: int): bool = all {
    keepIn, keepOut, outLanes' = outLanes, inLanes' = inLanes,
    lastOutboundIdx' = computeOutboundIdx(pathId, outLanes), lastInboundLane' = computeInboundLane(pathId, inLanes),
  }

  action step: bool = {
    nondet pid = Set(0, 1, 2).oneOf()
    any {
      attachObserver, detachObserver, requestInbound(1), pushInboundOrdinary, pushInboundControl,
      stopInbound, sendControl, pushOutboundOrdinary, requestOutbound(1), stopOutbound, routeSelection(pid),
    }
  }

  val inboundDemandPreservedOnControl: bool = inStopped or (inDemand >= 0 and inDemand + inForwarded == inTotalRequested)
  val stoppedClearsObserversAndBuffer: bool =
    (inStopped implies (inObservers == 0 and inDemand == 0)) and (outStopped implies (outBufLen == 0 and outDemand == 0))
  val outboundBufferRespectsControlCap: bool = outDemand >= 0 and (lastControlBuffered implies outBufLen <= maxControlBuf)
  val outboundEmittedWithinDemand: bool = outEmitted <= outTotalRequested
  val laneBoundsHold: bool =
    lastOutboundIdx >= 2 and lastOutboundIdx < 2 + outLanes and lastInboundLane >= 0 and lastInboundLane < inLanes
  val invariant: bool = and {
    inboundDemandPreservedOnControl, stoppedClearsObserversAndBuffer,
    outboundBufferRespectsControlCap, outboundEmittedWithinDemand, laneBoundsHold,
  }

  run inboundSideChannelTest =
    initWith(2, 3, 3).then(attachObserver).then(requestInbound(10))
      .then(pushInboundOrdinary).expect(inForwarded == 1 and inDemand == 9)
      .then(pushInboundControl).expect(inNotified == 1 and inDemand == 9)
      .then(pushInboundControl).expect(inNotified == 2 and inDemand == 9)
      .then(pushInboundOrdinary).expect(inForwarded == 2 and inDemand == 8)
      .then(pushInboundControl).expect(inNotified == 3 and inDemand == 8)
      .then(stopInbound).expect(inStopped and inObservers == 0 and inDemand == 0)
  run outboundInjectionAndBackpressureTest =
    initWith(2, 3, 3).then(sendControl).expect(outBufLen == 1 and outEmitted == 0)
      .then(requestOutbound(1)).expect(outBufLen == 0 and outEmitted == 1 and outDemand == 0)
      .then(pushOutboundOrdinary).expect(outBufLen == 1).then(requestOutbound(1)).expect(outBufLen == 0 and outEmitted == 2)
      .then(sendControl).expect(outBufLen == 1).then(sendControl).expect(outBufLen == 2)
      .then(sendControl).expect(outBufLen == 2 and outDroppedControl == 1).then(pushOutboundOrdinary).expect(outBufLen == 3)
      .then(requestOutbound(10)).expect(outBufLen == 0 and outEmitted == 5 and outDemand == 7)
      .then(sendControl).expect(outBufLen == 0 and outEmitted == 6 and outDemand == 6)
      .then(stopOutbound).expect(outStopped and outBufLen == 0 and outDemand == 0)
  run selectionQueueDistributionTest =
    initWith(2, 3, 3).then(routeSelection(0)).expect(lastOutboundIdx == 3 and lastInboundLane == 2)
      .then(routeSelection(1)).expect(lastOutboundIdx == 4 and lastInboundLane == 1)
      .then(routeSelection(2)).expect(lastOutboundIdx == 2 and lastInboundLane == 0)
}
