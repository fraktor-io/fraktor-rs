// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface

// End of a WebSocket connection of `TokioEdgeHub`: what a device still gets when it sends its close
// message, above all while the gateway is held up by frames that the device has not read.
//
// This protocol is original to fraktor-rs. Apache Pekko v2.0.0 has no edge module, and its actor module
// has no WebSocket transport. The closest place, and what differs here on purpose:
//
// `actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala`
// - 125-148,326-330: a TCP peer that ends its sending side still gets the accepted writes, without a time
//   limit. The gateway does the same for TCP and TLS devices, which `edge_gateway_session_contract.qnt`
//   covers. A WebSocket device cannot end only its sending side: after its close message it need not read
//   any more frames (RFC 6455, sections 1.4 and 5.5.1). So the gateway gives its writes up at once.
// - 350-353,404-413: a connection that fails is reset, and what was still to be written is dropped. So is
//   a WebSocket connection whose close message cannot be answered within the connect timeout.
//
// The promises:
// - `theEndIsNoticedAtOnce`. The device counts as gone as soon as it has closed, read or not.
// - `theQueueIsGivenUp`. Frames that wait when the device closes are cut off. A device that is only slow
//   gets all of them.
// - `theCloseIsAnswered`. The device gets an answer to its close message, unless it holds that up for the
//   connect timeout. Only then is the connection reset.
//
// Variables:
// - `online`  -> whether `LookupDevice` finds a proxy, under `EdgeDisconnectPolicy::StopProxy`
// - `burst`   -> messages that fill the send queue: "none", "waiting" while the device has not read them,
//                then "whole", or "cut" when only the first ones have arrived
// - `ending`  -> how the connection has ended for the device: "none" so far, "answered" by a close
//                message, or "reset"
// - `heldUp`  -> whether a burst was waiting when the device closed
// - `overdue` -> whether the connect timeout has passed since then
//
// Action-to-production mapping. Each one is a step of the device or the cluster over a real connection:
// - `fill`           -> the proxy is told as many of the largest messages as the send queue holds, which
//                       is more than the socket buffers hold, and the device does not read
// - `readLate`       -> the device reads them after all, and grants the credit again
// - `close`          -> the device sends its close message
// - `readAfterClose` -> the device reads until the connection ends
// - `timePasses`     -> the connect timeout passes while the device does not read
// - `comeBack`       -> the device connects again
//
// Model bounds and exclusions:
// - One device. It comes back only after its last connection has ended.
// - The end of the hub and of the actor system, and `wss://`, are out of the model.
module edge_websocket_close {
  // Rule that this walk breaks, or "none". Only the `init` actions below choose it.
  var mutant: str
  var online: bool
  var burst: str
  var ending: str
  var heldUp: bool
  var overdue: bool

  action become(isOnline: bool, nextBurst: str, nextEnding: str, wasHeldUp: bool, isOverdue: bool): bool = all {
    mutant' = mutant,
    online' = isOnline,
    burst' = nextBurst,
    ending' = nextEnding,
    heldUp' = wasHeldUp,
    overdue' = isOverdue,
  }

  action initWith(rule: str): bool = all {
    mutant' = rule,
    online' = true,
    burst' = "none",
    ending' = "none",
    heldUp' = false,
    overdue' = false,
  }

  action init = initWith("none")
  action initDrainsAfterClose = initWith("drainsAfterClose")
  action initWaitsForever = initWith("waitsForever")
  action initClosesWithoutAnswer = initWith("closesWithoutAnswer")
  action initResetsAtOnce = initWith("resetsAtOnce")
  action initHidesTheEnd = initWith("hidesTheEnd")
  action initDropsASlowReader = initWith("dropsASlowReader")
  action initCutsALateReader = initWith("cutsALateReader")

  val isClosing = heldUp and ending == "none"

  action fill = all {
    online,
    not(heldUp),
    burst != "waiting",
    become(true, "waiting", "none", false, false),
  }

  action readLate = all {
    online,
    not(heldUp),
    burst == "waiting",
    become(true, if (mutant == "cutsALateReader") "cut" else "whole", "none", false, false),
  }

  action close = all {
    online,
    not(heldUp),
    if (burst != "waiting")
      become(false, burst, if (mutant == "closesWithoutAnswer") "reset" else "answered", false, false)
    else if (mutant == "resetsAtOnce") become(false, "cut", "reset", true, false)
    else become(mutant == "hidesTheEnd", "waiting", "none", true, false),
  }

  action readAfterClose = all {
    isClosing,
    become(false, if (mutant == "drainsAfterClose") "whole" else "cut", "answered", true, overdue),
  }

  // A device that has not closed may take its time.
  action timePasses = all {
    burst == "waiting",
    not(overdue),
    if (not(heldUp))
      if (mutant == "dropsASlowReader") become(false, "cut", "reset", false, false)
      else become(true, burst, ending, false, false)
    else if (Set("drainsAfterClose", "waitsForever").contains(mutant)) become(false, burst, ending, true, true)
    else become(false, "cut", "reset", true, true),
  }

  action comeBack = all {
    ending != "none",
    become(true, "none", "none", false, false),
  }

  action step = any {
    fill,
    readLate,
    close,
    readAfterClose,
    timePasses,
    comeBack,
  }

  pure def noticesTheEnd(isOnline: bool, anyBurst: str, anyEnding: str, wasHeldUp: bool): bool = and {
    isOnline iff (anyEnding == "none" and not(wasHeldUp)),
    not(isOnline) and anyEnding == "none" implies anyBurst == "waiting",
  }

  pure def givesTheQueueUp(anyBurst: str, anyEnding: str, wasHeldUp: bool): bool = and {
    anyBurst == "cut" iff (wasHeldUp and anyEnding != "none"),
    anyBurst == "waiting" implies anyEnding == "none",
  }

  pure def answersTheClose(anyEnding: str, wasHeldUp: bool, isOverdue: bool): bool = and {
    anyEnding == "reset" iff isOverdue,
    isOverdue implies wasHeldUp,
  }

  val theEndIsNoticedAtOnce = noticesTheEnd(online, burst, ending, heldUp)
  val theQueueIsGivenUp = givesTheQueueUp(burst, ending, heldUp)
  val theCloseIsAnswered = answersTheClose(ending, heldUp, overdue)

  val invariant = and {
    theEndIsNoticedAtOnce,
    theQueueIsGivenUp,
    theCloseIsAnswered,
  }

  run aClosedDeviceThatReadsIsAnsweredTest = init.then(fill).then(close)
    .expect(invariant and not(online) and ending == "none")
    .then(readAfterClose)
    .expect(invariant and burst == "cut" and ending == "answered")
    .then(comeBack)
    .expect(invariant and online)

  run aClosedDeviceThatDoesNotReadIsResetTest = init.then(fill).then(close).then(timePasses)
    .expect(invariant and burst == "cut" and ending == "reset")

  run aSlowDeviceGetsEverythingTest = init.then(fill).then(timePasses).then(readLate)
    .expect(invariant and online and burst == "whole")
    .then(close)
    .expect(invariant and ending == "answered" and burst == "whole")

  run drainsAfterCloseTest = initDrainsAfterClose.then(fill).then(close).then(readAfterClose)
    .expect(not(theQueueIsGivenUp))
  run waitsForeverTest = initWaitsForever.then(fill).then(close).then(timePasses)
    .expect(not(theCloseIsAnswered))
  run closesWithoutAnswerTest = initClosesWithoutAnswer.then(close).expect(not(theCloseIsAnswered))
  run resetsAtOnceTest = initResetsAtOnce.then(fill).then(close).expect(not(theCloseIsAnswered))
  run hidesTheEndTest = initHidesTheEnd.then(fill).then(close).expect(not(theEndIsNoticedAtOnce))
  run dropsASlowReaderTest = initDropsASlowReader.then(fill).then(timePasses).expect(not(theCloseIsAnswered))
  run cutsALateReaderTest = initCutsALateReader.then(fill).then(readLate).expect(not(theQueueIsGivenUp))
}

// Proof by one-step induction. It starts in the first state of the model and in every other state that
// keeps the invariant, reachable or not. So one step covers walks of any length.
module edge_websocket_close_induction {
  import edge_websocket_close as model

  action anyState = {
    nondet isOnline = Set(true, false).oneOf()
    nondet anyBurst = Set("none", "waiting", "whole", "cut").oneOf()
    nondet anyEnding = Set("none", "answered", "reset").oneOf()
    nondet wasHeldUp = Set(true, false).oneOf()
    nondet isOverdue = Set(true, false).oneOf()
    all {
      model::noticesTheEnd(isOnline, anyBurst, anyEnding, wasHeldUp),
      model::givesTheQueueUp(anyBurst, anyEnding, wasHeldUp),
      model::answersTheClose(anyEnding, wasHeldUp, isOverdue),
      model::mutant' = "none",
      model::online' = isOnline,
      model::burst' = anyBurst,
      model::ending' = anyEnding,
      model::heldUp' = wasHeldUp,
      model::overdue' = isOverdue,
    }
  }

  action init = any { model::init, anyState }
  action step = model::step

  val inductive = model::invariant
}
