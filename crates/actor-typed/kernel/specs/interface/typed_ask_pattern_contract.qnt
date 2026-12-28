// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Pekko v2.0.0: AskPattern.scala:118-183, AskSpec.scala:73-303.
module typed_ask_pattern {
  var targetAlive: bool
  var askState: str
  var tempAlive: bool
  var deadLetters: int
  var sentRequests: int
  var lateReplies: int

  action init = all {
    targetAlive' = true, askState' = "Idle", tempAlive' = false, deadLetters' = 0, sentRequests' = 0, lateReplies' = 0,
  }

  action askAlive = all {
    targetAlive, askState == "Idle",
    targetAlive' = targetAlive, askState' = "Pending", tempAlive' = true,
    deadLetters' = deadLetters, sentRequests' = sentRequests + 1, lateReplies' = lateReplies,
  }

  action replyOk = all {
    askState == "Pending", tempAlive,
    targetAlive' = targetAlive, askState' = "Replied", tempAlive' = false,
    deadLetters' = deadLetters, sentRequests' = sentRequests, lateReplies' = lateReplies,
  }

  action replyStatusError = all {
    askState == "Pending", tempAlive,
    targetAlive' = targetAlive, askState' = "StatusError", tempAlive' = false,
    deadLetters' = deadLetters, sentRequests' = sentRequests, lateReplies' = lateReplies,
  }

  action dropFuture = all {
    askState == "Pending", tempAlive,
    targetAlive' = targetAlive, askState' = "FutureDropped", tempAlive' = true,
    deadLetters' = deadLetters, sentRequests' = sentRequests, lateReplies' = lateReplies,
  }

  action timeoutAsk = all {
    askState == "Pending" or askState == "FutureDropped", tempAlive,
    targetAlive' = targetAlive, askState' = "TimedOut", tempAlive' = false,
    deadLetters' = deadLetters, sentRequests' = sentRequests, lateReplies' = lateReplies,
  }

  action lateReplyAs(toDeadLetters: bool): bool = all {
    not(tempAlive), askState == "TimedOut" or askState == "Replied",
    targetAlive' = targetAlive, askState' = askState, tempAlive' = tempAlive,
    deadLetters' = if (toDeadLetters) deadLetters + 1 else deadLetters, sentRequests' = sentRequests, lateReplies' = lateReplies + 1,
  }

  action lateReply = lateReplyAs(true)

  action stopTarget = all {
    targetAlive, askState == "Idle",
    targetAlive' = false, askState' = askState, tempAlive' = tempAlive,
    deadLetters' = deadLetters, sentRequests' = sentRequests, lateReplies' = lateReplies,
  }

  action askTerminated = all {
    not(targetAlive), askState == "Idle",
    targetAlive' = targetAlive, askState' = "TerminatedErr", tempAlive' = false,
    deadLetters' = deadLetters + 1, sentRequests' = sentRequests, lateReplies' = lateReplies,
  }

  action askZeroTimeoutAs(sendQuestion: bool): bool = all {
    targetAlive, askState == "Idle",
    targetAlive' = targetAlive, askState' = "ZeroTimeoutErr", tempAlive' = false,
    deadLetters' = deadLetters, sentRequests' = if (sendQuestion) sentRequests + 1 else sentRequests, lateReplies' = lateReplies,
  }

  action askZeroTimeout = askZeroTimeoutAs(true)

  action step = any {
    askAlive, replyOk, replyStatusError, dropFuture, timeoutAsk, lateReply, stopTarget, askTerminated, askZeroTimeout,
  }

  // A reply after completion or timeout, and an ask of a terminated target, each
  // publish exactly one dead letter (AskSpec.scala:74-95, 177-202;
  // AskPattern.scala:148-152, 161).
  val deadLettersMatchUndeliverable: bool =
    deadLetters == lateReplies + (if (askState == "TerminatedErr") 1 else 0)

  // A non-positive timeout fails the ask at once, yet the request still goes to
  // the target with the dead-letters reply-to (AskPattern.scala:152-158, 170-183).
  val zeroTimeoutStillSends: bool =
    askState == "ZeroTimeoutErr" implies sentRequests == 1

  val invariant = all {
    (askState == "Pending" or askState == "FutureDropped") implies tempAlive,
    (askState == "Replied" or askState == "TimedOut" or askState == "StatusError") implies not(tempAlive),
    (askState == "TerminatedErr" or askState == "ZeroTimeoutErr") implies not(tempAlive),
    deadLetters >= 0,
    sentRequests >= 0,
    deadLettersMatchUndeliverable,
    zeroTimeoutStillSends,
  }

  run happyReplyTest = init.then(askAlive).then(replyOk).then(lateReply).expect(askState == "Replied" and not(tempAlive) and sentRequests == 1 and deadLetters == 1)
  run timeoutAndLateReplyTest = init.then(askAlive).then(timeoutAsk).then(lateReply).expect(askState == "TimedOut" and not(tempAlive) and sentRequests == 1 and deadLetters == 1)
  run statusErrorReplyTest = init.then(askAlive).then(replyStatusError).expect(askState == "StatusError" and not(tempAlive) and sentRequests == 1 and deadLetters == 0)
  run terminatedTargetTest = init.then(stopTarget).then(askTerminated).expect(askState == "TerminatedErr" and not(targetAlive) and deadLetters == 1 and sentRequests == 0)
  run zeroTimeoutTest = init.then(askZeroTimeout).expect(askState == "ZeroTimeoutErr" and not(tempAlive) and sentRequests == 1 and deadLetters == 0)
  run dropFutureDoesNotCancelTest = init.then(askAlive).then(dropFuture).then(timeoutAsk).then(lateReply).expect(askState == "TimedOut" and not(tempAlive) and sentRequests == 1 and deadLetters == 1)
}
