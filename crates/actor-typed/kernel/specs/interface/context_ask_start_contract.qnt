// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// How `ActorContext.ask` starts, and where its request and its outcome go.
//
// Apache Pekko v2.0.0, `actor-typed/src/main/scala/org/apache/pekko/actor/typed`:
// - `scaladsl/AskPattern.scala:144-168`: an ended recipient fails the ask before
//   a timeout that is not positive does, and both take dead letters as the
//   reference that a reply goes to. Any other ask has its reply address, and
//   the timeout runs, before it has its request.
// - `scaladsl/AskPattern.scala:140-158`: an ended recipient and an ask that
//   expires fail with a `TimeoutException`, a timeout that is not positive with
//   an `IllegalArgumentException`.
// - `scaladsl/AskPattern.scala:171-183`: the request is built and sent in every
//   case, also when the ask has already failed. A request function that throws
//   ends the call there.
// - `internal/ActorContextImpl.scala:230-234`: an ask is piped to the asker after
//   its request was sent.
// - `internal/ActorContextImpl.scala:281-283`: whatever ends the ask sends the
//   outcome to the asker, on the same thread, with whatever failed the ask as
//   the `Failure` of its `Try`.
// `actor/src/main/scala/org/apache/pekko/pattern/AskSupport.scala:615-630,
// 725-745`: the first reply or the timeout ends the ask and its reply address.
//
// Its tests, `actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed`:
// - `scaladsl/ActorContextAskSpec.scala:54-85`: a reply is the outcome.
// - `scaladsl/ActorContextAskSpec.scala:148-170`, `AskSpec.scala:109-120`: the
//   timeout is the outcome when nobody replies.
// - `scaladsl/ActorContextAskSpec.scala:128-146`, `AskSpec.scala:74-95, 122-143`:
//   an ask to an ended recipient fails, and its request is a dead letter.
// Neither spec has a timeout of zero, a request function that fails, or an ask
// that ends before its request is sent. Those steps follow the lines above.
// Late replies (`AskSpec.scala:145-202`) are in `typed_ask_pattern.qnt`.
//
// Deliberate differences: none.
//
// One asker and one recipient, with at most one ask under way. The asker
// resumes when its request function fails. A second ask while one waits, message
// adapters, and a recipient in another system are in
// `actor_context_adapter_real_system.qnt`.
//
// `rule` is "pekko" for the model. The other values break it; the runs that
// start with their `init*` action show that `invariant` rejects them.
module context_ask_start {
  // `kind` is the type of what the asker got, `reason` why it got it.
  type Outcome = { kind: str, reason: str }

  var rule: str
  var alive: bool
  // The last ask is "making" while its request function runs, "waiting" while
  // the asker waits for the outcome, and otherwise "over".
  var stage: str
  // What ended the last ask, or "none".
  var cause: str
  // Whether the reply address of the last ask takes a reply.
  var open: bool
  // Whether the recipient ended while a request was made.
  var overtook: bool
  var asks: int
  // The asks whose request function failed.
  var failed: int
  // The outcomes that the asker got.
  var outcomes: List[Outcome]
  // Where a reply to each request goes, "asker" or "nobody": for the requests
  // that the recipient got, and for those that became dead letters.
  var received: List[str]
  var dead: List[str]

  pure def outcomeOf(reason: str): Outcome = {
    reason: reason,
    kind:
      if (reason == "reply") "reply"
      else if (reason == "statusFailure") "statusFailure"
      else if (reason == "noTimeout") "illegalArgument"
      else "timeoutException",
  }

  action initWith(broken: str): bool = all {
    rule' = broken,
    alive' = true,
    stage' = "over",
    cause' = "none",
    open' = false,
    overtook' = false,
    asks' = 0,
    failed' = 0,
    outcomes' = [],
    received' = [],
    dead' = [],
  }

  action init = initWith("pekko")
  // Before the fix of #2463: an ask to an ended recipient sent nothing.
  action initKeepsTheRequest = initWith("keepsTheRequest")
  // An ask without a timeout sends nothing.
  action initKeepsTheUntimedRequest = initWith("keepsTheUntimedRequest")
  // Before the fix of #2521: an ask without a timeout fails as one that expired.
  action initTimeoutForBoth = initWith("timeoutForBoth")
  // The timeout is looked at before the recipient.
  action initTimeoutFirst = initWith("timeoutFirst")
  // Before the fix of #2489: the ask was piped before its request was made.
  action initPipesFirst = initWith("pipesFirst")
  // A request function that fails closes the reply address.
  action initClosesTheAddress = initWith("closesTheAddress")
  // Before the fix of #2682: the outcome waited for a tick of the scheduler.
  action initWaitsForATick = initWith("waitsForATick")
  // Before the fix of #2646: without `blocking-api`, `Status::failure` was ignored.
  action initIgnoresStatusFailure = initWith("ignoresStatusFailure")

  // An ask begins, and its request function runs. `failure` is "none" or the
  // reason why the ask has failed already.
  action begins(failure: str): bool = all {
    stage == "over",
    stage' = "making",
    cause' = failure,
    open' = (failure == "none"),
    asks' = asks + 1,
    rule' = rule, alive' = alive, overtook' = overtook, failed' = failed,
    outcomes' = outcomes, received' = received, dead' = dead,
  }

  // Asks with a positive timeout.
  action ask = begins(if (alive) "none" else "recipientEnded")

  // Asks with a timeout of zero.
  action askWithoutTimeout =
    begins(if (alive or rule == "timeoutFirst") "noTimeout" else "recipientEnded")

  // The request function returns: the request goes out, and then the asker
  // waits, or has the outcome of an ask that has ended.
  action sendRequest = {
    val sends = not(or {
      rule == "keepsTheRequest" and cause == "recipientEnded",
      rule == "keepsTheUntimedRequest" and cause == "noTimeout",
    })
    val outcome =
      if (rule == "timeoutForBoth" and cause == "noTimeout") { kind: "timeoutException", reason: cause }
      else outcomeOf(cause)
    val replyTo = if (cause == "recipientEnded" or cause == "noTimeout") "nobody" else "asker"
    all {
      stage == "making",
      stage' = if (cause == "none") "waiting" else "over",
      outcomes' = if (cause == "none") outcomes else outcomes.append(outcome),
      received' = if (sends and alive) received.append(replyTo) else received,
      dead' = if (sends and not(alive)) dead.append(replyTo) else dead,
      rule' = rule, alive' = alive, cause' = cause, open' = open, overtook' = overtook, asks' = asks, failed' = failed,
    }
  }

  // The request function fails: nothing goes out, and nobody waits for the
  // outcome. The reply address stays.
  action failRequest = {
    val piped = rule == "pipesFirst"
    all {
      stage == "making",
      stage' = if (piped and cause == "none") "waiting" else "over",
      outcomes' = if (piped and cause != "none") outcomes.append(outcomeOf(cause)) else outcomes,
      open' = (open and rule != "closesTheAddress"),
      failed' = failed + 1,
      rule' = rule, alive' = alive, cause' = cause, overtook' = overtook, asks' = asks,
      received' = received, dead' = dead,
    }
  }

  // A reply, a `Status::failure`, or the timeout ends the last ask, and an
  // asker that waits has the outcome.
  action ends(during: str, reason: str): bool = {
    val ignored = rule == "ignoresStatusFailure" and reason == "statusFailure"
    val told = during == "waiting" and rule != "waitsForATick" and not(ignored)
    all {
      stage == during,
      open,
      open' = if (ignored) open else false,
      cause' = reason,
      stage' = if (during == "waiting" and not(ignored)) "over" else stage,
      outcomes' = if (told) outcomes.append(outcomeOf(reason)) else outcomes,
      rule' = rule, alive' = alive, overtook' = overtook, asks' = asks, failed' = failed,
      received' = received, dead' = dead,
    }
  }

  action reply = ends("waiting", "reply")
  action failReply = ends("waiting", "statusFailure")
  action timePasses = ends("waiting", "timeout")
  // The request function gave its reply address away, or takes too long.
  action replyWhileMaking = ends("making", "reply")
  action failReplyWhileMaking = ends("making", "statusFailure")
  action timePassesWhileMaking = ends("making", "timeout")
  // The request function failed, and its reply address is still there.
  action replyAfterFailure = ends("over", "reply")
  action failReplyAfterFailure = ends("over", "statusFailure")
  action timePassesAfterFailure = ends("over", "timeout")

  // The recipient ends. An ask that has begun is not told.
  action stopRecipient = all {
    alive,
    alive' = false,
    overtook' = (stage == "making"),
    rule' = rule, stage' = stage, cause' = cause, open' = open, asks' = asks, failed' = failed,
    outcomes' = outcomes, received' = received, dead' = dead,
  }

  action step = any {
    ask, askWithoutTimeout, sendRequest, failRequest, reply, failReply, timePasses, replyWhileMaking,
    failReplyWhileMaking, timePassesWhileMaking, replyAfterFailure, failReplyAfterFailure, timePassesAfterFailure,
    stopRecipient,
  }

  // Every request that was made went out once.
  val everyRequestIsSent =
    received.length() + dead.length() + failed + (if (stage == "making") 1 else 0) == asks
  // Every ask has had one outcome, except one that is under way and those whose
  // request function failed.
  val everyAskEndsOnce = outcomes.length() + failed + (if (stage == "over") 0 else 1) == asks
  // An asker does not wait for an ask that has ended.
  val outcomesAreNotLate = stage == "waiting" implies cause == "none"
  // Only the end of an ask closes its reply address.
  val addressStaysUntilTheEnd = open iff (asks > 0 and cause == "none")
  // A request is a dead letter because the recipient had ended before the ask,
  // which is then the outcome and names no asker, or because it ended while the
  // request was made.
  val endedRecipientIsTheReason = {
    val overtaken = dead.length() - outcomes.select(o => o.reason == "recipientEnded").length()
    all {
      overtaken == 0 or (overtook and overtaken == 1),
      dead.select(name => name == "asker").length() <= overtaken,
    }
  }
  // The asker can tell an ask that can never succeed from one that expired.
  val theKindNamesTheReason = outcomes.select(o => o != outcomeOf(o.reason)).length() == 0
  val invariant = all {
    everyRequestIsSent, everyAskEndsOnce, outcomesAreNotLate, addressStaysUntilTheEnd, endedRecipientIsTheReason,
    theKindNamesTheReason,
  }

  run anEndedRecipientStillGetsTheRequestTest =
    init.then(stopRecipient).then(ask).then(sendRequest).expect(all {
      outcomes == [outcomeOf("recipientEnded")], dead == ["nobody"], invariant,
    })

  run theEndedRecipientComesBeforeTheTimeoutTest =
    init.then(stopRecipient).then(askWithoutTimeout).then(sendRequest).expect(all {
      outcomes == [outcomeOf("recipientEnded")], dead == ["nobody"], invariant,
    })

  run anAskWithoutTimeoutIsSentTest =
    init.then(askWithoutTimeout).then(sendRequest).expect(all {
      outcomes == [outcomeOf("noTimeout")], received == ["nobody"], invariant,
    })

  run aWaitingAskOutlivesItsRecipientTest =
    init.then(ask).then(sendRequest).then(stopRecipient).then(timePasses).expect(all {
      outcomes == [outcomeOf("timeout")], received == ["asker"], invariant,
    })

  run aRequestCanMissItsRecipientTest =
    init.then(ask).then(stopRecipient).then(sendRequest).expect(all {
      outcomes == [], dead == ["asker"], open, invariant,
    }).then(timePasses).expect(all { outcomes == [outcomeOf("timeout")], invariant })

  run aReplyIsTheOutcomeAtOnceTest =
    init.then(ask).then(sendRequest).then(reply).expect(all { outcomes == [outcomeOf("reply")], not(open), invariant })

  run anAskCanEndBeforeItsRequestIsSentTest =
    init.then(ask).then(timePassesWhileMaking).expect(all { outcomes == [], not(open), invariant })
      .then(sendRequest).expect(all { outcomes == [outcomeOf("timeout")], received == ["asker"], invariant })
      .then(ask).then(replyWhileMaking).then(sendRequest).expect(all {
        outcomes == [outcomeOf("timeout"), outcomeOf("reply")], received == ["asker", "asker"], invariant,
      })

  run aFailedRequestHasNoOutcomeTest =
    init.then(ask).then(failRequest).expect(all { open, invariant })
      .then(timePassesAfterFailure).expect(all { not(open), invariant })
      .then(askWithoutTimeout).then(failRequest).then(ask).then(failRequest).then(replyAfterFailure).expect(all {
        outcomes == [], received == [], dead == [], not(open), invariant,
      })

  // Negative controls: `invariant` rejects each broken rule.
  run brokenKeepsTheRequestTest =
    initKeepsTheRequest.then(stopRecipient).then(ask).then(sendRequest).expect(all { dead == [], not(invariant) })

  run brokenKeepsTheUntimedRequestTest =
    initKeepsTheUntimedRequest.then(askWithoutTimeout).then(sendRequest).expect(all {
      received == [], not(invariant),
    })

  run brokenTimeoutFirstTest =
    initTimeoutFirst.then(stopRecipient).then(askWithoutTimeout).then(sendRequest).expect(all {
      outcomes == [outcomeOf("noTimeout")], not(invariant),
    })

  run brokenTimeoutForBothTest =
    initTimeoutForBoth.then(askWithoutTimeout).then(sendRequest).expect(all {
      received == ["nobody"], not(invariant),
    })

  run brokenPipesFirstTest =
    initPipesFirst.then(ask).then(failRequest).then(timePasses).expect(all {
      outcomes == [outcomeOf("timeout")], not(invariant),
    })

  run brokenPipesFirstTellsAnEarlyEndTest =
    initPipesFirst.then(stopRecipient).then(ask).then(failRequest).expect(all {
      outcomes == [outcomeOf("recipientEnded")], not(invariant),
    })

  run brokenClosesTheAddressTest =
    initClosesTheAddress.then(ask).then(failRequest).expect(all { not(open), not(invariant) })

  run aStatusFailureIsTheOutcomeAtOnceTest =
    init.then(ask).then(sendRequest).then(failReply).expect(all {
      outcomes == [outcomeOf("statusFailure")], not(open), invariant,
    })

  run brokenWaitsForATickTest =
    initWaitsForATick.then(ask).then(sendRequest).then(reply).expect(all { outcomes == [], not(invariant) })

  run brokenIgnoresStatusFailureTest =
    initIgnoresStatusFailure.then(ask).then(sendRequest).then(failReply).expect(all {
      outcomes == [], open, not(invariant),
    })
}
