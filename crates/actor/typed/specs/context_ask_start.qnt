// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// How `ActorContext.ask` starts, and where its request and its outcome go.
//
// Apache Pekko v2.0.0, `actor-typed/src/main/scala/org/apache/pekko/actor/typed`:
// - `scaladsl/AskPattern.scala:144-168`: an ended recipient fails the ask before
//   a timeout that is not positive does, and both take dead letters as the
//   reference that a reply goes to.
// - `scaladsl/AskPattern.scala:171-183`: the request is built and sent in every
//   case, also when the ask has already failed.
// - `internal/ActorContextImpl.scala:230-234`: the asker gets the outcome as a
//   message.
//
// Deliberate differences: none.
//
// One asker and one recipient, with at most one ask waiting for its outcome.
// A second ask while one waits, message adapters, and a recipient in another
// system are in `actor_context_adapter_real_system.qnt`.
//
// `rule` is "pekko" for the model. The other values break it; the runs that
// start with their `init*` action show that `invariant` rejects them.
module context_ask_start {
  var rule: str
  var alive: bool
  var waiting: bool
  var asks: int
  // The outcomes that the asker got.
  var outcomes: List[str]
  // Where a reply to each request goes, "asker" or "nobody": for the requests
  // that the recipient got, and for those that became dead letters.
  var received: List[str]
  var dead: List[str]

  action initWith(broken: str): bool = all {
    rule' = broken,
    alive' = true,
    waiting' = false,
    asks' = 0,
    outcomes' = [],
    received' = [],
    dead' = [],
  }

  action init = initWith("pekko")
  // Before the fix: an ask to an ended recipient sent nothing.
  action initKeepsTheRequest = initWith("keepsTheRequest")
  // An ask without a timeout sends nothing.
  action initKeepsTheUntimedRequest = initWith("keepsTheUntimedRequest")
  // The timeout is looked at before the recipient.
  action initTimeoutFirst = initWith("timeoutFirst")

  action asked(outcome: str, sends: bool, replyTo: str): bool = all {
    rule' = rule,
    alive' = alive,
    asks' = asks + 1,
    waiting' = outcome == "none",
    outcomes' = if (outcome == "none") outcomes else outcomes.append(outcome),
    received' = if (sends and alive) received.append(replyTo) else received,
    dead' = if (sends and not(alive)) dead.append(replyTo) else dead,
  }

  // Asks with a positive timeout.
  action ask = all {
    not(waiting),
    if (alive) asked("none", true, "asker")
    else asked("recipientEnded", rule != "keepsTheRequest", "nobody"),
  }

  // Asks with a timeout of zero.
  action askWithoutTimeout = all {
    not(waiting),
    if (alive or rule == "timeoutFirst") asked("noTimeout", rule != "keepsTheUntimedRequest", "nobody")
    else asked("recipientEnded", rule != "keepsTheRequest", "nobody"),
  }

  action completes(outcome: str): bool = all {
    waiting,
    waiting' = false,
    outcomes' = outcomes.append(outcome),
    rule' = rule, alive' = alive, asks' = asks, received' = received, dead' = dead,
  }

  action reply = completes("reply")
  action timePasses = completes("timeout")

  // The recipient ends. An ask that waits is not told.
  action stopRecipient = all {
    alive,
    alive' = false,
    rule' = rule, waiting' = waiting, asks' = asks, outcomes' = outcomes, received' = received, dead' = dead,
  }

  action step = any { ask, askWithoutTimeout, reply, timePasses, stopRecipient }

  // Every ask sends its request once.
  val everyRequestIsSent = received.length() + dead.length() == asks
  // Every ask but the waiting one has had one outcome.
  val everyAskEndsOnce = outcomes.length() + (if (waiting) 1 else 0) == asks
  // An ask that failed at once names no asker, and the recipient's end is the
  // reason exactly for the requests that became dead letters.
  val deadLettersNameNobody = dead.select(name => name == "asker").length() == 0
  val endedRecipientIsTheReason = outcomes.select(o => o == "recipientEnded").length() == dead.length()
  val invariant = all { everyRequestIsSent, everyAskEndsOnce, deadLettersNameNobody, endedRecipientIsTheReason }

  run anEndedRecipientStillGetsTheRequestTest =
    init.then(stopRecipient).then(ask).expect(all {
      outcomes == ["recipientEnded"], dead == ["nobody"], invariant,
    })

  run theEndedRecipientComesBeforeTheTimeoutTest =
    init.then(stopRecipient).then(askWithoutTimeout).expect(all {
      outcomes == ["recipientEnded"], dead == ["nobody"], invariant,
    })

  run anAskWithoutTimeoutIsSentTest =
    init.then(askWithoutTimeout).expect(all { outcomes == ["noTimeout"], received == ["nobody"], invariant })

  run aWaitingAskOutlivesItsRecipientTest =
    init.then(ask).then(stopRecipient).then(timePasses).expect(all {
      outcomes == ["timeout"], received == ["asker"], invariant,
    })

  // Negative controls: `invariant` rejects each broken rule.
  run brokenKeepsTheRequestTest =
    initKeepsTheRequest.then(stopRecipient).then(ask).expect(all { dead == [], not(invariant) })

  run brokenKeepsTheUntimedRequestTest =
    initKeepsTheUntimedRequest.then(askWithoutTimeout).expect(all { received == [], not(invariant) })

  run brokenTimeoutFirstTest =
    initTimeoutFirst.then(stopRecipient).then(askWithoutTimeout).expect(all {
      outcomes == ["noTimeout"], not(invariant),
    })
}
