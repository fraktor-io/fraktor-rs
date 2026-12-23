// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// What a reference that names no actor does with one message: it answers an `Identify`, publishes
// the message as a dead letter, or does nothing.
//
// Pekko v2.0.0 sources (actor/src/main/scala/org/apache/pekko/actor):
// - ActorRef.scala:656-663   -> `EmptyLocalActorRef.!`: a `DeadLetter` is opened and never published again
// - ActorRef.scala:665-692   -> `specialHandle`: `Identify`, a selection, a suppressed message
// - ActorRef.scala:582-583   -> `SuppressedDeadLetter` is no `DeadLetterSuppression`
// - ActorSelection.scala:225-254 -> a selection that matches nobody is told to an empty reference
//
// Differences from Pekko:
// - System messages are out of scope (#2572).
// - `mutant`, `sent` and `lastAction` exist only to observe the walk.
//
// Actions and the production code they replay on:
// - `tell`   -> `ActorRef::send_message` of the reference that `resolve_actor_ref` returns for a
//   path without an actor (`DeadLettersShared::route_at_empty`)
// - `selectNobody` -> `ActorSelection::tell` of a path without an actor
//   (`DeadLettersShared::route_unresolved`)
module empty_ref_routing {
  // The innermost message.
  pure val PAYLOADS = Set("plain", "suppressed", "suppressedDeadLetter", "deadLetter", "identify")
  // Whether a selection carries it, and whether that selection spread over several actors.
  pure val CARRIAGES = Set("direct", "selected", "fannedOut")

  type Sent = { inDeadLetter: bool, carriage: str, payload: str }
  // How often the last message was answered and published.
  type Outcome = { answers: int, dead: int, suppressed: int }

  pure val Nothing: Outcome = { answers: 0, dead: 0, suppressed: 0 }
  pure val Answer: Outcome = { answers: 1, dead: 0, suppressed: 0 }
  pure val Dead: Outcome = { answers: 0, dead: 1, suppressed: 0 }
  pure val Suppressed: Outcome = { answers: 0, dead: 0, suppressed: 1 }

  // The rule that this walk breaks, or "none". Only the `init` actions choose it.
  var mutant: str
  var sent: Sent
  var outcome: Outcome
  var lastAction: str

  action initWith(broken: str): bool = all {
    mutant' = broken,
    sent' = { inDeadLetter: false, carriage: "direct", payload: "none" },
    outcome' = Nothing,
    lastAction' = "init",
  }

  action init = initWith("none")

  pure def route(m: Sent, broken: str): Outcome =
    if (m.payload == "identify")
      if (m.carriage == "fannedOut" and broken != "answerFanOut") Nothing
      else if (broken == "publishIdentify") Dead
      else Answer
    else if (m.payload == "suppressed")
      if (broken == "suppressedAsDead") Dead
      else if (broken == "dropSuppressedInDeadLetter" and m.inDeadLetter) Nothing
      else Suppressed
    else if (m.payload == "suppressedDeadLetter" and broken == "suppressSuppressedDeadLetter") Suppressed
    else if (m.inDeadLetter and m.carriage == "direct" and broken != "publishDeadLetterAgain") Nothing
    else if (broken == "dropSelected" and m.carriage != "direct") Nothing
    else Dead

  action receive(m: Sent, name: str): bool = all {
    mutant' = mutant,
    sent' = m,
    outcome' = route(m, mutant),
    lastAction' = name,
  }

  action tell = {
    nondet inDeadLetter = Set(true, false).oneOf()
    nondet carriage = CARRIAGES.oneOf()
    nondet payload = PAYLOADS.oneOf()
    all {
      // A `DeadLetter` told by itself is `inDeadLetter` with what it carries.
      payload != "deadLetter" or inDeadLetter or carriage != "direct",
      receive({ inDeadLetter: inDeadLetter, carriage: carriage, payload: payload }, "tell"),
    }
  }

  action selectNobody = {
    nondet payload = PAYLOADS.oneOf()
    receive({ inDeadLetter: false, carriage: "selected", payload: payload }, "selectNobody")
  }

  action step = any { tell, selectNobody }

  // An `Identify` is answered and never published, and a selection that spread over several actors
  // leaves it without an answer.
  val identifyAnswered = sent.payload == "identify" implies
    outcome == (if (sent.carriage == "fannedOut") Nothing else Answer)

  // A `DeadLetter` whose own message is neither suppressed nor an `Identify` leads to nothing, so
  // dead letters do not circulate.
  val deadLetterNotPublishedAgain =
    (sent.inDeadLetter and sent.carriage == "direct" and not(sent.payload.in(Set("suppressed", "identify"))))
      implies outcome == Nothing

  // A suppressed message is published as such wherever it comes from.
  val suppressedPublished = sent.payload == "suppressed" implies outcome == Suppressed

  // Every other message is published as a plain dead letter.
  val othersPublished =
    (sent.payload.in(Set("plain", "deadLetter", "suppressedDeadLetter")) and
      not(sent.inDeadLetter and sent.carriage == "direct"))
      implies outcome == Dead

  val atMostOne = outcome.answers + outcome.dead + outcome.suppressed <= 1

  val invariant = and {
    identifyAnswered,
    deadLetterNotPublishedAgain,
    suppressedPublished,
    othersPublished,
    atMostOne,
  }

  action told(inDeadLetter: bool, carriage: str, payload: str): bool =
    receive({ inDeadLetter: inDeadLetter, carriage: carriage, payload: payload }, "tell")

  run identifyTest =
    init.then(told(false, "direct", "identify")).expect(outcome == Answer)
      .then(told(true, "direct", "identify")).expect(outcome == Answer)
      .then(told(false, "selected", "identify")).expect(outcome == Answer)
      .then(told(true, "fannedOut", "identify")).expect(outcome == Nothing)

  run deadLetterTest =
    init.then(told(false, "direct", "plain")).expect(outcome == Dead)
      .then(told(true, "direct", "plain")).expect(outcome == Nothing)
      .then(told(true, "direct", "suppressed")).expect(outcome == Suppressed)
      .then(told(true, "selected", "plain")).expect(outcome == Dead)
      .then(told(true, "selected", "deadLetter")).expect(outcome == Dead)

  run suppressedDeadLetterTest =
    init.then(told(false, "direct", "suppressedDeadLetter")).expect(outcome == Dead)
      .then(told(true, "direct", "suppressedDeadLetter")).expect(outcome == Nothing)

  run brokenRulesFailTest =
    initWith("publishDeadLetterAgain").then(told(true, "direct", "plain")).expect(not(deadLetterNotPublishedAgain))
      .then(initWith("answerFanOut")).then(told(false, "fannedOut", "identify")).expect(not(identifyAnswered))
      .then(initWith("suppressedAsDead")).then(told(false, "direct", "suppressed")).expect(not(suppressedPublished))
      .then(initWith("dropSelected")).then(told(false, "selected", "plain")).expect(not(othersPublished))
}
