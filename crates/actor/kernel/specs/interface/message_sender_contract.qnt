// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface

// Whom a message names as its sender, also when it was sent without one (#101).
//
// Written from Apache Pekko v2.0.0, under `actor/src/main/scala/org/apache/pekko/`:
// - `actor/ActorRef.scala:42,155`, `actor/Actor.scala:418`: a `tell` without a
//   sender passes `Actor.noSender`, which is `null`.
// - `dispatch/AbstractDispatcher.scala:43-53`: the envelope of such a message
//   names `system.deadLetters`.
// - `actor/ActorCell.scala:615-619`: `sender()` is the sender of the envelope in
//   hand, and `system.deadLetters` when that has none.
// - `actor/ActorRef.scala:162`: `forward` passes `context.sender()` on.
// - `actor/Stash.scala:181-190,244-252`: a stash keeps whole envelopes, and
//   gives them back to the mailbox.
// - `actor/Actor.scala:658-663`: an `UnhandledMessage` names `sender()`.
// - `actor/ActorCell.scala:597`: an `Identify` is answered to `sender()`.
// - `actor/ActorRef.scala:705-714`: the dead letters name themselves for a
//   message without a sender.
// - `actor/ActorRef.scala:868`: a function reference is given the sender of the
//   `tell`, and so `null` when there is none.
//
// Left out: remote references, whose serializer has its own spec, and the order
// of several messages.

module message_sender_rules {
  // Who sent a message. `Nobody` is `Actor.noSender`.
  type Origin = Nobody | Asker

  // Whom a reader finds as the sender. `Missing` is `null`.
  type Named = Missing | DeadLetters | TheAsker

  type Contract = { origin: Origin, misnamed: bool }

  // Whom everything that handles an envelope finds as its sender.
  pure def named(origin: Origin): Named = match origin {
    | Nobody => DeadLetters
    | Asker => TheAsker
  }

  // Whom a function reference finds: it has no envelope.
  pure def passed(origin: Origin): Named = match origin {
    | Nobody => Missing
    | Asker => TheAsker
  }

  pure val fresh: Contract = { origin: Nobody, misnamed: false }

  pure def sent(c: Contract, origin: Origin): Contract = { ...c, origin: origin }

  pure def read(c: Contract, who: Named): Contract = { ...c, misnamed: c.misnamed or who != named(c.origin) }

  pure def contractHolds(c: Contract): bool = not(c.misnamed)
}

module message_sender {
  import message_sender_rules.*

  // Where the message of the walk is.
  type Place = Nowhere | Queued | Stashed

  // Who read the sender in the last step.
  type Reader =
    | Unread
    | TheActor
    | TheAnswer
    | TheNextActor
    | TheFunction
    | TheUnhandledMessage
    | TheDeadLetter

  var alive: bool
  var place: Place
  var shown: { reader: Reader, who: Named }
  var seen: Contract

  pure val quiet = { reader: Unread, who: Missing }

  action start(origin: Origin, at: Place): bool = all {
    alive' = true,
    place' = at,
    shown' = quiet,
    seen' = sent(fresh, origin),
  }

  action init = start(Nobody, Nowhere)

  // The message in hand is read by `reader` and is done with.
  action handle(reader: Reader, who: Named): bool = all {
    alive,
    place == Queued,
    alive' = alive,
    place' = Nowhere,
    shown' = { reader: reader, who: who },
    seen' = read(seen, who),
  }

  // The sender of the message on its way.
  val sender = named(seen.origin)

  // A message to a stopped actor is a dead letter at once.
  action tellFrom(origin: Origin): bool = all {
    place == Nowhere,
    alive' = alive,
    place' = if (alive) Queued else Nowhere,
    shown' = if (alive) quiet else { reader: TheDeadLetter, who: named(origin) },
    seen' = if (alive) sent(seen, origin) else read(sent(seen, origin), named(origin)),
  }

  action tell = {
    nondet origin = Set(Nobody, Asker).oneOf()
    tellFrom(origin)
  }

  // The actor asks for `sender()`.
  action readSender = handle(TheActor, sender)

  // The actor answers `sender()`, or answers an `Identify`: whoever is named
  // gets the answer.
  action answer = handle(TheAnswer, sender)

  action identify = {
    nondet origin = Set(Nobody, Asker).oneOf()
    all {
      alive,
      place == Nowhere,
      alive' = alive,
      place' = place,
      shown' = { reader: TheAnswer, who: named(origin) },
      seen' = read(sent(seen, origin), named(origin)),
    }
  }

  // The actor forwards the message to another actor, or to a function
  // reference, which finds the dead letters here: `forward` passes `sender()`.
  action forward = handle(TheNextActor, sender)
  action forwardToFunction = handle(TheFunction, sender)

  action leaveUnhandled = handle(TheUnhandledMessage, sender)

  action tellFunction = {
    nondet origin = Set(Nobody, Asker).oneOf()
    all {
      place == Nowhere,
      alive' = alive,
      place' = place,
      shown' = { reader: TheFunction, who: passed(origin) },
      seen' = seen,
    }
  }

  action stash = all {
    alive,
    place == Queued,
    alive' = alive,
    place' = Stashed,
    shown' = quiet,
    seen' = seen,
  }

  action unstash = all {
    alive,
    place == Stashed,
    alive' = alive,
    place' = Queued,
    shown' = quiet,
    seen' = seen,
  }

  // The actor stops: the message that it leaves, in its mailbox or in its
  // stash, is a dead letter.
  action stop = all {
    alive,
    alive' = false,
    place' = Nowhere,
    shown' = if (place == Nowhere) quiet else { reader: TheDeadLetter, who: sender },
    seen' = if (place == Nowhere) seen else read(seen, sender),
  }

  action step = any {
    tell,
    readSender,
    answer,
    identify,
    forward,
    forwardToFunction,
    leaveUnhandled,
    tellFunction,
    stash,
    unstash,
    stop,
  }

  val contractKept = contractHolds(seen)

  // Nothing that handles an envelope finds the sender missing.
  val neverMissing = shown.who == Missing implies shown.reader.in(Set(Unread, TheFunction))

  val invariant = contractKept and neverMissing

  run aStashedMessageKeepsItsSenderTest =
    init
      .then(tellFrom(Asker))
      .then(stash)
      .then(unstash)
      .then(readSender)
      .expect(invariant and shown == { reader: TheActor, who: TheAsker })

  run aMessageFromNobodyNamesTheDeadLettersTest =
    init
      .then(tellFrom(Nobody))
      .then(forward)
      .then(tellFrom(Nobody))
      .then(stop)
      .expect(invariant and shown == { reader: TheDeadLetter, who: DeadLetters })
}

// Broken readers. Each walk starts with a message on its way and takes the
// broken step, which the replay has to refuse.
module message_sender_mutants {
  import message_sender.*
  import message_sender_rules.*

  action initNobodyQueued = start(Nobody, Queued)
  action initAskerStashed = start(Asker, Stashed)
  action initStopped = all { alive' = false, place' = Nowhere, shown' = quiet, seen' = fresh }

  // The reader finds the missing sender itself.
  action mutantForwardPassesNobody = handle(TheFunction, Missing)
  action mutantUnhandledNamesNobody = handle(TheUnhandledMessage, Missing)
  action mutantActorReadsNobody = handle(TheActor, Missing)
  action mutantDeadLetterNamesNobody = all {
    not(alive),
    alive' = alive,
    place' = place,
    shown' = { reader: TheDeadLetter, who: Missing },
    seen' = seen,
  }

  // The answer to nobody reaches no one.
  action mutantAnswerIsLost = all {
    place == Queued,
    alive' = alive,
    place' = Nowhere,
    shown' = quiet,
    seen' = seen,
  }

  // A function reference is given the dead letters.
  action mutantFunctionGetsDeadLetters = all {
    alive' = alive,
    place' = place,
    shown' = { reader: TheFunction, who: DeadLetters },
    seen' = seen,
  }

  // The stash forgets the sender.
  action mutantUnstashForgetsTheSender = all {
    place == Stashed,
    alive' = alive,
    place' = Queued,
    shown' = quiet,
    seen' = sent(seen, Nobody),
  }

  action stepForgetfulStash = any { mutantUnstashForgetsTheSender, readSender }

  // CI compiles this file with `condition_one_clones_impl.qnt`, which imports
  // the rules as `contract`. Quint 0.35.0 then drops `TheAsker` from this module
  // (QNT404) unless a definition here names it, as this run does.
  run theForgetfulStashLosesTheAskerTest =
    initAskerStashed
      .then(mutantUnstashForgetsTheSender)
      .then(readSender)
      .expect(shown.reader == TheActor and shown.who != TheAsker)
}
