// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What a send does to a message when `pekko.actor.serialize-messages` is on (#67).
//
// - With the setting off, nothing is written and the message arrives as it is.
// - A message that carries the marker `NoSerializationVerificationNeeded`, or whose class name has
//   a prefix that the settings exempt, arrives as it is.
// - A class that has the disabled Java serializer, and that the log does not warn of, is known to stay
//   local. It arrives as it is.
// - Any other message is written and read again, and what was read arrives in its place.
// - If that fails, for want of a serializer, in the writer, or in the reader, nothing arrives and
//   the cell of the receiver logs one error. The sender hears nothing of it.
// - The rules look at the message inside a `DeadLetter`, and the letter around it stays.
// - The error has the message as it was sent.
// - A letter that is published goes to every subscriber by a send of its own. Each send checks the one
//   message that was published, and no check takes anything from the next one.
// - A router looks at a message as it was sent, and its head checks the message after that. What a
//   management message is read back as goes to the head, and never to a routee.
// - That holds for the one send. Whoever finds the message unhandled, or in a dead letter of a stopped
//   router, can send it again. It is then a message like any other, and a routee gets it.
// - A `DeadLetter` declares its message as `Any`, so a subscriber can read it that way as well.
//
// The error reaches the loggers of the system by a send of its own. That send carries the marker,
// so it is not verified again, whatever serializer is bound to a log event.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/actor/dungeon/Dispatch.scala:34-39, actor/src/main/scala/org/apache/pekko/actor/dungeon/Dispatch.scala:136-149, actor/src/main/scala/org/apache/pekko/actor/dungeon/Dispatch.scala:172-222, actor/src/main/scala/org/apache/pekko/actor/Actor.scala:42-45, actor/src/main/resources/reference.conf:126-140, actor/src/main/resources/reference.conf:834-844, actor/src/main/scala/org/apache/pekko/serialization/Serialization.scala:587-600, actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:428-431, actor/src/main/scala/org/apache/pekko/event/Logging.scala:736, actor/src/main/scala/org/apache/pekko/event/EventStream.scala:51-54, actor/src/main/scala/org/apache/pekko/event/EventBus.scala:174-187, actor/src/main/scala/org/apache/pekko/routing/RoutedActorCell.scala:145-150, actor/src/main/scala/org/apache/pekko/routing/RoutedActorCell.scala:168-181, actor/src/main/scala/org/apache/pekko/routing/RouterConfig.scala:80-83
// spec: actor-tests/src/test/scala/org/apache/pekko/actor/dungeon/DispatchSpec.scala:29-42, actor-tests/src/test/scala/org/apache/pekko/serialization/SerializeSpec.scala:333-388, actor-tests/src/test/scala/org/apache/pekko/event/LoggerSpec.scala:348-357, actor-tests/src/test/scala/org/apache/pekko/serialization/DisabledJavaSerializerWarningSpec.scala:28-57
// Differences: library types without a Pekko name, the setting `serialize-creators`, a kept message without `Clone`,
// an unregistered type in a plain box, and the transport information.
//
// CAUTION (2026-12-30, #67): Pekko exempts `org.apache.pekko.` alone and verifies its other classes. Most messages
// of the fraktor kernel have no Pekko name, so `fraktor_` is a default prefix too, and a `fraktor_` type without
// a serializer arrives as it is even without any prefix. `PekkoNamed` stands for a type that has a Pekko name.
// Recorded in docs/pekko-differences/67-library-messages-without-pekko-name.yaml.
//
// CAUTION (2026-12-30, #67): Pekko verifies the arguments of `Props` with `serialize-creators`. `Props` holds a
// closure in fraktor, so the setting can be read and nothing is verified. This model has no creators.
// Recorded in docs/pekko-differences/67-serialize-creators-without-check.yaml.
//
// CAUTION (2026-12-30, #3708): Pekko delivers what the serializer read, also when the serializer keeps a reference to
// it. A typed actor of fraktor takes its message by value. If the serializer still holds the message, the actor gets a
// clone when the type is registered with `register_cloneable`, and otherwise the message is published as unhandled,
// where it can be read. This model has no message that is kept and cannot be cloned.
// Recorded in docs/pekko-differences/3708-kept-message-without-clone.yaml.
//
// CAUTION (2026-12-30, #3708): Pekko compares the class name of any object with the exempt prefixes. A plain
// `Box<dyn Any + Send>` shows no type name, so a value of an unregistered type in a box that was made elsewhere fails
// the check under the name of the box. Registered types, `unsafe_upcast`, and `tell_erased` match by the real name.
// This model has no such box.
// Recorded in docs/pekko-differences/3708-unregistered-plain-box.yaml.
//
// Temporary, approved (2026-12-30, #3675): Pekko sets `Serialization.currentTransportInformation` around the round
// trip (`Dispatch.scala:215-222`). fraktor has no such value yet, and #3675 adds it with the remote references (#446).
// Recorded in docs/pekko-differences/3675-current-transport-information.yaml.
module serialize_messages_verification_contract {
  // fraktor-added: a bound on the steps of one walk.
  pure val MOST: int = 10

  // fraktor-added: every message.
  pure val PAYLOADS: Set[Payload] =
    Set(Writable, Unbound, WriterThrows, ReaderThrows, Marked, PekkoNamed, PekkoSerializable, JavaSerializable)

  // fraktor-added: every message, by itself and inside a `DeadLetter`.
  pure val LETTERS: Set[Letter] =
    tuples(PAYLOADS, Set(true, false))
      .map(((payload, inDeadLetter)) => { payload: payload, inDeadLetter: inDeadLetter })

  // The defaults of the settings, with the warning of `reference.conf:838`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/resources/reference.conf:131-140
  pure val DEFAULTS: Rules = { verifies: false, exemptsPekko: true, warnsOfJava: true }

  // The settings of `DisabledJavaSerializerWarningSpec`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/serialization/DisabledJavaSerializerWarningSpec.scala:28-36
  pure val STRICT: Rules = { verifies: true, exemptsPekko: false, warnsOfJava: true }

  // `Unbound` has no serializer. No serializer takes a `Marked` or a `PekkoNamed` message either. The
  // last two are `java.io.Serializable`, which gives them the disabled Java serializer: the first is a
  // class of Pekko and the second is not.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Dispatch.scala:189-213
  type Payload = Writable | Unbound | WriterThrows | ReaderThrows | Marked | PekkoNamed
    | PekkoSerializable | JavaSerializable

  // `exemptsPekko` says whether the exempt prefixes hold `org.apache.pekko.`, and `warnsOfJava` is
  // `warn-about-java-serializer-usage` (`Serialization.scala:575-576`).
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:428-431
  type Rules = { verifies: bool, exemptsPekko: bool, warnsOfJava: bool }

  // fraktor-added: `Unborn` is before the system starts.
  type System = Unborn | Running(Rules)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Dispatch.scala:183-187
  type Letter = { payload: Payload, inDeadLetter: bool }

  // `Managed` is `GetRoutees` to a router, with a serializer that reads a text for it, `ManagedTooLate`
  // is the same to a router that has stopped, and `SentAgain` is the text that came back from either.
  // fraktor-added: what the last step sent, to one actor, to two subscribers, or to a router.
  type Sent = NothingSent | LastSent(Letter) | Published(Payload) | Managed | ManagedTooLate | SentAgain

  // The message that the error has.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Dispatch.scala:194-200
  type Report = Silent | TheSent | NothingOfIt

  // `Answered` is the reply to `GetRoutees`, and `Refused` is a text that the head does not know.
  // `TurnedAway` is a dead letter of a stopped router (`dispatch/Mailboxes.scala:69-72`).
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/RoutedActorCell.scala:168-181
  type Handled = NotManaged | Answered | Refused | TurnedAway | TakenByARoutee

  // `copied` says whether it is what the serializer read.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Dispatch.scala:202-205
  type Arrival = Nothing | Arrived({ copied: bool, inDeadLetter: bool })

  // `written` counts the calls of a writer, of which the disabled Java serializer has none, and
  // `errors` what the loggers heard. `second` is what the second subscriber got. `asAny` says whether
  // everybody who got the letter reads its message as `Any` too (`actor/ActorRef.scala:564`).
  // fraktor-added: one record for the system and its last send.
  type State = {
    system: System,
    sent: Sent,
    written: int,
    arrived: Arrival,
    second: Arrival,
    asAny: bool,
    errors: int,
    reported: Report,
    handled: Handled,
    steps: int,
  }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: the system does not exist yet.
  pure val initial: State = {
    system: Unborn,
    sent: NothingSent,
    written: 0,
    arrived: Nothing,
    second: Nothing,
    asAny: false,
    errors: 0,
    reported: Silent,
    handled: NotManaged,
    steps: 0,
  }

  // fraktor-added: the settings of a system. Before it starts they are the defaults.
  pure def rulesOf(s: State): Rules = match s.system {
    | Unborn => DEFAULTS
    | Running(rules) => rules
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Dispatch.scala:189-193
  pure def isExempt(rules: Rules, payload: Payload): bool =
    payload == Marked
      or (Set(PekkoNamed, PekkoSerializable).contains(payload) and rules.exemptsPekko)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Dispatch.scala:174-178
  pure def isVerified(rules: Rules, payload: Payload): bool =
    rules.verifies and not(isExempt(rules, payload))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Dispatch.scala:208-222
  pure def reachesTheWriter(payload: Payload): bool =
    Set(Writable, WriterThrows, ReaderThrows).contains(payload)

  // A class with the disabled Java serializer that nobody is warned of (`Serialization.scala:587-600`).
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Dispatch.scala:211-212
  pure def staysLocal(rules: Rules, payload: Payload): bool =
    payload == PekkoSerializable or (payload == JavaSerializable and not(rules.warnsOfJava))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Dispatch.scala:194-200
  pure def reportOf(errors: int): Report = if (errors == 0) Silent else TheSent

  // fraktor-added: what a send to one actor leaves behind.
  pure def leaves(s: State, letter: Letter, written: int, arrived: Arrival, errors: int): State = {
    ...initial,
    system: s.system,
    sent: LastSent(letter),
    written: written,
    arrived: arrived,
    asAny: letter.inDeadLetter and arrived != Nothing,
    errors: errors,
    reported: reportOf(errors),
    steps: s.steps + 1,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Dispatch.scala:176-178
  pure def passed(s: State, letter: Letter): State =
    leaves(s, letter, 0, Arrived({ copied: false, inDeadLetter: letter.inDeadLetter }), 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Dispatch.scala:194-205
  pure def verified(s: State, letter: Letter): State = {
    pure val written = if (reachesTheWriter(letter.payload)) 1 else 0
    if (letter.payload == Writable)
      leaves(s, letter, written, Arrived({ copied: true, inDeadLetter: letter.inDeadLetter }), 0)
    else leaves(s, letter, written, Nothing, 1)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Dispatch.scala:172-222
  pure def sentTo(s: State, letter: Letter): State =
    if (isVerified(rulesOf(s), letter.payload) and not(staysLocal(rulesOf(s), letter.payload)))
      verified(s, letter)
    else passed(s, letter)

  // Every subscriber gets a send of its own of the one letter.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/EventStream.scala:51-54
  pure def publishedTo(s: State, payload: Payload): State = {
    pure val one = sentTo(s, { payload: payload, inDeadLetter: true })
    { ...one, sent: Published(payload), written: 2 * one.written, second: one.arrived, errors: 2 * one.errors }
  }

  // `GetRoutees` is a class of Pekko. The head has the message before the check, and gets what was read.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/RoutedActorCell.scala:145-150
  pure def managed(s: State): State = {
    pure val checked = isVerified(rulesOf(s), PekkoNamed)
    {
      ...initial,
      system: s.system,
      sent: Managed,
      written: if (checked) 1 else 0,
      handled: if (checked) Refused else Answered,
      steps: s.steps + 1,
    }
  }

  // The check comes before the mailbox, which is that of the dead letters once the router has stopped.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Mailboxes.scala:69-72
  pure def managedTooLate(s: State): State = { ...managed(s), sent: ManagedTooLate, handled: TurnedAway }

  // A text is no management message. The router gives it to a routee, whose cell checks it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/RoutedActorCell.scala:145-150
  pure def sentAgain(s: State): State =
    { ...initial, system: s.system, sent: SentAgain, written: 1, handled: TakenByARoutee, steps: s.steps + 1 }

  // fraktor-added: whether the last step gave back the text that a management message was read as.
  pure def hasText(s: State): bool =
    Set(Refused, TurnedAway).contains(s.handled) and isVerified(rulesOf(s), PekkoNamed)

  // fraktor-added: whether `rule` holds of the last letter, if there is one.
  pure def ofTheLast(sent: Sent, rule: Letter => bool): bool = match sent {
    | NothingSent => true
    | LastSent(letter) => rule(letter)
    | Published(payload) => rule({ payload: payload, inDeadLetter: true })
    | _ => true
  }

  // fraktor-added: the actors that the last letter was sent to.
  pure def receiversOf(sent: Sent): int = match sent {
    | LastSent(_) => 1
    | Published(_) => 2
    | _ => 0
  }

  // fraktor-added: the system does not exist yet.
  action init: bool = state' = initial

  // fraktor-added: a named run picks the settings.
  action startWith(rules: Rules): bool = all {
    state.system == Unborn,
    state' = { ...state, system: Running(rules), steps: 1 },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:428-431
  action start: bool = {
    nondet verifies = Set(true, false).oneOf()
    nondet exemptsPekko = Set(true, false).oneOf()
    nondet warnsOfJava = Set(true, false).oneOf()
    startWith({ verifies: verifies, exemptsPekko: exemptsPekko, warnsOfJava: warnsOfJava })
  }

  // fraktor-added: a running system takes a step.
  action take(after: State): bool = all {
    state.system != Unborn,
    state.steps < MOST,
    state' = after,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Dispatch.scala:172-179
  action send: bool = {
    nondet letter = LETTERS.oneOf()
    take(sentTo(state, letter))
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/EventBus.scala:174-187
  action publish: bool = {
    nondet payload = PAYLOADS.oneOf()
    take(publishedTo(state, payload))
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/RoutedActorCell.scala:145-150
  action manage: bool = take(managed(state))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Mailboxes.scala:69-72
  action manageTooLate: bool = take(managedTooLate(state))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/RoutedActorCell.scala:145-150
  action sendAgain: bool = all { hasText(state), take(sentAgain(state)) }

  // fraktor-added: nothing is left to do, and nothing changes.
  action rest: bool = all { state.steps >= MOST, state' = state }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { start, send, publish, manage, manageTooLate, sendAgain, rest }

  // fraktor-added: the walks that send to one actor only. A replay takes them to meet every letter.
  action stepOfSends: bool = any { start, send, rest }

  // fraktor-added: the walks that send to subscribers and routers only.
  action stepOfTheOthers: bool = any { start, publish, manage, manageTooLate, sendAgain, rest }

  // fraktor-added: negative control, a message is verified although the setting is off.
  action mutantSettingIsIgnored: bool = {
    nondet letter = LETTERS.filter(letter => letter.payload == Writable).oneOf()
    all { not(rulesOf(state).verifies), take(verified(state, letter)) }
  }

  // fraktor-added: negative control, a message with the marker is verified.
  action mutantMarkerIsIgnored: bool = {
    nondet letter = LETTERS.filter(letter => letter.payload == Marked).oneOf()
    all { rulesOf(state).verifies, take(verified(state, letter)) }
  }

  // fraktor-added: negative control, a message with an exempt name is verified.
  action mutantPrefixIsIgnored: bool = {
    nondet letter = LETTERS.filter(letter => letter.payload == PekkoNamed).oneOf()
    all { rulesOf(state).verifies, rulesOf(state).exemptsPekko, take(verified(state, letter)) }
  }

  // fraktor-added: negative control, the message arrives instead of what was read.
  action mutantTheSentArrives: bool = {
    nondet letter = LETTERS.filter(letter => letter.payload == Writable).oneOf()
    all { rulesOf(state).verifies, take({ ...passed(state, letter), written: 1 }) }
  }

  // fraktor-added: negative control, a message that failed the check arrives all the same.
  action mutantTheFailedArrives: bool = {
    nondet letter = LETTERS.filter(letter => letter.payload == Unbound).oneOf()
    all { rulesOf(state).verifies, take({ ...passed(state, letter), errors: 1, reported: TheSent }) }
  }

  // fraktor-added: negative control, nobody logs that a message failed the check.
  action mutantFailureIsNotLogged: bool = {
    nondet letter = LETTERS.filter(letter => Set(Unbound, WriterThrows, ReaderThrows).contains(letter.payload)).oneOf()
    all { rulesOf(state).verifies, take({ ...verified(state, letter), errors: 0, reported: Silent }) }
  }

  // fraktor-added: negative control, the check does not look inside a `DeadLetter`.
  action mutantDeadLetterStaysClosed: bool = {
    nondet letter = LETTERS.filter(letter => letter.inDeadLetter and letter.payload == Unbound).oneOf()
    all { rulesOf(state).verifies, take(passed(state, letter)) }
  }

  // fraktor-added: negative control, a class of Pekko is given to the disabled Java serializer.
  action mutantJavaIsNotSkipped: bool = {
    nondet letter = LETTERS.filter(letter => letter.payload == PekkoSerializable).oneOf()
    all { rulesOf(state).verifies, take(verified(state, letter)) }
  }

  // fraktor-added: negative control, a class that the log warns of passes the disabled Java serializer.
  action mutantJavaIsAlwaysSkipped: bool = {
    nondet letter = LETTERS.filter(letter => letter.payload == JavaSerializable).oneOf()
    all { rulesOf(state).verifies, rulesOf(state).warnsOfJava, take(passed(state, letter)) }
  }

  // fraktor-added: negative control, the check for the first subscriber takes the message from the second.
  action mutantLaterReaderFindsNothing: bool = {
    nondet payload = Set(Writable).oneOf()
    all { rulesOf(state).verifies, take({ ...publishedTo(state, payload), written: 1, second: Nothing }) }
  }

  // fraktor-added: negative control, the error has lost the message.
  action mutantFailureLosesTheMessage: bool = {
    nondet letter = LETTERS.filter(letter => letter.payload == ReaderThrows).oneOf()
    all { rulesOf(state).verifies, take({ ...verified(state, letter), reported: NothingOfIt }) }
  }

  // fraktor-added: negative control, the router looks at the message again after the check.
  action mutantManagedReachesARoutee: bool = all {
    rulesOf(state).verifies,
    not(rulesOf(state).exemptsPekko),
    take({ ...managed(state), handled: TakenByARoutee }),
  }

  // fraktor-added: negative control, the text keeps the mark that the first send gave it. It goes to
  // the head again, and nobody checks it.
  action mutantTextStaysWithTheHead: bool =
    all { hasText(state), take({ ...sentAgain(state), written: 0, handled: Refused }) }

  // fraktor-added: negative control, what was read of a letter cannot be read as `Any`.
  action mutantAnyIsLost: bool = {
    nondet letter = LETTERS.filter(letter => letter.inDeadLetter and letter.payload == Writable).oneOf()
    all { rulesOf(state).verifies, take({ ...verified(state, letter), asAny: false }) }
  }

  // fraktor-added: the walks that `mutantSettingIsIgnored` is in.
  action mutantStepSettingIsIgnored: bool = any { step, mutantSettingIsIgnored }

  // fraktor-added: the walks that `mutantMarkerIsIgnored` is in.
  action mutantStepMarkerIsIgnored: bool = any { step, mutantMarkerIsIgnored }

  // fraktor-added: the walks that `mutantPrefixIsIgnored` is in.
  action mutantStepPrefixIsIgnored: bool = any { step, mutantPrefixIsIgnored }

  // fraktor-added: the walks that `mutantTheSentArrives` is in.
  action mutantStepTheSentArrives: bool = any { step, mutantTheSentArrives }

  // fraktor-added: the walks that `mutantTheFailedArrives` is in.
  action mutantStepTheFailedArrives: bool = any { step, mutantTheFailedArrives }

  // fraktor-added: the walks that `mutantFailureIsNotLogged` is in.
  action mutantStepFailureIsNotLogged: bool = any { step, mutantFailureIsNotLogged }

  // fraktor-added: the walks that `mutantDeadLetterStaysClosed` is in.
  action mutantStepDeadLetterStaysClosed: bool = any { step, mutantDeadLetterStaysClosed }

  // fraktor-added: the walks that `mutantJavaIsNotSkipped` is in.
  action mutantStepJavaIsNotSkipped: bool = any { step, mutantJavaIsNotSkipped }

  // fraktor-added: the walks that `mutantJavaIsAlwaysSkipped` is in.
  action mutantStepJavaIsAlwaysSkipped: bool = any { step, mutantJavaIsAlwaysSkipped }

  // fraktor-added: the walks that `mutantLaterReaderFindsNothing` is in.
  action mutantStepLaterReaderFindsNothing: bool = any { step, mutantLaterReaderFindsNothing }

  // fraktor-added: the walks that `mutantFailureLosesTheMessage` is in.
  action mutantStepFailureLosesTheMessage: bool = any { step, mutantFailureLosesTheMessage }

  // fraktor-added: the walks that `mutantManagedReachesARoutee` is in.
  action mutantStepManagedReachesARoutee: bool = any { step, mutantManagedReachesARoutee }

  // fraktor-added: the walks that `mutantTextStaysWithTheHead` is in.
  action mutantStepTextStaysWithTheHead: bool = any { step, mutantTextStaysWithTheHead }

  // fraktor-added: the walks that `mutantAnyIsLost` is in.
  action mutantStepAnyIsLost: bool = any { step, mutantAnyIsLost }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Dispatch.scala:174-178
  val withoutTheSettingNothingIsWritten: bool = ofTheLast(state.sent, letter =>
    not(rulesOf(state).verifies) implies
      (state.written == 0 and state.arrived == Arrived({ copied: false, inDeadLetter: letter.inDeadLetter })))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Dispatch.scala:189-193
  val anExemptMessageArrivesAsItIs: bool = ofTheLast(state.sent, letter =>
    (letter.payload == Marked or (letter.payload == PekkoNamed and rulesOf(state).exemptsPekko)) implies
      (state.written == 0 and state.arrived == Arrived({ copied: false, inDeadLetter: letter.inDeadLetter })))

  // A class of Pekko needs no exempt prefix for this, and any class will do without the warning.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Dispatch.scala:211-212
  val aLocalClassArrivesAsItIs: bool = ofTheLast(state.sent, letter =>
    (letter.payload == PekkoSerializable or (letter.payload == JavaSerializable and not(rulesOf(state).warnsOfJava)))
      implies
      (state.written == 0 and state.arrived == Arrived({ copied: false, inDeadLetter: letter.inDeadLetter })))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Dispatch.scala:202-205
  val whatWasReadArrives: bool = ofTheLast(state.sent, letter =>
    (rulesOf(state).verifies and letter.payload == Writable) implies
      (state.written == receiversOf(state.sent) and state.arrived == Arrived({ copied: true, inDeadLetter: letter.inDeadLetter })))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Dispatch.scala:194-200
  val whatFailsDoesNotArrive: bool = ofTheLast(state.sent, letter =>
    or {
      Set(Unbound, WriterThrows, ReaderThrows).contains(letter.payload),
      letter.payload == PekkoNamed and not(rulesOf(state).exemptsPekko),
      letter.payload == JavaSerializable and rulesOf(state).warnsOfJava,
    } implies (rulesOf(state).verifies implies state.arrived == Nothing))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Dispatch.scala:136-149
  val whatDoesNotArriveIsLoggedOnce: bool = ofTheLast(state.sent, _ =>
    state.errors == (if (state.arrived == Nothing) receiversOf(state.sent) else 0))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Dispatch.scala:194-200
  val theErrorHasTheSentMessage: bool = state.reported == reportOf(state.errors)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/EventStream.scala:51-54
  val eachSubscriberGetsTheSame: bool = match state.sent {
    | Published(_) => state.second == state.arrived
    | _ => state.second == Nothing
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/RoutedActorCell.scala:145-150
  val aManagementMessageStaysWithTheHead: bool = match state.sent {
    | Managed => Set(Answered, Refused).contains(state.handled) and state.arrived == Nothing and state.errors == 0
    | ManagedTooLate => state.handled == TurnedAway and state.errors == 0
    | SentAgain => true
    | _ => state.handled == NotManaged
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/RoutedActorCell.scala:145-150
  val whatIsSentAgainReachesARoutee: bool =
    state.sent == SentAgain implies (state.handled == TakenByARoutee and state.written == 1 and state.errors == 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:564
  val aLetterIsReadAsAnyToo: bool = ofTheLast(state.sent, letter =>
    state.asAny == (letter.inDeadLetter and state.arrived != Nothing))

  // fraktor-added: every rule of the contract.
  val invariant: bool = and {
    withoutTheSettingNothingIsWritten,
    anExemptMessageArrivesAsItIs,
    aLocalClassArrivesAsItIs,
    whatWasReadArrives,
    whatFailsDoesNotArrive,
    whatDoesNotArriveIsLoggedOnce,
    theErrorHasTheSentMessage,
    eachSubscriberGetsTheSame,
    aManagementMessageStaysWithTheHead,
    whatIsSentAgainReachesARoutee,
    aLetterIsReadAsAnyToo,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/resources/reference.conf:131
  run theDefaultsVerifyNothingTest = init
    .then(startWith(DEFAULTS))
    .then(take(sentTo(state, { payload: Unbound, inDeadLetter: false })))
    .expect(state.arrived != Nothing and state.errors == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/dungeon/DispatchSpec.scala:36-41
  run aMessageWithoutASerializerIsLoggedTest = init
    .then(startWith(STRICT))
    .then(take(sentTo(state, { payload: Unbound, inDeadLetter: false })))
    .expect(state.arrived == Nothing and state.errors == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/serialization/SerializeSpec.scala:376-388
  run theMarkerAndTheNameExemptTest = init
    .then(startWith({ ...STRICT, exemptsPekko: true }))
    .then(take(sentTo(state, { payload: Marked, inDeadLetter: true })))
    .expect(state.errors == 0 and state.written == 0 and invariant)
    .then(take(sentTo(state, { payload: PekkoNamed, inDeadLetter: false })))
    .expect(state.errors == 0 and state.written == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/serialization/DisabledJavaSerializerWarningSpec.scala:42-57
  run onlyAClassFromOutsidePekkoIsRefusedTest = init
    .then(startWith(STRICT))
    .then(take(sentTo(state, { payload: JavaSerializable, inDeadLetter: false })))
    .expect(state.arrived == Nothing and state.errors == 1 and invariant)
    .then(take(sentTo(state, { payload: PekkoSerializable, inDeadLetter: false })))
    .expect(state.arrived != Nothing and state.errors == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/serialization/Serialization.scala:594
  run withoutTheWarningAJavaClassArrivesTest = init
    .then(startWith({ ...STRICT, warnsOfJava: false }))
    .then(take(sentTo(state, { payload: JavaSerializable, inDeadLetter: false })))
    .expect(state.arrived != Nothing and state.errors == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Dispatch.scala:183-205
  run theMessageInADeadLetterIsCopiedTest = init
    .then(startWith(STRICT))
    .then(take(sentTo(state, { payload: Writable, inDeadLetter: true })))
    .expect(state.arrived == Arrived({ copied: true, inDeadLetter: true }) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/EventStream.scala:51-54
  run everySubscriberGetsACopyTest = init
    .then(startWith(STRICT))
    .then(take(publishedTo(state, Writable)))
    .expect(state.arrived == Arrived({ copied: true, inDeadLetter: true }) and state.second == state.arrived)
    .then(take(publishedTo(state, ReaderThrows)))
    .expect(state.errors == 2 and state.reported == TheSent and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/RoutedActorCell.scala:145-150
  run aManagementMessageStaysWithTheHeadTest = init
    .then(startWith(STRICT))
    .then(manage)
    .expect(state.handled == Refused and state.written == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/RoutedActorCell.scala:145-150
  run whatCameBackIsRoutedWhenItIsSentAgainTest = init
    .then(startWith(STRICT))
    .then(manage)
    .then(sendAgain)
    .expect(state.handled == TakenByARoutee and invariant)
    .then(manageTooLate)
    .expect(state.handled == TurnedAway and state.written == 1 and invariant)
    .then(sendAgain)
    .expect(state.handled == TakenByARoutee and invariant)

  // fraktor-added: `mutantSettingIsIgnored` breaks the contract.
  run mutantSettingIsIgnoredTest = init.then(startWith(DEFAULTS))
    .then(mutantSettingIsIgnored).expect(not(withoutTheSettingNothingIsWritten) and not(invariant))

  // fraktor-added: `mutantMarkerIsIgnored` breaks the contract.
  run mutantMarkerIsIgnoredTest = init.then(startWith(STRICT))
    .then(mutantMarkerIsIgnored).expect(not(anExemptMessageArrivesAsItIs) and not(invariant))

  // fraktor-added: `mutantPrefixIsIgnored` breaks the contract.
  run mutantPrefixIsIgnoredTest = init.then(startWith({ ...STRICT, exemptsPekko: true }))
    .then(mutantPrefixIsIgnored).expect(not(anExemptMessageArrivesAsItIs) and not(invariant))

  // fraktor-added: `mutantTheSentArrives` breaks the contract.
  run mutantTheSentArrivesTest = init.then(startWith(STRICT))
    .then(mutantTheSentArrives).expect(not(whatWasReadArrives) and not(invariant))

  // fraktor-added: `mutantTheFailedArrives` breaks the contract.
  run mutantTheFailedArrivesTest = init.then(startWith(STRICT))
    .then(mutantTheFailedArrives).expect(not(whatFailsDoesNotArrive) and not(invariant))

  // fraktor-added: `mutantFailureIsNotLogged` breaks the contract.
  run mutantFailureIsNotLoggedTest = init.then(startWith(STRICT))
    .then(mutantFailureIsNotLogged).expect(not(whatDoesNotArriveIsLoggedOnce) and not(invariant))

  // fraktor-added: `mutantDeadLetterStaysClosed` breaks the contract.
  run mutantDeadLetterStaysClosedTest = init.then(startWith(STRICT))
    .then(mutantDeadLetterStaysClosed).expect(not(whatFailsDoesNotArrive) and not(invariant))

  // fraktor-added: `mutantJavaIsNotSkipped` breaks the contract.
  run mutantJavaIsNotSkippedTest = init.then(startWith(STRICT))
    .then(mutantJavaIsNotSkipped).expect(not(aLocalClassArrivesAsItIs) and not(invariant))

  // fraktor-added: `mutantJavaIsAlwaysSkipped` breaks the contract.
  run mutantJavaIsAlwaysSkippedTest = init.then(startWith(STRICT))
    .then(mutantJavaIsAlwaysSkipped).expect(not(whatFailsDoesNotArrive) and not(invariant))

  // fraktor-added: `mutantLaterReaderFindsNothing` breaks the contract.
  run mutantLaterReaderFindsNothingTest = init.then(startWith(STRICT))
    .then(mutantLaterReaderFindsNothing).expect(not(eachSubscriberGetsTheSame) and not(invariant))

  // fraktor-added: `mutantFailureLosesTheMessage` breaks the contract.
  run mutantFailureLosesTheMessageTest = init.then(startWith(STRICT))
    .then(mutantFailureLosesTheMessage).expect(not(theErrorHasTheSentMessage) and not(invariant))

  // fraktor-added: `mutantManagedReachesARoutee` breaks the contract.
  run mutantManagedReachesARouteeTest = init.then(startWith(STRICT))
    .then(mutantManagedReachesARoutee).expect(not(aManagementMessageStaysWithTheHead) and not(invariant))

  // fraktor-added: `mutantTextStaysWithTheHead` breaks the contract.
  run mutantTextStaysWithTheHeadTest = init.then(startWith(STRICT)).then(manage)
    .then(mutantTextStaysWithTheHead).expect(not(whatIsSentAgainReachesARoutee) and not(invariant))

  // fraktor-added: `mutantAnyIsLost` breaks the contract.
  run mutantAnyIsLostTest = init.then(startWith(STRICT))
    .then(mutantAnyIsLost).expect(not(aLetterIsReadAsAnyToo) and not(invariant))
}
