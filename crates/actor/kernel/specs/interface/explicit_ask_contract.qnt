// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

// The ask whose question names its reply address (#1776).
//
// Pekko v2.0.0, actor/src/main/scala/org/apache/pekko/pattern/AskSupport.scala:
// - ExplicitlyAskableActorRef.internalAsk (L401-417): a terminated recipient
//   gets messageFactory(deadLetters) from no sender and the ask fails at once;
//   a non-positive timeout builds messageFactory(deadLetters), sends nothing
//   and fails; otherwise a PromiseActorRef is made with messageClassName
//   "unknown", messageFactory(promiseRef) builds the question, the class name
//   is set from it, and only then is the question sent from the promise ref.
// - ExplicitlyAskableActorSelection.internalAsk (L483-497): the same without
//   the terminated check; PromiseActorRef.apply schedules the timeout before
//   messageFactory runs, so a stopped scheduler refuses the ask first.
// - PromiseActorRef (L598-630): the first message to the address completes
//   the future (Status.Failure fails it), the address is unregistered once
//   the future completes, and a later message goes to dead letters.
// - A recipient or anchor that is not an InternalActorRef, asked with no
//   sender (L417-421, L496-500), fails with IllegalArgumentException ("No
//   recipient for the reply was provided") without calling messageFactory or
//   sending. Asked from a sender (L422-425, L501-504), it builds
//   messageFactory(deadLetters), sends nothing and fails with
//   unsupportedRecipientType. The Rust API has no reference outside the
//   internal kinds, so those runs are model-only, as in ask_start.qnt.
// - The ask may be made on behalf of a sender (ask(actorRef, messageFactory,
//   sender) L225-227, ask(actorSelection, messageFactory, sender) L283-285).
//   The sender only appears in the failure: recipientTerminatedException,
//   negativeTimeoutException and unsupportedRecipientType end with
//   messagePartOfException (L290-294), and PromiseActorRef's timeout adds
//   " was sent by [<sender>]" whether or not the question's type was set
//   (L730-735).
// The Rust-specific transitions: the factory may reply to the address before
// the question is sent (re-entry while in flight), and a factory that panics
// leaves the reply address open until its scheduler timeout runs, matching
// Pekko's ExplicitlyAskableActorRef.internalAsk (AskSupport.scala L411-416,
// #2475). The deadline is reserved before the factory runs, as
// PromiseActorRef.apply reserves it (AskSupport.scala L728) before
// messageFactory is called (L412-417), so a factory that outlives it finds the
// ask already timed out, naming "unknown", since the question's type is set
// only after the factory returns (#2408). A reply such a factory sends goes to
// dead letters (L626-628). A reply between the deadline's instant and the
// timer's run still wins; the ask_await.qnt runs have that window, as this
// replay uses the real timer (#140).
module explicit_ask {
  import ask_types.* from "./ask_start_contract"

  type Address = NotBuilt | DeadLettersAddress | TempAddress
  type Action = InitLive | InitUnsupported | Stop | TerminateSystem | NameSender | AskZero | AskPositive | AskReentrant | AskReentrantLate | AskSlowFactory | AskPanicking | SelectZero
    | SelectPositive | SelectSlowFactory | Reply | ReplyFailure | Expire
  type AskState = {
    recipient: Recipient,
    systemTerminated: bool,
    asker: Asker,
    outcome: Outcome,
    failureNamesSender: bool,
    builtFor: Address,
    factoryCalls: int,
    named: bool,
    expiredInFactory: bool,
    tempOpen: bool,
    delivered: int,
    deadLetters: int,
  }

  var s: AskState
  var lastAction: Action

  action start(recipient: Recipient, label: Action): bool = all {
    s' = {
      recipient: recipient,
      systemTerminated: false,
      asker: NoSender,
      outcome: NotAsked,
      failureNamesSender: false,
      builtFor: NotBuilt,
      factoryCalls: 0,
      named: false,
      expiredInFactory: false,
      tempOpen: false,
      delivered: 0,
      deadLetters: 0,
    },
    lastAction' = label,
  }
  action initLive: bool = start(Live, InitLive)
  action initUnsupported: bool = start(Unsupported, InitUnsupported)
  action init: bool = any { initLive, initUnsupported }

  // The outcomes whose failure ends with messagePartOfException or with
  // PromiseActorRef's timeout.
  val namingOutcomes: Set[Outcome] = Set(RecipientTerminated, NotSent, TimedOut, TimedOutUnnamed, UnsupportedRecipient)

  // Whether the failure of r names the sender of its ask.
  pure def namesSender(r: AskState): bool = r.asker == Named and namingOutcomes.contains(r.outcome)

  action transition(updated: AskState, label: Action): bool = all {
    s' = { ...updated, failureNamesSender: namesSender(updated) },
    lastAction' = label,
  }

  pure def unsupported(r: AskState): AskState =
    if (r.asker == Named) { ...builtForDeadLetters(r), outcome: UnsupportedRecipient } else { ...r, outcome: NoReplyRecipient }

  pure def builtForDeadLetters(r: AskState): AskState =
    { ...r, builtFor: DeadLettersAddress, factoryCalls: r.factoryCalls + 1 }

  pure def started(r: AskState): AskState =
    { ...r, outcome: Pending, builtFor: TempAddress, factoryCalls: r.factoryCalls + 1, named: true, tempOpen: true }

  pure def ask(r: AskState, positive: bool): AskState =
    if (r.recipient == Unsupported) unsupported(r)
    else if (r.recipient != Live) { ...builtForDeadLetters(r), outcome: RecipientTerminated, deadLetters: r.deadLetters + 1 }
    else if (not(positive)) { ...builtForDeadLetters(r), outcome: NotSent }
    else { ...started(r), delivered: r.delivered + 1 }

  pure def askSelection(r: AskState, positive: bool): AskState =
    if (r.recipient == Unsupported) unsupported(r)
    else if (not(positive)) { ...builtForDeadLetters(r), outcome: NotSent }
    else if (r.systemTerminated) { ...r, outcome: Refused }
    else { ...started(r), delivered: r.delivered + 1 }

  pure def askReentrant(r: AskState): AskState =
    { ...started(r), outcome: RepliedInFactory, tempOpen: false, delivered: r.delivered + 1 }

  // The deadline passed while the factory built the question and nothing
  // replied: the question is still sent, its type is not named, and the ask
  // has timed out with "unknown" (AskSupport.scala L728-735 reads the
  // class name when the timeout fires).
  pure def askSlowFactory(r: AskState): AskState =
    { ...started(r), outcome: TimedOutUnnamed, named: false, tempOpen: false, delivered: r.delivered + 1, expiredInFactory: true }

  // The factory replies only after the timer ended the ask: the reply is a
  // dead letter, and the question is still sent.
  pure def askReentrantLate(r: AskState): AskState =
    { ...askSlowFactory(r), deadLetters: r.deadLetters + 1 }

  pure def askPanicking(r: AskState): AskState =
    { ...r, outcome: FactoryPanicked, builtFor: TempAddress, factoryCalls: r.factoryCalls + 1, tempOpen: true }

  pure def expired(r: AskState): AskState =
    { ...r, outcome: if (r.named) TimedOut else TimedOutUnnamed, tempOpen: false }

  action stop: bool = all { s.recipient == Live, not(s.systemTerminated), transition({ ...s, recipient: Stopped }, Stop) }
  // The caller asks on behalf of a sender.
  action nameSender: bool = all {
    s.outcome == NotAsked,
    s.asker == NoSender,
    transition({ ...s, asker: Named }, NameSender),
  }
  action terminateSystem: bool = all {
    s.recipient == Live,
    s.outcome == NotAsked,
    transition({ ...s, recipient: Stopped, systemTerminated: true }, TerminateSystem),
  }
  action askZero: bool = all { s.outcome == NotAsked, not(s.systemTerminated), transition(ask(s, false), AskZero) }
  action askPositive: bool = all {
    s.outcome == NotAsked,
    not(s.systemTerminated),
    transition(ask(s, true), AskPositive),
  }
  action askReentrantAction: bool = all {
    s.outcome == NotAsked,
    s.recipient == Live,
    transition(askReentrant(s), AskReentrant),
  }
  action askReentrantLateAction: bool = all {
    s.outcome == NotAsked,
    s.recipient == Live,
    transition(askReentrantLate(s), AskReentrantLate),
  }
  action askSlowFactoryAction: bool = all {
    s.outcome == NotAsked,
    s.recipient == Live,
    transition(askSlowFactory(s), AskSlowFactory),
  }
  // The same slow factory through a selection of the live recipient.
  action selectSlowFactoryAction: bool = all {
    s.outcome == NotAsked,
    s.recipient == Live,
    not(s.systemTerminated),
    transition(askSlowFactory(s), SelectSlowFactory),
  }
  action askPanickingAction: bool = all {
    s.outcome == NotAsked,
    s.recipient == Live,
    transition(askPanicking(s), AskPanicking),
  }
  action selectZero: bool = all {
    s.outcome == NotAsked,
    s.recipient != Stopped or s.systemTerminated,
    transition(askSelection(s, false), SelectZero),
  }
  action selectPositive: bool = all {
    s.outcome == NotAsked,
    s.recipient != Stopped or s.systemTerminated,
    transition(askSelection(s, true), SelectPositive),
  }
  // The recipient replies to the address the question carried: the first
  // message completes the ask, a later one goes to dead letters.
  action reply: bool = all {
    s.builtFor == TempAddress,
    s.outcome != FactoryPanicked,
    s.recipient == Live,
    if (s.outcome == Pending) transition({ ...s, outcome: Replied, tempOpen: false }, Reply)
    else transition({ ...s, deadLetters: s.deadLetters + 1 }, Reply),
  }
  action replyFailure: bool = all {
    s.outcome == Pending,
    s.recipient == Live,
    transition({ ...s, outcome: Failed, tempOpen: false }, ReplyFailure),
  }
  action expire: bool = all { s.outcome == Pending, transition(expired(s), Expire) }
  action step: bool = any {
    stop, terminateSystem, nameSender, askZero, askPositive, askReentrantAction, askReentrantLateAction, askSlowFactoryAction, askPanickingAction, selectZero, selectPositive,
    selectSlowFactoryAction, reply, replyFailure, expire,
  }

  // Negative-control defect actions (not in step): each is a broken explicit
  // ask that must violate invariant.
  action expireBugDropsSender: bool = all {
    s.outcome == Pending,
    s' = { ...expired(s), failureNamesSender: false },
    lastAction' = Expire,
  }
  action askBugZeroBuildsForTemp: bool = all {
    s.outcome == NotAsked,
    transition({ ...started(s), outcome: NotSent, tempOpen: false }, AskZero),
  }
  action askBugTerminatedSkipsFactory: bool = all {
    s.recipient == Stopped,
    transition({ ...s, outcome: RecipientTerminated, deadLetters: s.deadLetters + 1 }, AskPositive),
  }
  action askBugZeroBeforeTerminated: bool = all {
    s.recipient == Stopped,
    transition({ ...builtForDeadLetters(s), outcome: NotSent }, AskZero),
  }
  action askBugSentUnnamed: bool = all {
    s.outcome == NotAsked,
    transition({ ...started(s), named: false, delivered: s.delivered + 1 }, AskPositive),
  }
  action askBugPanicClosesAddress: bool = all {
    s.outcome == NotAsked,
    transition({ ...askPanicking(s), tempOpen: false }, AskPanicking),
  }
  action askBugReentrantDropsQuestion: bool = all {
    s.outcome == NotAsked,
    transition({ ...askReentrant(s), delivered: s.delivered }, AskReentrant),
  }
  // The deadline is reserved only by a look after the ask (#2408).
  action askBugLateReplyInFactoryWins: bool = all {
    s.outcome == NotAsked,
    transition({ ...askReentrantLate(s), outcome: RepliedInFactory }, AskReentrantLate),
  }
  action askBugSlowFactoryNamed: bool = all {
    s.outcome == NotAsked,
    transition({ ...askSlowFactory(s), outcome: TimedOut, named: true }, AskSlowFactory),
  }
  action selectBugRefusedCallsFactory: bool = all {
    s.systemTerminated,
    transition({ ...s, outcome: Refused, builtFor: TempAddress, factoryCalls: s.factoryCalls + 1 }, SelectPositive),
  }

  // The recipients of these asks. An empty reference and dead letters take the
  // branch of a stopped actor, which ask_start checks for each of the three.
  pure def asks(recipient: Recipient): bool =
    match recipient {
      | Live => true
      | Stopped => true
      | Empty => false
      | DeadLetters => false
      | Unsupported => true
    }

  // An explicit ask reaches every outcome.
  pure def reaches(outcome: Outcome): bool =
    match outcome {
      | NotAsked => true
      | Pending => true
      | Replied => true
      | RepliedInFactory => true
      | Failed => true
      | RecipientTerminated => true
      | NotSent => true
      | TimedOut => true
      | TimedOutUnnamed => true
      | Refused => true
      | FactoryPanicked => true
      | NoReplyRecipient => true
      | UnsupportedRecipient => true
    }

  val invariant: bool = all {
    asks(s.recipient),
    reaches(s.outcome),
    s.factoryCalls <= 1,
    (s.factoryCalls == 1) == (s.outcome != NotAsked and s.outcome != Refused and s.outcome != NoReplyRecipient),
    s.outcome == NoReplyRecipient
      implies (s.recipient == Unsupported and s.asker == NoSender and s.builtFor == NotBuilt and s.delivered + s.deadLetters == 0),
    s.outcome == UnsupportedRecipient
      implies (s.recipient == Unsupported and s.asker == Named and s.builtFor == DeadLettersAddress and s.delivered + s.deadLetters == 0),
    s.recipient == Unsupported implies s.delivered + s.deadLetters == 0,
    s.outcome == NotAsked implies (s.builtFor == NotBuilt and s.delivered + s.deadLetters == 0),
    s.outcome == Refused implies (s.systemTerminated and s.builtFor == NotBuilt and s.delivered + s.deadLetters == 0),
    (s.outcome == NotSent or s.outcome == RecipientTerminated) implies s.builtFor == DeadLettersAddress,
    s.outcome == NotSent implies s.delivered + s.deadLetters == 0,
    s.outcome == RecipientTerminated implies (s.delivered == 0 and s.deadLetters == 1),
    (s.builtFor == TempAddress and s.outcome != FactoryPanicked) implies ((s.named or s.expiredInFactory) and s.delivered == 1),
    s.outcome == FactoryPanicked implies s.delivered == 0,
    s.tempOpen == (s.outcome == Pending or s.outcome == FactoryPanicked),
    (s.outcome == TimedOutUnnamed) == s.expiredInFactory,
    ((lastAction == AskZero or lastAction == AskPositive) and s.recipient == Stopped)
      implies s.outcome == RecipientTerminated,
    ((lastAction == AskZero or lastAction == SelectZero) and s.recipient == Live) implies s.outcome == NotSent,
    (s.recipient == Unsupported and lastAction != InitUnsupported and lastAction != NameSender)
      implies s.outcome == (if (s.asker == Named) UnsupportedRecipient else NoReplyRecipient),
    namingOutcomes.contains(s.outcome) implies s.failureNamesSender == (s.asker == Named),
    not(namingOutcomes.contains(s.outcome)) implies not(s.failureNamesSender),
  }

  run refRepliedTest = initLive
    .then(askPositive).expect(s.outcome == Pending and s.builtFor == TempAddress and s.delivered == 1)
    .then(reply).expect(s.outcome == Replied and not(s.tempOpen) and invariant)

  run selectionRepliedTest = initLive
    .then(selectPositive).expect(s.outcome == Pending and s.delivered == 1)
    .then(reply).expect(s.outcome == Replied and invariant)

  run lateReplyGoesToDeadLettersTest = initLive
    .then(askPositive)
    .then(reply)
    .then(reply).expect(s.outcome == Replied and s.deadLetters == 1 and invariant)

  run statusFailureFailsTest = initLive
    .then(askPositive)
    .then(replyFailure).expect(s.outcome == Failed and invariant)

  run stoppedRecipientGetsTheQuestionForDeadLettersTest = initLive
    .then(stop)
    .then(askZero).expect(s.outcome == RecipientTerminated and s.builtFor == DeadLettersAddress and invariant)

  run zeroTimeoutBuildsForDeadLettersTest = initLive
    .then(askZero).expect(s.outcome == NotSent and s.builtFor == DeadLettersAddress and s.delivered == 0 and invariant)

  run selectionZeroBuildsForDeadLettersTest = initLive
    .then(selectZero).expect(s.outcome == NotSent and s.builtFor == DeadLettersAddress and invariant)

  run expiryNamesTheBuiltQuestionTest = initLive
    .then(askPositive)
    .then(expire).expect(s.outcome == TimedOut and not(s.tempOpen) and invariant)

  run reentrantReplyCompletesBeforeTheQuestionTest = initLive
    .then(askReentrantAction).expect(s.outcome == RepliedInFactory and s.delivered == 1 and invariant)
    .then(reply).expect(s.deadLetters == 1 and invariant)

  run reentrantReplyAfterTheDeadlineIsADeadLetterTest = initLive
    .then(askReentrantLateAction).expect(s.outcome == TimedOutUnnamed and s.delivered == 1 and s.deadLetters == 1 and invariant)
    .then(reply).expect(s.deadLetters == 2 and invariant)

  run slowFactoryTimesOutUnnamedTest = initLive
    .then(askSlowFactoryAction).expect(s.outcome == TimedOutUnnamed and s.delivered == 1 and not(s.named) and invariant)
    .then(reply).expect(s.deadLetters == 1 and invariant)

  run panickingFactoryLeavesAddressForSchedulerTest = initLive
    .then(askPanickingAction).expect(s.outcome == FactoryPanicked and s.tempOpen and s.delivered == 0 and invariant)

  run selectionAfterTerminationSkipsTheFactoryTest = initLive
    .then(terminateSystem)
    .then(selectPositive).expect(s.outcome == Refused and s.factoryCalls == 0 and invariant)

  // Model-only: the Rust API has no reference outside the internal kinds.
  run unsupportedRecipientFailsWithoutBuildingTest = initUnsupported
    .then(askPositive).expect(s.outcome == NoReplyRecipient and s.factoryCalls == 0 and invariant)

  run selectionUnsupportedAnchorFailsWithoutBuildingTest = initUnsupported
    .then(selectZero).expect(s.outcome == NoReplyRecipient and s.factoryCalls == 0 and invariant)

  run namedSenderExpiryNamesItTest = initLive
    .then(nameSender).expect(s.asker == Named and not(s.failureNamesSender))
    .then(askPositive).expect(s.outcome == Pending and not(s.failureNamesSender))
    .then(expire).expect(s.outcome == TimedOut and s.failureNamesSender and invariant)

  run namedSenderSlowFactoryNamesItTest = initLive
    .then(nameSender)
    .then(askSlowFactoryAction).expect(s.outcome == TimedOutUnnamed and s.failureNamesSender and invariant)

  run selectionNamedSenderExpiryNamesItTest = initLive
    .then(nameSender)
    .then(selectPositive)
    .then(expire).expect(s.outcome == TimedOut and s.failureNamesSender and invariant)

  run selectionSlowFactoryTimesOutUnnamedTest = initLive
    .then(selectSlowFactoryAction).expect(s.outcome == TimedOutUnnamed and not(s.failureNamesSender) and invariant)

  run selectionNamedSenderSlowFactoryNamesItTest = initLive
    .then(nameSender)
    .then(selectSlowFactoryAction).expect(s.outcome == TimedOutUnnamed and s.failureNamesSender and invariant)

  run namedSenderStoppedRecipientNamesItTest = initLive
    .then(nameSender)
    .then(stop)
    .then(askPositive).expect(s.outcome == RecipientTerminated and s.failureNamesSender and invariant)

  run namedSenderZeroTimeoutNamesItTest = initLive
    .then(nameSender)
    .then(askZero).expect(s.outcome == NotSent and s.failureNamesSender and invariant)

  run selectionNamedSenderZeroNamesItTest = initLive
    .then(nameSender)
    .then(selectZero).expect(s.outcome == NotSent and s.failureNamesSender and invariant)

  run namedSenderReplyNamesNoOneTest = initLive
    .then(nameSender)
    .then(askPositive)
    .then(reply).expect(s.outcome == Replied and not(s.failureNamesSender) and invariant)

  // Model-only: the Rust API has no reference outside the internal kinds.
  run namedSenderUnsupportedRecipientBuildsForDeadLettersTest = initUnsupported
    .then(nameSender)
    .then(askPositive).expect(s.outcome == UnsupportedRecipient and s.factoryCalls == 1 and s.failureNamesSender and invariant)

  // #1304: the expired explicit ask of a sender does not name it.
  run bugExpiredAskDropsSenderTest = initLive
    .then(nameSender)
    .then(askPositive)
    .then(expireBugDropsSender).expect(not(invariant))

  run bugZeroBuildsForTempTest = initLive
    .then(askBugZeroBuildsForTemp).expect(not(invariant))

  run bugTerminatedSkipsFactoryTest = initLive
    .then(stop)
    .then(askBugTerminatedSkipsFactory).expect(not(invariant))

  run bugZeroCheckedBeforeTerminatedTest = initLive
    .then(stop)
    .then(askBugZeroBeforeTerminated).expect(not(invariant))

  run bugSentUnnamedTest = initLive
    .then(askBugSentUnnamed).expect(not(invariant))

  run bugPanicClosesAddressTest = initLive
    .then(askBugPanicClosesAddress).expect(not(invariant))

  run bugReentrantDropsQuestionTest = initLive
    .then(askBugReentrantDropsQuestion).expect(not(invariant))

  run bugLateReplyInFactoryWinsTest = initLive
    .then(askBugLateReplyInFactoryWins).expect(not(invariant))

  run bugSlowFactoryNamedTest = initLive
    .then(askBugSlowFactoryNamed).expect(not(invariant))

  run bugSelectionRefusedCallsFactoryTest = initLive
    .then(terminateSystem)
    .then(selectBugRefusedCallsFactory).expect(not(invariant))
}
