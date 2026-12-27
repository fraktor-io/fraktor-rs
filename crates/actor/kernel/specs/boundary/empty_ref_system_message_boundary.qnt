// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// What a reference that names no actor (#2572) and the dead letters reference (#3241) do with one
// system message. An empty reference answers a `Watch` of itself by somebody else, and dead letters
// answer a `Watch` that names them on neither side. Both publish a message that is marked for
// suppression and ignore the rest.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:651-654, actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:665-696, actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:705-724, actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:181-184, actor/src/main/scala/org/apache/pekko/dispatch/sysmsg/SystemMessage.scala:226-285
// spec: no counterpart.
// Differences: none.
//
// `sendSystemMessage` is internal in Pekko too, so this is what both references promise to the kernel,
// and the replay runs inside the crate. What an empty reference does with an ordinary message is in
// `crates/actor/kernel/specs/interface/empty_ref_routing_contract.qnt`.
//
// Rust-specific transitions (docs/guides/testing-and-verification.md 4.1): one send is one step on the
// thread of the sender. Neither reference keeps a state, so no half-done one can be seen.
module empty_ref_system_message_rules {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/sysmsg/SystemMessage.scala:226-285
  type Kind =
    | NotSent
    | Create | Suspend | Resume | Recreate | Failed | Supervise
    | Terminate | DeathWatchNotification
    | Watch | Unwatch

  // fraktor-added: who takes part. `Nobody` stands where there is no letter.
  type Party = Nobody | DeadLetters | EmptyRef | OtherRef

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:564-583
  type Form = NoLetter | Plain | Suppressed

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:564-583
  type Letter = { form: Form, sender: Party, recipient: Party }

  // fraktor-added: the last message and its target, the notices that `OtherRef` got for it, and the letter that was published.
  type Contract = { target: Party, kind: Kind, watchee: Party, watcher: Party, notices: int, letter: Letter }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:666-670
  pure def emptyRefAnswers(c: Contract): bool =
    c.target == EmptyRef and c.kind == Watch and c.watchee == EmptyRef and c.watcher != EmptyRef

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:717-722
  pure def deadLettersAnswer(c: Contract): bool =
    c.target == DeadLetters and c.kind == Watch and c.watchee != DeadLetters and c.watcher != DeadLetters

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:717-722
  pure def isAnswered(c: Contract): bool = emptyRefAnswers(c) or deadLettersAnswer(c)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:666-670
  pure def onlyAnAnsweredWatchIsNoticed(c: Contract): bool =
    c.notices == if (isAnswered(c) and c.watcher == OtherRef) 1 else 0

  // fraktor-added: an answer to a watcher that is one of the two references is a `DeathWatchNotification` sent to it.
  pure def anAnswerToNobodyIsPublished(c: Contract): bool =
    (isAnswered(c) and c.watcher != OtherRef) implies
      c.letter == { form: Suppressed, sender: DeadLetters, recipient: c.watcher }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:688-696
  pure def suppressedMessagesNameTheTarget(c: Contract): bool =
    c.kind.in(Set(Terminate, DeathWatchNotification)) implies
      c.letter == { form: Suppressed, sender: DeadLetters, recipient: c.target }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:651-654
  pure def othersPublishNothing(c: Contract): bool =
    not(c.kind.in(Set(Terminate, DeathWatchNotification)) or (isAnswered(c) and c.watcher != OtherRef)) implies
      c.letter.form == NoLetter

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:651-696
  pure def contractHolds(c: Contract): bool = and {
    onlyAnAnsweredWatchIsNoticed(c),
    anAnswerToNobodyIsPublished(c),
    suppressedMessagesNameTheTarget(c),
    othersPublishNothing(c),
  }
}

module empty_ref_system_message_boundary {
  import empty_ref_system_message_rules.*

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/sysmsg/SystemMessage.scala:226-285
  pure val KINDS = Set(
    Create, Suspend, Resume, Recreate, Failed, Supervise, Terminate, DeathWatchNotification, Watch, Unwatch
  )

  // fraktor-added: whom a `Watch` and an `Unwatch` can name. Every other kind ignores them.
  pure val PARTIES = Set(EmptyRef, DeadLetters, OtherRef)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:705-706
  pure val TARGETS = Set(EmptyRef, DeadLetters)

  // fraktor-added: no letter was published.
  pure val NO_LETTER: Letter = { form: NoLetter, sender: Nobody, recipient: Nobody }

  // fraktor-added: the state of the contract, which the replay compares.
  type State = { target: Party, kind: Kind, watchee: Party, watcher: Party, notices: int, letter: Letter }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: nothing was sent yet.
  pure val initial: State =
    { target: Nobody, kind: NotSent, watchee: Nobody, watcher: Nobody, notices: 0, letter: NO_LETTER }

  // fraktor-added: the letter for a suppressed message that `recipient` was sent.
  pure def suppressed(recipient: Party): Letter =
    { form: Suppressed, sender: DeadLetters, recipient: recipient }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:666-670
  pure def answered(sent: State): State =
    if (sent.watcher == OtherRef) { ...sent, notices: 1 } else { ...sent, letter: suppressed(sent.watcher) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:665-691
  pure def received(target: Party, kind: Kind, watchee: Party, watcher: Party): State = {
    pure val ignored: State =
      { target: target, kind: kind, watchee: watchee, watcher: watcher, notices: 0, letter: NO_LETTER }
    match kind {
      | Watch =>
          if (watcher != target and (if (target == DeadLetters) watchee != target else watchee == target))
            answered(ignored)
          else ignored
      | Terminate => { ...ignored, letter: suppressed(target) }
      | DeathWatchNotification => { ...ignored, letter: suppressed(target) }
      | _ => ignored
    }
  }

  // fraktor-added: nothing was sent yet.
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:651-654
  action send: bool = {
    nondet target = TARGETS.oneOf()
    nondet kind = KINDS.oneOf()
    nondet watchee = PARTIES.oneOf()
    nondet watcher = PARTIES.oneOf()
    state' = received(target, kind, watchee, watcher)
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { send }

  // fraktor-added: negative control, `Terminate` names the ends as a closed mailbox does.
  action mutantSwapsTheEnds: bool = {
    nondet target = Set(EmptyRef).oneOf()
    nondet kind = Set(Terminate).oneOf()
    nondet watchee = PARTIES.oneOf()
    nondet watcher = PARTIES.oneOf()
    state' = {
      ...received(target, kind, watchee, watcher),
      letter: { form: Suppressed, sender: EmptyRef, recipient: DeadLetters },
    }
  }

  // fraktor-added: negative control, a `DeathWatchNotification` is dropped.
  action mutantDropsTheNotification: bool = {
    nondet target = TARGETS.oneOf()
    nondet kind = Set(DeathWatchNotification).oneOf()
    nondet watchee = PARTIES.oneOf()
    nondet watcher = PARTIES.oneOf()
    state' = { ...received(target, kind, watchee, watcher), letter: NO_LETTER }
  }

  // fraktor-added: negative control, a message without the mark becomes a plain dead letter, as at a closed mailbox.
  action mutantPublishesTheRest: bool = {
    nondet target = TARGETS.oneOf()
    nondet kind = Set(Create, Suspend, Resume, Recreate, Failed, Supervise).oneOf()
    nondet watchee = PARTIES.oneOf()
    nondet watcher = PARTIES.oneOf()
    state' = {
      ...received(target, kind, watchee, watcher),
      letter: { form: Plain, sender: target, recipient: target },
    }
  }

  // fraktor-added: negative control, an empty reference answers a `Watch` of another actor too.
  action mutantAnswersForAnother: bool = {
    nondet target = Set(EmptyRef).oneOf()
    nondet kind = Set(Watch).oneOf()
    nondet watchee = Set(OtherRef).oneOf()
    nondet watcher = Set(OtherRef).oneOf()
    state' = { ...received(target, kind, watchee, watcher), notices: 1 }
  }

  // fraktor-added: negative control, dead letters leave a `Watch` of another actor to the rule of an empty reference.
  action mutantInheritsTheAnswer: bool = {
    nondet target = Set(DeadLetters).oneOf()
    nondet kind = Set(Watch).oneOf()
    nondet watchee = Set(OtherRef).oneOf()
    nondet watcher = Set(OtherRef).oneOf()
    state' = { ...received(target, kind, watchee, watcher), notices: 0 }
  }

  // fraktor-added: negative control, dead letters answer a `Watch` that names them.
  action mutantAnswersForItself: bool = {
    nondet target = Set(DeadLetters).oneOf()
    nondet kind = Set(Watch).oneOf()
    nondet watchee = Set(DeadLetters).oneOf()
    nondet watcher = Set(OtherRef).oneOf()
    state' = { ...received(target, kind, watchee, watcher), notices: 1 }
  }

  // fraktor-added: the walks of `mutantSwapsTheEnds`.
  action mutantStepSwapsTheEnds: bool = any { send, mutantSwapsTheEnds }

  // fraktor-added: the walks of `mutantDropsTheNotification`.
  action mutantStepDropsTheNotification: bool = any { send, mutantDropsTheNotification }

  // fraktor-added: the walks of `mutantPublishesTheRest`.
  action mutantStepPublishesTheRest: bool = any { send, mutantPublishesTheRest }

  // fraktor-added: the walks of `mutantAnswersForAnother`.
  action mutantStepAnswersForAnother: bool = any { send, mutantAnswersForAnother }

  // fraktor-added: the walks of `mutantInheritsTheAnswer`.
  action mutantStepInheritsTheAnswer: bool = any { send, mutantInheritsTheAnswer }

  // fraktor-added: the walks of `mutantAnswersForItself`.
  action mutantStepAnswersForItself: bool = any { send, mutantAnswersForItself }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:651-696
  val invariant: bool = contractHolds(state)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:688-696
  run suppressedMessagesArePublishedTest = init
    .then(all { state' = received(EmptyRef, Terminate, OtherRef, OtherRef) })
    .expect(state.letter.sender == DeadLetters and state.letter.recipient == EmptyRef and invariant)
    .then(all { state' = received(EmptyRef, DeathWatchNotification, OtherRef, OtherRef) })
    .expect(state.letter.form == Suppressed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:691
  run theRestIsIgnoredTest = init
    .then(all { state' = received(EmptyRef, Create, OtherRef, OtherRef) })
    .expect(state.letter == NO_LETTER and invariant)
    .then(all { state' = received(EmptyRef, Unwatch, EmptyRef, OtherRef) })
    .expect(state.letter == NO_LETTER and state.notices == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:666-670
  run onlyItsOwnWatchIsAnsweredTest = init
    .then(all { state' = received(EmptyRef, Watch, EmptyRef, OtherRef) }).expect(state.notices == 1 and invariant)
    .then(all { state' = received(EmptyRef, Watch, EmptyRef, EmptyRef) }).expect(state.notices == 0 and invariant)
    .then(all { state' = received(EmptyRef, Watch, OtherRef, OtherRef) }).expect(state.notices == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:651-654
  run deadLettersInheritTheRestTest = init
    .then(all { state' = received(DeadLetters, Terminate, OtherRef, OtherRef) })
    .expect(state.letter == suppressed(DeadLetters) and invariant)
    .then(all { state' = received(DeadLetters, DeathWatchNotification, OtherRef, OtherRef) })
    .expect(state.letter == suppressed(DeadLetters) and invariant)
    .then(all { state' = received(DeadLetters, Suspend, OtherRef, OtherRef) })
    .expect(state.letter == NO_LETTER and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:717-722
  run deadLettersAnswerForOthersTest = init
    .then(all { state' = received(DeadLetters, Watch, OtherRef, OtherRef) }).expect(state.notices == 1 and invariant)
    .then(all { state' = received(DeadLetters, Watch, EmptyRef, OtherRef) }).expect(state.notices == 1 and invariant)
    .then(all { state' = received(DeadLetters, Watch, DeadLetters, OtherRef) }).expect(state.notices == 0 and invariant)
    .then(all { state' = received(DeadLetters, Watch, OtherRef, DeadLetters) })
    .expect(state.letter == NO_LETTER and invariant)
    .then(all { state' = received(DeadLetters, Watch, OtherRef, EmptyRef) })
    .expect(state.letter == suppressed(EmptyRef) and invariant)

  // fraktor-added: the negative control breaks the invariant.
  run mutantInheritsTheAnswerTest = init.then(mutantInheritsTheAnswer).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantAnswersForItselfTest = init.then(mutantAnswersForItself).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantSwapsTheEndsTest = init.then(mutantSwapsTheEnds).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantDropsTheNotificationTest = init.then(mutantDropsTheNotification).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantPublishesTheRestTest = init.then(mutantPublishesTheRest).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantAnswersForAnotherTest = init.then(mutantAnswersForAnother).expect(not(invariant))
}
