// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// What a reference that names no actor does with one system message (#2572): it answers a `Watch` of
// itself by somebody else, publishes a message that is marked for suppression, and ignores the rest.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:651-654, actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:665-696, actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:181-184, actor/src/main/scala/org/apache/pekko/dispatch/sysmsg/SystemMessage.scala:226-285
// spec: no counterpart.
// Differences: none.
//
// `sendSystemMessage` is internal in Pekko too, so this is what the reference promises to the kernel,
// and the replay runs inside the crate. What it does with an ordinary message is in
// `crates/actor/kernel/specs/interface/empty_ref_routing_contract.qnt`.
//
// Rust-specific transitions (docs/guides/testing-and-verification.md 4.1): one send is one step on the
// thread of the sender. The reference keeps no state, so no half-done one can be seen.
module empty_ref_system_message_rules {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/sysmsg/SystemMessage.scala:226-285
  type Kind =
    | NotSent
    | Create | Suspend | Resume | Recreate | Failed | Supervise
    | Terminate | DeathWatchNotification
    | Watch | Unwatch

  // fraktor-added: who takes part, as seen from the reference. `Nobody` stands where there is no letter.
  type Party = Nobody | DeadLetters | EmptyRef | OtherRef

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:564-583
  type Form = NoLetter | Plain | Suppressed

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:564-583
  type Letter = { form: Form, sender: Party, recipient: Party }

  // fraktor-added: the last message, the notices that `OtherRef` got for it, and the letter that was published.
  type Contract = { kind: Kind, watchee: Party, watcher: Party, notices: int, letter: Letter }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:666-670
  pure def onlyAWatchBySomebodyElseIsAnswered(c: Contract): bool =
    c.notices == if (c.kind == Watch and c.watchee == EmptyRef and c.watcher != EmptyRef) 1 else 0

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:688-696
  pure def suppressedMessagesNameTheReference(c: Contract): bool =
    c.kind.in(Set(Terminate, DeathWatchNotification)) implies
      c.letter == { form: Suppressed, sender: DeadLetters, recipient: EmptyRef }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:651-654
  pure def othersPublishNothing(c: Contract): bool =
    not(c.kind.in(Set(Terminate, DeathWatchNotification))) implies c.letter.form == NoLetter

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:651-696
  pure def contractHolds(c: Contract): bool = and {
    onlyAWatchBySomebodyElseIsAnswered(c),
    suppressedMessagesNameTheReference(c),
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
  pure val PARTIES = Set(EmptyRef, OtherRef)

  // fraktor-added: no letter was published.
  pure val NO_LETTER: Letter = { form: NoLetter, sender: Nobody, recipient: Nobody }

  // fraktor-added: the state of the contract, which the replay compares.
  type State = { kind: Kind, watchee: Party, watcher: Party, notices: int, letter: Letter }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: nothing was sent yet.
  pure val initial: State = { kind: NotSent, watchee: Nobody, watcher: Nobody, notices: 0, letter: NO_LETTER }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:665-691
  pure def received(kind: Kind, watchee: Party, watcher: Party): State = {
    pure val ignored: State = { kind: kind, watchee: watchee, watcher: watcher, notices: 0, letter: NO_LETTER }
    match kind {
      | Watch => if (watchee == EmptyRef and watcher != EmptyRef) { ...ignored, notices: 1 } else ignored
      | Terminate => { ...ignored, letter: { form: Suppressed, sender: DeadLetters, recipient: EmptyRef } }
      | DeathWatchNotification =>
          { ...ignored, letter: { form: Suppressed, sender: DeadLetters, recipient: EmptyRef } }
      | _ => ignored
    }
  }

  // fraktor-added: nothing was sent yet.
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:651-654
  action send: bool = {
    nondet kind = KINDS.oneOf()
    nondet watchee = PARTIES.oneOf()
    nondet watcher = PARTIES.oneOf()
    state' = received(kind, watchee, watcher)
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { send }

  // fraktor-added: negative control, `Terminate` names the ends as a closed mailbox does.
  action mutantSwapsTheEnds: bool = {
    nondet kind = Set(Terminate).oneOf()
    nondet watchee = PARTIES.oneOf()
    nondet watcher = PARTIES.oneOf()
    state' = {
      ...received(kind, watchee, watcher),
      letter: { form: Suppressed, sender: EmptyRef, recipient: DeadLetters },
    }
  }

  // fraktor-added: negative control, a `DeathWatchNotification` is dropped.
  action mutantDropsTheNotification: bool = {
    nondet kind = Set(DeathWatchNotification).oneOf()
    nondet watchee = PARTIES.oneOf()
    nondet watcher = PARTIES.oneOf()
    state' = { ...received(kind, watchee, watcher), letter: NO_LETTER }
  }

  // fraktor-added: negative control, a message without the mark becomes a plain dead letter, as at a closed mailbox.
  action mutantPublishesTheRest: bool = {
    nondet kind = Set(Create, Suspend, Resume, Recreate, Failed, Supervise).oneOf()
    nondet watchee = PARTIES.oneOf()
    nondet watcher = PARTIES.oneOf()
    state' = {
      ...received(kind, watchee, watcher),
      letter: { form: Plain, sender: EmptyRef, recipient: EmptyRef },
    }
  }

  // fraktor-added: negative control, a `Watch` of another actor is answered too.
  action mutantAnswersForAnother: bool = {
    nondet kind = Set(Watch).oneOf()
    nondet watchee = Set(OtherRef).oneOf()
    nondet watcher = Set(OtherRef).oneOf()
    state' = { ...received(kind, watchee, watcher), notices: 1 }
  }

  // fraktor-added: the walks of `mutantSwapsTheEnds`.
  action mutantStepSwapsTheEnds: bool = any { send, mutantSwapsTheEnds }

  // fraktor-added: the walks of `mutantDropsTheNotification`.
  action mutantStepDropsTheNotification: bool = any { send, mutantDropsTheNotification }

  // fraktor-added: the walks of `mutantPublishesTheRest`.
  action mutantStepPublishesTheRest: bool = any { send, mutantPublishesTheRest }

  // fraktor-added: the walks of `mutantAnswersForAnother`.
  action mutantStepAnswersForAnother: bool = any { send, mutantAnswersForAnother }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:651-696
  val invariant: bool = contractHolds(state)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:688-696
  run suppressedMessagesArePublishedTest = init
    .then(all { state' = received(Terminate, OtherRef, OtherRef) })
    .expect(state.letter.sender == DeadLetters and state.letter.recipient == EmptyRef and invariant)
    .then(all { state' = received(DeathWatchNotification, OtherRef, OtherRef) })
    .expect(state.letter.form == Suppressed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:691
  run theRestIsIgnoredTest = init
    .then(all { state' = received(Create, OtherRef, OtherRef) })
    .expect(state.letter == NO_LETTER and invariant)
    .then(all { state' = received(Unwatch, EmptyRef, OtherRef) })
    .expect(state.letter == NO_LETTER and state.notices == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:666-670
  run onlyItsOwnWatchIsAnsweredTest = init
    .then(all { state' = received(Watch, EmptyRef, OtherRef) }).expect(state.notices == 1 and invariant)
    .then(all { state' = received(Watch, EmptyRef, EmptyRef) }).expect(state.notices == 0 and invariant)
    .then(all { state' = received(Watch, OtherRef, OtherRef) }).expect(state.notices == 0 and invariant)

  // fraktor-added: the negative control breaks the invariant.
  run mutantSwapsTheEndsTest = init.then(mutantSwapsTheEnds).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantDropsTheNotificationTest = init.then(mutantDropsTheNotification).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantPublishesTheRestTest = init.then(mutantPublishesTheRest).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantAnswersForAnotherTest = init.then(mutantAnswersForAnother).expect(not(invariant))
}
