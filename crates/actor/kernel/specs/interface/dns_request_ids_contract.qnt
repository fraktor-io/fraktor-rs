// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// Which ids `AsyncDnsResolver` gives to its questions, and when it uses an id again.
//
// There is one DNS client, and two names are asked for. The generator of the ids goes round the three ids
// in their order, from the one that the step names. The clock moves by half of the resolve timeout.
//
// After each step the state shows the ids of the questions and of the drop requests that the client got,
// the number of ids that were drawn, and what the askers got.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:224-307
// spec: actor-tests/src/test/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolverSpec.scala:99-427
// Differences: none.
module dns_request_ids_contract {
  // fraktor-added: the ids that the generator goes round.
  pure val IDS = Set(0, 1, 2)

  // fraktor-added: the number of the ids.
  pure val ID_COUNT = 3

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:225
  pure val MAX_DRAWS = 65536

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:275
  pure val TIMEOUT_TICKS = 2

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:234
  pure val UNUSED: IdUse = { reserved: false, drop: NoDrop, dropAsked: false }

  // fraktor-added: a name that nobody asked for.
  pure val EMPTY_SLOT: Slot = { phase: Free, sent: NotSent, told: NobodyTold }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolverSpec.scala:325-328
  type Name = FirstName | SecondName

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:273-279
  type Phase = Free | Waiting({ id: int, age: int })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:236-256
  type Notice = NobodyTold | Answered | Failed

  // fraktor-added: the id of the question that the step sent.
  type Question = NotSent | Sent(int)

  // fraktor-added: everything about one name.
  type Slot = { phase: Phase, sent: Question, told: Notice }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:294-306
  type Drop = NoDrop | Dropping(int)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:234
  type IdUse = { reserved: bool, drop: Drop, dropAsked: bool }

  // fraktor-added: the two names, the use of each id, and the number of draws of the step.
  type State = { firstName: Slot, secondName: Slot, uses: int -> IdUse, drawn: int }

  // fraktor-added: the one state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:234
  pure val initial: State = {
    firstName: EMPTY_SLOT,
    secondName: EMPTY_SLOT,
    uses: IDS.mapBy(_ => UNUSED),
    drawn: 0,
  }

  // fraktor-added: forgets what the step before showed.
  pure def quiet(s: State): State = {
    firstName: { ...s.firstName, sent: NotSent, told: NobodyTold },
    secondName: { ...s.secondName, sent: NotSent, told: NobodyTold },
    uses: IDS.mapBy(id => { ...s.uses.get(id), dropAsked: false }),
    drawn: 0,
  }

  // fraktor-added: the slot of a name.
  pure def slotOf(s: State, name: Name): Slot = if (name == FirstName) s.firstName else s.secondName

  // fraktor-added: replaces the slot of a name.
  pure def withSlot(s: State, name: Name, slot: Slot): State = {
    ...s,
    firstName: if (name == FirstName) slot else s.firstName,
    secondName: if (name == SecondName) slot else s.secondName,
  }

  // fraktor-added: replaces the use of an id.
  pure def withUse(s: State, id: int, use: IdUse): State = { ...s, uses: s.uses.set(id, use) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:273-274
  pure def withQuestion(s: State, name: Name, id: int, drawn: int): State = {
    pure val taken = withUse(s, id, { ...s.uses.get(id), reserved: true })
    pure val asked = withSlot(taken, name, { phase: Waiting({ id: id, age: 0 }), sent: Sent(id), told: NobodyTold })
    { ...asked, drawn: drawn }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:281-292
  pure def withNewId(s: State, name: Name, start: int): State = {
    pure val second = (start + 1) % ID_COUNT
    pure val third = (start + 2) % ID_COUNT
    if (not(s.uses.get(start).reserved)) withQuestion(s, name, start, 1)
    else if (not(s.uses.get(second).reserved)) withQuestion(s, name, second, 2)
    else if (not(s.uses.get(third).reserved)) withQuestion(s, name, third, 3)
    else { ...withSlot(s, name, { phase: Free, sent: NotSent, told: Failed }), drawn: MAX_DRAWS }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:237-238
  pure def withResolve(s: State, name: Name, start: int): State = withNewId(quiet(s), name, start)

  // fraktor-added: the id of the question that waits for a reply, or -1.
  pure def waitingId(slot: Slot): int = match slot.phase {
    | Free => -1
    | Waiting(question) => question.id
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:240-242
  pure def withAnswer(s: State, name: Name): State = {
    pure val before = quiet(s)
    pure val id = waitingId(slotOf(before, name))
    pure val released = withUse(before, id, UNUSED)
    withSlot(released, name, { phase: Free, sent: NotSent, told: Answered })
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:244-245
  pure def withDuplicate(s: State, name: Name, start: int): State = withNewId(quiet(s), name, start)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:294-306
  pure def failed(s: State, name: Name): State = {
    pure val id = waitingId(slotOf(s, name))
    pure val asked = withUse(s, id, { reserved: true, drop: Dropping(0), dropAsked: true })
    withSlot(asked, name, { phase: Free, sent: NotSent, told: Failed })
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:247-256
  pure def withFailure(s: State, name: Name): State = failed(quiet(s), name)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:258-259
  pure def withDropped(s: State, id: int): State = withUse(quiet(s), id, UNUSED)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:261-262
  pure def withDropRefused(s: State, id: int): State =
    withUse(quiet(s), id, { reserved: true, drop: NoDrop, dropAsked: false })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:302-305
  pure def olderUse(use: IdUse): IdUse = match use.drop {
    | NoDrop => use
    | Dropping(age) => { ...use, drop: if (age + 1 < TIMEOUT_TICKS) Dropping(age + 1) else NoDrop }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:275-278
  pure def olderName(s: State, name: Name): State = match slotOf(s, name).phase {
    | Free => s
    | Waiting(question) =>
        if (question.age + 1 < TIMEOUT_TICKS)
          withSlot(s, name, { ...slotOf(s, name), phase: Waiting({ ...question, age: question.age + 1 }) })
        else failed(s, name)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolverSpec.scala:406-426
  pure def withTick(s: State): State = {
    pure val before = quiet(s)
    pure val older = { ...before, uses: IDS.mapBy(id => olderUse(before.uses.get(id))) }
    pure val first = olderName(older, FirstName)
    olderName(first, SecondName)
  }

  // fraktor-added: whether the id of a waiting question is reserved and not being dropped.
  pure def holdsItsId(s: State, slot: Slot): bool = match slot.phase {
    | Free => true
    | Waiting(question) => s.uses.get(question.id).reserved and s.uses.get(question.id).drop == NoDrop
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:234
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:237-238
  action resolve: bool = {
    nondet name = Set(FirstName, SecondName).oneOf()
    nondet start = IDS.oneOf()
    all {
      slotOf(state, name).phase == Free,
      state' = withResolve(state, name, start),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:240-242
  action answer: bool = {
    nondet name = Set(FirstName, SecondName).oneOf()
    all {
      slotOf(state, name).phase != Free,
      state' = withAnswer(state, name),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:244-245
  action duplicateId: bool = {
    nondet name = Set(FirstName, SecondName).oneOf()
    nondet start = IDS.oneOf()
    all {
      slotOf(state, name).phase != Free,
      state' = withDuplicate(state, name, start),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:247-249
  action failure: bool = {
    nondet name = Set(FirstName, SecondName).oneOf()
    all {
      slotOf(state, name).phase != Free,
      state' = withFailure(state, name),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:251-256
  action unexpectedReply: bool = {
    nondet name = Set(FirstName, SecondName).oneOf()
    all {
      slotOf(state, name).phase != Free,
      state' = withFailure(state, name),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:258-259
  action confirmDrop: bool = {
    nondet id = IDS.oneOf()
    all {
      state.uses.get(id).drop != NoDrop,
      state' = withDropped(state, id),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:296-301
  action refuseDrop: bool = {
    nondet id = IDS.oneOf()
    all {
      state.uses.get(id).drop != NoDrop,
      state' = withDropRefused(state, id),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolverSpec.scala:406-426
  action tick: bool = state' = withTick(state)

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    resolve,
    answer,
    duplicateId,
    failure,
    unexpectedReply,
    confirmDrop,
    refuseDrop,
    tick,
  }

  // fraktor-added: negative control, a duplicate id is free again.
  action mutantDuplicateFreesId: bool = {
    pure val asked = initial.withResolve(FirstName, 0)
    pure val retried = asked.withDuplicate(FirstName, 0)
    state' = withResolve(withUse(retried, 0, UNUSED), SecondName, 0)
  }

  // fraktor-added: negative control, a failed question frees its id before the client confirms the drop.
  action mutantFailureFreesId: bool = {
    pure val asked = initial.withResolve(FirstName, 0)
    pure val over = asked.withFailure(FirstName)
    state' = withResolve(withUse(over, 0, UNUSED), SecondName, 0)
  }

  // fraktor-added: negative control, a refused drop frees the id.
  action mutantRefusedDropFreesId: bool = {
    pure val asked = initial.withResolve(FirstName, 0)
    pure val over = asked.withFailure(FirstName)
    pure val refused = over.withDropRefused(0)
    state' = withResolve(withUse(refused, 0, UNUSED), SecondName, 0)
  }

  // fraktor-added: negative control, a drop that nobody confirmed in time frees the id.
  action mutantDropTimeoutFreesId: bool = {
    pure val asked = initial.withResolve(FirstName, 0)
    pure val over = asked.withFailure(FirstName)
    pure val half = over.withTick()
    pure val late = half.withTick()
    state' = withResolve(withUse(late, 0, UNUSED), SecondName, 0)
  }

  // fraktor-added: negative control, an answered question keeps its id.
  action mutantAnswerKeepsId: bool = {
    pure val asked = initial.withResolve(FirstName, 0)
    pure val over = asked.withAnswer(FirstName)
    state' = withResolve(withUse(over, 0, { ...UNUSED, reserved: true }), SecondName, 0)
  }

  // fraktor-added: negative control, a retry after a duplicate id has only the rest of the old timeout.
  action mutantRetryKeepsDeadline: bool = {
    pure val asked = initial.withResolve(FirstName, 0)
    pure val half = asked.withTick()
    pure val retried = half.withDuplicate(FirstName, 1)
    state' = withFailure(retried, FirstName)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:289
  val waitingIdsAreReserved: bool = and {
    holdsItsId(state, state.firstName),
    holdsItsId(state, state.secondName),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolverSpec.scala:321-348
  val waitingIdsDiffer: bool = match state.firstName.phase {
    | Free => true
    | Waiting(first) => waitingId(state.secondName) != first.id
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:258-262
  val droppingIdsAreReserved: bool = IDS.forall(id => or {
    state.uses.get(id).reserved,
    state.uses.get(id).drop == NoDrop,
  })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:282-284
  val drawsAreBounded: bool = state.drawn <= MAX_DRAWS

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:230-307
  val invariant: bool = and {
    waitingIdsAreReserved,
    waitingIdsDiffer,
    droppingIdsAreReserved,
    drawsAreBounded,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolverSpec.scala:321-348
  run pendingIdsAreSkippedTest = init
    .then(state' = state.withResolve(FirstName, 0)).expect(state.firstName.sent == Sent(0) and state.drawn == 1)
    .then(state' = state.withResolve(SecondName, 0)).expect(state.secondName.sent == Sent(1) and state.drawn == 2)
    .then(state' = state.withAnswer(FirstName)).expect(state.firstName.told == Answered and invariant)
    .then(state' = state.withResolve(FirstName, 0)).expect(state.firstName.sent == Sent(0) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolverSpec.scala:350-375
  run confirmedDropIsUsedAgainTest = init
    .then(state' = state.withResolve(FirstName, 0).withTick()).expect(state.firstName.told == NobodyTold)
    .then(tick).expect(state.firstName.told == Failed and state.uses.get(0).dropAsked and invariant)
    .then(state' = state.withDropped(0)).expect(invariant)
    .then(state' = state.withResolve(SecondName, 0)).expect(state.secondName.sent == Sent(0) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolverSpec.scala:377-404
  run duplicateIdStaysReservedTest = init
    .then(state' = state.withResolve(FirstName, 0).withDuplicate(FirstName, 0))
    .expect(state.firstName.sent == Sent(1) and state.drawn == 2 and invariant)
    .then(state' = state.withResolve(SecondName, 0)).expect(state.secondName.sent == Sent(2) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolverSpec.scala:406-426
  run retryHasItsOwnTimeoutTest = init
    .then(state' = state.withResolve(FirstName, 0).withTick().withDuplicate(FirstName, 1).withTick())
    .expect(state.firstName.told == NobodyTold and invariant)
    .then(tick).expect(state.firstName.told == Failed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:283-284
  run usedUpIdsFailTheQuestionTest = init
    .then(state' = state.withResolve(FirstName, 0).withDuplicate(FirstName, 0).withDuplicate(FirstName, 0))
    .expect(state.firstName.sent == Sent(2) and invariant)
    .then(state' = state.withResolve(SecondName, 0))
    .expect(state.secondName.told == Failed and state.drawn == MAX_DRAWS and invariant)

  // fraktor-added: the negative control sends an id that Pekko keeps reserved.
  run mutantDuplicateFreesIdTest = init.then(mutantDuplicateFreesId)
    .expect(state.secondName.sent != initial.withResolve(FirstName, 0).withDuplicate(FirstName, 0).withResolve(SecondName, 0).secondName.sent)

  // fraktor-added: the negative control sends an id that Pekko keeps reserved.
  run mutantFailureFreesIdTest = init.then(mutantFailureFreesId)
    .expect(state.secondName.sent != initial.withResolve(FirstName, 0).withFailure(FirstName).withResolve(SecondName, 0).secondName.sent)

  // fraktor-added: the negative control sends an id that Pekko keeps reserved.
  run mutantRefusedDropFreesIdTest = init.then(mutantRefusedDropFreesId)
    .expect(state.secondName.sent != initial.withResolve(FirstName, 0).withFailure(FirstName).withDropRefused(0).withResolve(SecondName, 0).secondName.sent)

  // fraktor-added: the negative control sends an id that Pekko keeps reserved.
  run mutantDropTimeoutFreesIdTest = init.then(mutantDropTimeoutFreesId)
    .expect(state.secondName.sent != initial.withResolve(FirstName, 0).withFailure(FirstName).withTick().withTick().withResolve(SecondName, 0).secondName.sent)

  // fraktor-added: the negative control does not use an id that is free.
  run mutantAnswerKeepsIdTest = init.then(mutantAnswerKeepsId)
    .expect(state.secondName.sent != initial.withResolve(FirstName, 0).withAnswer(FirstName).withResolve(SecondName, 0).secondName.sent)

  // fraktor-added: the negative control fails a question that has half of its time left.
  run mutantRetryKeepsDeadlineTest = init.then(mutantRetryKeepsDeadline)
    .expect(state.firstName.told != initial.withResolve(FirstName, 0).withTick().withDuplicate(FirstName, 1).withTick().firstName.told)
}
