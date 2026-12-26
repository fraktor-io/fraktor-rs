// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// The policies of a storage of the testkit: which operation is refused, by which policy, and which
// policy is active afterwards.
//
// An operation reads the active policy once. A counted policy that is used up makes the policy
// active that was active when it was added, whatever was set in the meantime. So a policy that a
// test sets during the last counted operation is lost.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/ProcessingPolicy.scala:57-130, persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/scaladsl/TestOps.scala:44-122, persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/internal/TestKitStorage.scala:179-194
// spec: persistence-testkit/src/test/scala/org/apache/pekko/persistence/testkit/scaladsl/CommonTestKitTests.scala:168-244
// Differences: none.
module persistence_processing_policy_contract {
  // fraktor-added: the counted policies that one run can add.
  pure val COUNTED_IDS = 1.to(4)

  // fraktor-added: the counts that a test asks for. A count of 0 refuses nothing.
  pure val LIMITS = 0.to(2)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/ProcessingPolicy.scala:57-130
  type Policy = PassAll | Custom | Counted(int)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/ProcessingPolicy.scala:140-156
  type Answer = NotAsked | Accepted | RefusedByCustom | RefusedByCounted

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/ProcessingPolicy.scala:109-130
  type Counter = { limit: int, remaining: int, previous: Policy }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/internal/TestKitStorage.scala:185-190
  type State = { active: Policy, added: int, counters: int -> Counter, answer: Answer, refuser: int }

  // fraktor-added: the one state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/internal/TestKitStorage.scala:183-186
  pure val initial: State = {
    active: PassAll,
    added: 0,
    counters: COUNTED_IDS.mapBy(_ => { limit: 0, remaining: 0, previous: PassAll }),
    answer: NotAsked,
    refuser: 0,
  }

  // fraktor-added: tells whether the active policy counts.
  pure def isCounted(policy: Policy): bool = match policy {
    | PassAll => false
    | Custom => false
    | Counted(_) => true
  }

  // fraktor-added: the counter of a counted policy, and an empty one for the others.
  pure def counterOf(s: State, policy: Policy): Counter = match policy {
    | PassAll => { limit: 0, remaining: 0, previous: PassAll }
    | Custom => { limit: 0, remaining: 0, previous: PassAll }
    | Counted(id) => s.counters.get(id)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/internal/TestKitStorage.scala:188-190
  pure def withPolicy(s: State, policy: Policy): State =
    { ...s, active: policy, answer: NotAsked, refuser: 0 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/scaladsl/TestOps.scala:87-91
  pure def withCounted(s: State, limit: int): State = {
    pure val id = s.added + 1
    {
      active: Counted(id),
      added: id,
      counters: s.counters.set(id, { limit: limit, remaining: limit, previous: s.active }),
      answer: NotAsked,
      refuser: 0,
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/ProcessingPolicy.scala:57-61
  pure def accepted(s: State): State = { ...s, answer: Accepted, refuser: 0 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/scaladsl/TestOps.scala:114-117
  pure def refusedByCustom(s: State): State = { ...s, answer: RefusedByCustom, refuser: 0 }

  // The operation has read `before.active`, and `now` is the state when its count goes down.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/ProcessingPolicy.scala:120-129
  pure def refusedByCounted(id: int, now: State): State = {
    pure val counter = now.counters.get(id)
    pure val left = counter.remaining - 1
    if (counter.remaining == 0) accepted(now)
    else {
      active: if (left == 0) counter.previous else now.active,
      added: now.added,
      counters: now.counters.set(id, { ...counter, remaining: left }),
      answer: RefusedByCounted,
      refuser: id,
    }
  }

  // A write, which every counted policy of the model matches.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/ProcessingPolicy.scala:120-129
  pure def written(before: State, now: State): State = match before.active {
    | PassAll => accepted(now)
    | Custom => refusedByCustom(now)
    | Counted(id) => refusedByCounted(id, now)
  }

  // A deletion, which no counted policy of the model matches.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/ProcessingPolicy.scala:99-105
  pure def deleted(s: State): State = match s.active {
    | PassAll => accepted(s)
    | Custom => refusedByCustom(s)
    | Counted(_) => accepted(s)
  }

  // fraktor-added: the count of the active policy that is used up by the next write.
  pure def usesUp(s: State): bool = isCounted(s.active) and counterOf(s, s.active).remaining == 1

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/internal/TestKitStorage.scala:183-186
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/scaladsl/TestOps.scala:87-91
  action addCounted: bool = {
    nondet limit = LIMITS.oneOf()
    all { state.added < COUNTED_IDS.size(), state' = withCounted(state, limit) }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/scaladsl/TestOps.scala:114-117
  action setCustom: bool = state' = withPolicy(state, Custom)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/scaladsl/TestOps.scala:122
  action resetPolicy: bool = state' = withPolicy(state, PassAll)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/ProcessingPolicy.scala:120-129
  action write: bool = state' = written(state, state)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/ProcessingPolicy.scala:99-105
  action delete: bool = state' = deleted(state)

  // Another thread adds a counted policy while the active one looks at the write.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/ProcessingPolicy.scala:120-125
  action writeWhileCountedIsAdded: bool = {
    nondet limit = LIMITS.oneOf()
    all {
      isCounted(state.active),
      state.added < COUNTED_IDS.size(),
      state' = written(state, withCounted(state, limit)),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/ProcessingPolicy.scala:120-125
  action writeWhileCustomIsSet: bool = all {
    isCounted(state.active),
    state' = written(state, withPolicy(state, Custom)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/ProcessingPolicy.scala:120-125
  action writeWhileReset: bool = all {
    isCounted(state.active),
    state' = written(state, withPolicy(state, PassAll)),
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    addCounted,
    setCustom,
    resetPolicy,
    write,
    delete,
    writeWhileCountedIsAdded,
    writeWhileCustomIsSet,
    writeWhileReset,
  }

  // fraktor-added: negative control, the policy that was set meanwhile survives the last counted write.
  action mutantKeepsReplacement: bool = all {
    usesUp(state),
    state' = { ...written(state, withPolicy(state, Custom)), active: Custom },
  }

  // fraktor-added: negative control, a used-up count makes the default policy active.
  action mutantForgetsPrevious: bool = all {
    usesUp(state),
    counterOf(state, state.active).previous == Custom,
    state' = { ...written(state, state), active: PassAll },
  }

  // fraktor-added: negative control, a refusal does not use the count up.
  action mutantKeepsCount: bool = all {
    usesUp(state),
    state' = { ...state, answer: RefusedByCounted, refuser: written(state, state).refuser },
  }

  // fraktor-added: negative control, a policy for no operation is not added.
  action mutantIgnoresZero: bool = all {
    state.active == Custom,
    state.added < COUNTED_IDS.size(),
    state' = { ...withCounted(state, 0), active: Custom },
  }

  // fraktor-added: negative control, an operation that is not counted asks the policy below.
  action mutantAsksPrevious: bool = all {
    counterOf(state, state.active).previous == Custom,
    state' = refusedByCustom(state),
  }

  // fraktor-added: the walks of the first negative control.
  action mutantKeepsReplacementStep: bool = any { step, mutantKeepsReplacement }

  // fraktor-added: the walks of the second negative control.
  action mutantForgetsPreviousStep: bool = any { step, mutantForgetsPrevious }

  // fraktor-added: the walks of the third negative control.
  action mutantKeepsCountStep: bool = any { step, mutantKeepsCount }

  // fraktor-added: the walks of the fourth negative control.
  action mutantIgnoresZeroStep: bool = any { step, mutantIgnoresZero }

  // fraktor-added: the walks of the fifth negative control.
  action mutantAsksPreviousStep: bool = any { step, mutantAsksPrevious }

  // A counted policy refuses its count of operations at most.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/ProcessingPolicy.scala:122-125
  val countsHold: bool = COUNTED_IDS.forall(id => {
    val counter = state.counters.get(id)
    0 <= counter.remaining and counter.remaining <= counter.limit
  })

  // Only a policy that was added for no operation is active with nothing left to refuse.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/ProcessingPolicy.scala:124
  val usedUpIsNotActive: bool =
    isCounted(state.active) implies
      (counterOf(state, state.active).remaining > 0 or counterOf(state, state.active).limit == 0)

  // The write that used the count up has made the earlier policy active.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/scaladsl/TestOps.scala:87-91
  val previousIsBack: bool = state.answer == RefusedByCounted implies {
    val counter = state.counters.get(state.refuser)
    counter.remaining == 0 implies state.active == counter.previous
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/ProcessingPolicy.scala:120-129
  val invariant: bool = and { countsHold, usedUpIsNotActive, previousIsBack }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/test/scala/org/apache/pekko/persistence/testkit/scaladsl/CommonTestKitTests.scala:168-194
  run countedPoliciesStackTest = init
    .then(state' = withCounted(state, 1))
    .then(state' = withCounted(state, 1))
    .then(write).expect(state.refuser == 2 and state.active == Counted(1) and invariant)
    .then(write).expect(state.refuser == 1 and state.active == PassAll and invariant)
    .then(write).expect(state.answer == Accepted and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/scaladsl/TestOps.scala:114-117
  run policySetDuringTheLastWriteIsLostTest = init
    .then(state' = withCounted(state, 1))
    .then(writeWhileCustomIsSet).expect(state.active == PassAll and invariant)
    .then(write).expect(state.answer == Accepted and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/ProcessingPolicy.scala:124
  run policySetDuringAnEarlierWriteStaysTest = init
    .then(state' = withCounted(state, 2))
    .then(writeWhileCustomIsSet).expect(state.active == Custom and invariant)
    .then(write).expect(state.answer == RefusedByCustom and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-testkit/src/main/scala/org/apache/pekko/persistence/testkit/ProcessingPolicy.scala:122
  run policyForNothingHidesTheEarlierOneTest = init
    .then(setCustom)
    .then(state' = withCounted(state, 0))
    .then(write).expect(state.answer == Accepted and state.active == Counted(1) and invariant)
    .then(write).expect(state.answer == Accepted and invariant)

  // fraktor-added: the first negative control breaks the invariant.
  run mutantKeepsReplacementTest = init
    .then(state' = withCounted(state, 1))
    .then(mutantKeepsReplacement).expect(not(previousIsBack))

  // fraktor-added: the second negative control breaks the invariant.
  run mutantForgetsPreviousTest = init
    .then(setCustom)
    .then(state' = withCounted(state, 1))
    .then(mutantForgetsPrevious).expect(not(previousIsBack))
}
