// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// Which mailbox the routees of a balancing pool share when the deployment of the pool names one.
//
// - The `mailbox` of the section `pool-dispatcher` comes before every other choice. The pool makes
//   one queue of it, whatever its size, and a routee that joins later takes from the same queue.
// - An absent or null mailbox selects the default shared queue. A list or object refuses the pool.
// - A mailbox that is not configured, and one whose queue has a single consumer, refuse the pool.
//   The name of a refused pool is free again, and no queue is made for it.
// - The keys of a path name the mailbox, so `"pool-dispatcher".mailbox` is `pool-dispatcher.mailbox`.
//   The one quoted key `"pool-dispatcher.mailbox"` holds the dot itself and names another setting.
//   Observed on `pekko-actor` 2.0.0 with `config` 1.4.9.
// - The section is read at the exact path of the pool. A deployment that reaches the pool through
//   a wildcard gives it its size, but no `pool-dispatcher`.
// - The pool writes its own path without quotes, so a dot in its name separates two keys. The
//   deployment of such a pool gives it its size, but no `pool-dispatcher` either.
//
// Two parents create one pool each. The queue of the mailbox `Doubling` takes every message twice,
// as in the spec, so the number of answers tells which queue the routees read.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/routing/Balancing.scala:117-145, actor/src/main/scala/org/apache/pekko/dispatch/Dispatchers.scala:313-366, actor/src/main/scala/org/apache/pekko/dispatch/BalancingDispatcher.scala:66-93, actor/src/main/scala/org/apache/pekko/dispatch/Mailboxes.scala:211-228, actor/src/main/scala/org/apache/pekko/routing/RoutedActorCell.scala:114-130, actor/src/main/scala/org/apache/pekko/routing/RoutedActorCell.scala:203-215, actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala:315-337
// spec: actor-tests/src/test/scala/org/apache/pekko/actor/dispatch/DispatchersSpec.scala:70-106, actor-tests/src/test/scala/org/apache/pekko/actor/dispatch/DispatchersSpec.scala:293-303
// Differences: none.
module balancing_pool_mailbox_contract {
  // fraktor-added: a bound on the steps of one walk.
  pure val MOST: int = 7

  // fraktor-added: a bound on the routees of a pool.
  pure val MOST_ROUTEES: int = 3

  // The section of the spec, with one routee.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/dispatch/DispatchersSpec.scala:70-78
  pure val DOUBLED: Section = { mailbox: Doubling, spelling: Unquoted, place: Exact, instances: 1 }

  // fraktor-added: every deployment that a pool may have.
  pure val SECTIONS: Set[Section] =
    tuples(Set(NotGiven, ExplicitNull, Doubling, SingleConsumer, Unknown, ListValue, ObjectValue),
           Set(Unquoted, QuotedSection, OneQuotedKey), Set(Exact, Dotted, Wildcard), Set(1, 2))
      .map(((mailbox, spelling, place, instances)) =>
        { mailbox: mailbox, spelling: spelling, place: place, instances: instances })

  // fraktor-added: two pools show that each has a queue of its own.
  type Key = First | Second

  // The `mailbox` of the section `pool-dispatcher`. `Unknown` is configured nowhere.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatchers.scala:341-354
  type Mailbox = NotGiven | ExplicitNull | Doubling | SingleConsumer | Unknown | ListValue | ObjectValue

  // How the deployment writes the path of the mailbox: `pool-dispatcher.mailbox`,
  // `"pool-dispatcher".mailbox`, or the one key `"pool-dispatcher.mailbox"`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatchers.scala:342-343
  type Spelling = Unquoted | QuotedSection | OneQuotedKey

  // Whether the deployment names the path of the pool or reaches it through a wildcard. `Dotted` names the
  // path too, of a pool that has a dot in its name.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/Balancing.scala:129-136
  type Place = Exact | Dotted | Wildcard

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/dispatch/DispatchersSpec.scala:70-78
  type Section = { mailbox: Mailbox, spelling: Spelling, place: Place, instances: int }

  // Why a pool is refused.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatchers.scala:342-347
  type Reason = NotConfigured | Incompatible | WrongType

  // `doubles` says that the routees share the queue of `Doubling`.
  // fraktor-added: what became of a pool.
  type Pool = Absent | Refused(Reason) | Running({ doubles: bool, routees: int })

  // `queues` counts the queues that `Doubling` made, and `answers` what the last step brought.
  // fraktor-added: one record for the two pools. Without sections there is no system yet.
  type State = {
    firstSection: Section, secondSection: Section, booted: bool,
    first: Pool, second: Pool, queues: int, answers: int, steps: int,
  }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: the system does not exist yet.
  pure val initial: State = {
    firstSection: DOUBLED, secondSection: DOUBLED, booted: false,
    first: Absent, second: Absent, queues: 0, answers: 0, steps: 0,
  }

  // fraktor-added: the deployment of a pool.
  pure def sectionOf(s: State, key: Key): Section = if (key == First) s.firstSection else s.secondSection

  // fraktor-added: the pool of a parent.
  pure def poolOf(s: State, key: Key): Pool = if (key == First) s.first else s.second

  // fraktor-added: a step that changes one pool.
  pure def withPool(s: State, key: Key, pool: Pool): State = {
    pure val after = { ...s, answers: 0, steps: s.steps + 1 }
    if (key == First) { ...after, first: pool } else { ...after, second: pool }
  }

  // The mailbox that the dispatcher of the pool reads.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/Balancing.scala:129-136
  pure def readMailbox(section: Section): Mailbox =
    if (section.place == Exact and section.spelling != OneQuotedKey) section.mailbox else NotGiven

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatchers.scala:333-356
  pure def created(section: Section): Pool = match readMailbox(section) {
    | NotGiven => Running({ doubles: false, routees: section.instances })
    | ExplicitNull => Running({ doubles: false, routees: section.instances })
    | Doubling => Running({ doubles: true, routees: section.instances })
    | SingleConsumer => Refused(Incompatible)
    | Unknown => Refused(NotConfigured)
    | ListValue => Refused(WrongType)
    | ObjectValue => Refused(WrongType)
  }

  // fraktor-added: whether the routees of a pool share the queue of `Doubling`.
  pure def isDoubling(pool: Pool): bool = match pool {
    | Running(running) => running.doubles
    | Refused(_) => false
    | Absent => false
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/RoutedActorCell.scala:203-215
  pure def grown(pool: Pool): Pool = match pool {
    | Running(running) => Running({ ...running, routees: running.routees + 1 })
    | Refused(reason) => Refused(reason)
    | Absent => Absent
  }

  // fraktor-added: the number of routees that a pool has.
  pure def routeesOf(pool: Pool): int = match pool {
    | Running(running) => running.routees
    | Refused(_) => 0
    | Absent => 0
  }

  // The dispatcher makes its queue when the first routee looks it up.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/BalancingDispatcher.scala:66-93
  pure def afterCreate(s: State, key: Key): State = {
    pure val pool = created(sectionOf(s, key))
    { ...withPool(s, key, pool), queues: s.queues + (if (isDoubling(pool)) 1 else 0) }
  }

  // Every message in the shared queue is answered by one routee.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/dispatch/DispatchersSpec.scala:293-303
  pure def afterAsk(s: State, key: Key): State =
    { ...withPool(s, key, poolOf(s, key)), answers: if (isDoubling(poolOf(s, key))) 2 else 1 }

  // fraktor-added: the system does not exist yet.
  action init: bool = state' = initial

  // fraktor-added: a named run picks the deployments.
  action bootWith(first: Section, second: Section): bool = all {
    not(state.booted),
    state' = { ...state, firstSection: first, secondSection: second, booted: true, steps: 1 },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/dispatch/DispatchersSpec.scala:55-80
  action boot: bool = {
    nondet first = SECTIONS.oneOf()
    nondet second = SECTIONS.oneOf()
    bootWith(first, second)
  }

  // fraktor-added: a step of a booted system.
  action take(after: State): bool = all {
    state.booted,
    state.steps < MOST,
    state' = after,
  }

  // A refused pool leaves its name free, so its parent may try again.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala:315-337
  action create: bool = {
    nondet key = Set(First, Second).oneOf()
    all { routeesOf(poolOf(state, key)) == 0, take(afterCreate(state, key)) }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/dispatch/DispatchersSpec.scala:293-303
  action ask: bool = {
    nondet key = Set(First, Second).oneOf()
    all { routeesOf(poolOf(state, key)) > 0, take(afterAsk(state, key)) }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/RoutedActorCell.scala:203-215
  action grow: bool = {
    nondet key = Set(First, Second).oneOf()
    all {
      routeesOf(poolOf(state, key)) > 0,
      routeesOf(poolOf(state, key)) < MOST_ROUTEES,
      take(withPool(state, key, grown(poolOf(state, key)))),
    }
  }

  // fraktor-added: nothing is left to do, and nothing changes.
  action rest: bool = all { state.steps >= MOST, state' = state }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { boot, create, ask, grow, rest }

  // fraktor-added: a mutant creates a pool that reads the mailbox `named`.
  action mutantCreate(key: Key, named: Mailbox, pool: Pool, queues: int): bool = all {
    routeesOf(poolOf(state, key)) == 0,
    readMailbox(sectionOf(state, key)) == named,
    take({ ...withPool(state, key, pool), queues: state.queues + queues }),
  }

  // fraktor-added: negative control, the pool ignores the mailbox that its section names.
  action mutantMailboxIsIgnored: bool = {
    nondet key = Set(First, Second).oneOf()
    mutantCreate(key, Doubling, Running({ doubles: false, routees: sectionOf(state, key).instances }), 0)
  }

  // fraktor-added: negative control, each routee gets a queue of its own.
  action mutantQueuePerRoutee: bool = {
    nondet key = Set(First, Second).oneOf()
    all {
      sectionOf(state, key).instances > 1,
      mutantCreate(key, Doubling, created(sectionOf(state, key)), sectionOf(state, key).instances),
    }
  }

  // fraktor-added: negative control, a deployment with a wildcard gives the pool its mailbox.
  action mutantWildcardNamesTheMailbox: bool = {
    nondet key = Set(First, Second).oneOf()
    all {
      sectionOf(state, key).place == Wildcard,
      sectionOf(state, key).mailbox == Doubling,
      mutantCreate(key, NotGiven, Running({ doubles: true, routees: sectionOf(state, key).instances }), 1),
    }
  }

  // fraktor-added: negative control, the routees share a queue for a single consumer.
  action mutantSingleConsumerIsShared: bool = {
    nondet key = Set(First, Second).oneOf()
    mutantCreate(key, SingleConsumer, Running({ doubles: false, routees: sectionOf(state, key).instances }), 0)
  }

  // fraktor-added: negative control, a mailbox that is not configured counts as none.
  action mutantUnknownCountsAsNone: bool = {
    nondet key = Set(First, Second).oneOf()
    mutantCreate(key, Unknown, Running({ doubles: false, routees: sectionOf(state, key).instances }), 0)
  }

  // fraktor-added: negative control, a list or object silently selects the default queue.
  action mutantWrongTypeCountsAsNone: bool = {
    nondet key = Set(First, Second).oneOf()
    val section = sectionOf(state, key)
    all {
      Set(ListValue, ObjectValue).contains(section.mailbox),
      mutantCreate(key, section.mailbox, Running({ doubles: false, routees: section.instances }), 0),
    }
  }

  // fraktor-added: negative control, a quoted path counts as absent, as when it is compared as a text.
  action mutantQuotedPathIsAbsent: bool = {
    nondet key = Set(First, Second).oneOf()
    all {
      sectionOf(state, key).spelling == QuotedSection,
      mutantCreate(key, Doubling, Running({ doubles: false, routees: sectionOf(state, key).instances }), 0),
    }
  }

  // fraktor-added: negative control, the one key that holds the dot counts as the path.
  action mutantQuotedDotSeparates: bool = {
    nondet key = Set(First, Second).oneOf()
    all {
      sectionOf(state, key).spelling == OneQuotedKey,
      sectionOf(state, key).place == Exact,
      sectionOf(state, key).mailbox == Doubling,
      mutantCreate(key, NotGiven, Running({ doubles: true, routees: sectionOf(state, key).instances }), 1),
    }
  }

  // fraktor-added: negative control, a pool with a dot in its name finds its section, as when its path is one key.
  action mutantDottedNameFindsItsSection: bool = {
    nondet key = Set(First, Second).oneOf()
    all {
      sectionOf(state, key).place == Dotted,
      sectionOf(state, key).spelling != OneQuotedKey,
      sectionOf(state, key).mailbox == Doubling,
      mutantCreate(key, NotGiven, Running({ doubles: true, routees: sectionOf(state, key).instances }), 1),
    }
  }

  // fraktor-added: the walks that `mutantMailboxIsIgnored` is in.
  action mutantStepMailboxIsIgnored: bool = any { step, mutantMailboxIsIgnored }

  // fraktor-added: the walks that `mutantQueuePerRoutee` is in.
  action mutantStepQueuePerRoutee: bool = any { step, mutantQueuePerRoutee }

  // fraktor-added: the walks that `mutantWildcardNamesTheMailbox` is in.
  action mutantStepWildcardNamesTheMailbox: bool = any { step, mutantWildcardNamesTheMailbox }

  // fraktor-added: the walks that `mutantSingleConsumerIsShared` is in.
  action mutantStepSingleConsumerIsShared: bool = any { step, mutantSingleConsumerIsShared }

  // fraktor-added: the walks that `mutantUnknownCountsAsNone` is in.
  action mutantStepUnknownCountsAsNone: bool = any { step, mutantUnknownCountsAsNone }

  // fraktor-added: the walks that `mutantWrongTypeCountsAsNone` is in.
  action mutantStepWrongTypeCountsAsNone: bool = any { step, mutantWrongTypeCountsAsNone }

  // fraktor-added: the walks that `mutantQuotedPathIsAbsent` is in.
  action mutantStepQuotedPathIsAbsent: bool = any { step, mutantQuotedPathIsAbsent }

  // fraktor-added: the walks that `mutantQuotedDotSeparates` is in.
  action mutantStepQuotedDotSeparates: bool = any { step, mutantQuotedDotSeparates }

  // fraktor-added: the walks that `mutantDottedNameFindsItsSection` is in.
  action mutantStepDottedNameFindsItsSection: bool = any { step, mutantDottedNameFindsItsSection }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatchers.scala:341-347
  val theNamedMailboxIsShared: bool = Set(First, Second).forall(key => {
    val mailbox = readMailbox(sectionOf(state, key))
    val pool = poolOf(state, key)
    routeesOf(pool) > 0 implies and {
      Set(NotGiven, ExplicitNull, Doubling).contains(mailbox),
      isDoubling(pool) == (mailbox == Doubling),
    }
  })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatchers.scala:342-347
  val aRefusalNamesItsReason: bool = Set(First, Second).forall(key => match poolOf(state, key) {
    | Refused(reason) => {
      val mailbox = readMailbox(sectionOf(state, key))
      match reason {
        | NotConfigured => mailbox == Unknown
        | Incompatible => mailbox == SingleConsumer
        | WrongType => Set(ListValue, ObjectValue).contains(mailbox)
      }
    }
    | Running(_) => true
    | Absent => true
  })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/BalancingDispatcher.scala:66-93
  val eachPoolHasOneQueue: bool =
    state.queues == Set(First, Second).filter(key => isDoubling(poolOf(state, key))).size()

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/dispatch/DispatchersSpec.scala:100-106
  val onlyADoublingPoolAnswersTwice: bool = and {
    Set(0, 1, 2).contains(state.answers),
    state.answers == 2 implies (isDoubling(state.first) or isDoubling(state.second)),
  }

  // fraktor-added: every rule of the contract.
  val invariant: bool = and {
    theNamedMailboxIsShared,
    aRefusalNamesItsReason,
    eachPoolHasOneQueue,
    onlyADoublingPoolAnswersTwice,
  }

  // The three routees of the spec take one message twice.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/dispatch/DispatchersSpec.scala:293-303
  run aDoublingPoolAnswersTwiceTest = init
    .then(bootWith({ ...DOUBLED, instances: 3 }, DOUBLED))
    .then(take(afterCreate(state, First)))
    .expect(state.first == Running({ doubles: true, routees: 3 }) and state.queues == 1 and invariant)
    .then(take(afterAsk(state, First))).expect(state.answers == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/RoutedActorCell.scala:203-215
  run aLateRouteeTakesFromTheSameQueueTest = init
    .then(bootWith(DOUBLED, DOUBLED))
    .then(take(afterCreate(state, First)))
    .then(take(withPool(state, First, grown(state.first))))
    .expect(routeesOf(state.first) == 2 and state.queues == 1 and invariant)
    .then(take(afterCreate(state, Second))).expect(state.queues == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatchers.scala:342-347
  run aBadMailboxRefusesThePoolTest = init
    .then(bootWith({ ...DOUBLED, mailbox: SingleConsumer }, { ...DOUBLED, mailbox: Unknown }))
    .then(take(afterCreate(state, First))).then(take(afterCreate(state, Second)))
    .expect(and {
      state.first == Refused(Incompatible),
      state.second == Refused(NotConfigured),
      state.queues == 0,
      invariant,
    })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatchers.scala:342-354
  run aNullMailboxAndAnObjectDifferTest = init
    .then(bootWith({ ...DOUBLED, mailbox: ExplicitNull }, { ...DOUBLED, mailbox: ObjectValue }))
    .then(take(afterCreate(state, First))).then(take(afterCreate(state, Second)))
    .expect(state.first == Running({ doubles: false, routees: 1 }) and state.second == Refused(WrongType) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/Balancing.scala:129-136
  run aWildcardNamesNoMailboxTest = init
    .then(bootWith({ ...DOUBLED, place: Wildcard }, { ...DOUBLED, mailbox: Unknown, place: Wildcard }))
    .then(take(afterCreate(state, First))).then(take(afterCreate(state, Second)))
    .then(take(afterAsk(state, First)))
    .expect(state.answers == 1 and state.queues == 0 and routeesOf(state.second) == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/Balancing.scala:119-136
  run aDottedNameFindsNoSectionTest = init
    .then(bootWith({ ...DOUBLED, place: Dotted, instances: 2 }, DOUBLED))
    .then(take(afterCreate(state, First))).then(take(afterCreate(state, Second)))
    .expect(state.first == Running({ doubles: false, routees: 2 }) and state.queues == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatchers.scala:342-343
  run theKeysOfThePathNameTheMailboxTest = init
    .then(bootWith({ ...DOUBLED, spelling: QuotedSection }, { ...DOUBLED, spelling: OneQuotedKey }))
    .then(take(afterCreate(state, First))).then(take(afterCreate(state, Second)))
    .expect(isDoubling(state.first) and not(isDoubling(state.second)) and state.queues == 1 and invariant)

  // fraktor-added: `mutantMailboxIsIgnored` breaks the contract.
  run mutantMailboxIsIgnoredTest = init.then(bootWith(DOUBLED, DOUBLED))
    .then(mutantMailboxIsIgnored).expect(not(theNamedMailboxIsShared) and not(invariant))

  // fraktor-added: `mutantQueuePerRoutee` breaks the contract.
  run mutantQueuePerRouteeTest = init
    .then(bootWith({ ...DOUBLED, instances: 2 }, { ...DOUBLED, instances: 2 }))
    .then(mutantQueuePerRoutee).expect(not(eachPoolHasOneQueue) and not(invariant))

  // fraktor-added: `mutantWildcardNamesTheMailbox` breaks the contract.
  run mutantWildcardNamesTheMailboxTest = init
    .then(bootWith({ ...DOUBLED, place: Wildcard }, { ...DOUBLED, place: Wildcard }))
    .then(mutantWildcardNamesTheMailbox).expect(not(theNamedMailboxIsShared) and not(invariant))

  // fraktor-added: `mutantSingleConsumerIsShared` breaks the contract.
  run mutantSingleConsumerIsSharedTest = init
    .then(bootWith({ ...DOUBLED, mailbox: SingleConsumer }, { ...DOUBLED, mailbox: SingleConsumer }))
    .then(mutantSingleConsumerIsShared).expect(not(theNamedMailboxIsShared) and not(invariant))

  // fraktor-added: `mutantUnknownCountsAsNone` breaks the contract.
  run mutantUnknownCountsAsNoneTest = init
    .then(bootWith({ ...DOUBLED, mailbox: Unknown }, { ...DOUBLED, mailbox: Unknown }))
    .then(mutantUnknownCountsAsNone).expect(not(theNamedMailboxIsShared) and not(invariant))

  // fraktor-added: `mutantWrongTypeCountsAsNone` breaks the contract.
  run mutantWrongTypeCountsAsNoneTest = init
    .then(bootWith({ ...DOUBLED, mailbox: ListValue }, { ...DOUBLED, mailbox: ObjectValue }))
    .then(mutantWrongTypeCountsAsNone).expect(not(theNamedMailboxIsShared) and not(invariant))

  // fraktor-added: `mutantQuotedPathIsAbsent` breaks the contract.
  run mutantQuotedPathIsAbsentTest = init
    .then(bootWith({ ...DOUBLED, spelling: QuotedSection }, { ...DOUBLED, spelling: QuotedSection }))
    .then(mutantQuotedPathIsAbsent).expect(not(theNamedMailboxIsShared) and not(invariant))

  // fraktor-added: `mutantQuotedDotSeparates` breaks the contract.
  run mutantQuotedDotSeparatesTest = init
    .then(bootWith({ ...DOUBLED, spelling: OneQuotedKey }, { ...DOUBLED, spelling: OneQuotedKey }))
    .then(mutantQuotedDotSeparates).expect(not(theNamedMailboxIsShared) and not(invariant))

  // fraktor-added: `mutantDottedNameFindsItsSection` breaks the contract.
  run mutantDottedNameFindsItsSectionTest = init
    .then(bootWith({ ...DOUBLED, place: Dotted }, { ...DOUBLED, place: Dotted }))
    .then(mutantDottedNameFindsItsSection).expect(not(theNamedMailboxIsShared) and not(invariant))
}
