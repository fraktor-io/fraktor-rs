// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// Which questions `AsyncDnsResolver` sends to which DNS client, and what its askers get.
//
// There are two DNS clients and one search domain, and `ndots` is 1. So each name is asked for in two
// spellings: a name with a dot first as it was given, a name without a dot first with the search domain.
// The model names a spelling by its place in that order.
//
// After each step the state shows for every key the questions that the step sent and the reply that the
// askers got. The clock moves by the whole resolve timeout or not at all, so a timeout ends every question
// that waits. How long an answer is kept is the subject of `simple_dns_cache_contract.qnt`. Here a policy
// keeps an answer for good or not at all.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:59-459
// spec: actor-tests/src/test/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolverSpec.scala:57-490
// Differences: a literal IPv6 address whose zone is the name of a network interface.
//
// CAUTION (2026-12-30, #3715): Pekko looks the zone of `fe80::1%lo0` up among the network interfaces of the
// host and answers with that address. This kernel has no access to them, so the resolution fails with
// `ResolveFailed`. A zone that is a number is kept, as in Pekko. Recorded in
// `docs/pekko-differences/3715-dns-named-ipv6-zone.yaml`.
module dns_resolution_contract {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolverSpec.scala:51
  pure val LAST_SERVER = 1

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:350-364
  pure val LAST_NAME = 1

  // fraktor-added: bound of the askers that wait for one key.
  pure val MAX_WAITERS = 2

  // fraktor-added: a key that nobody asked for.
  pure val EMPTY_SLOT: Slot = { flight: Idle, kept: Nothing, sent: NotSent, told: NobodyTold }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:94
  type Key = RelativeV4 | DottedBoth | DottedSrv

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:439-452
  type Reply = NotAsked | Pending | Answered(bool) | Failed

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:377-381
  type Attempt = { name: int, server: int, first: Reply, second: Reply }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:94
  type Flight = Idle | Asking({ attempt: Attempt, waiters: int })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:135-150
  type Outcome = Records({ name: int, first: bool, second: bool }) | NoRecords(int) | ResolveFailed

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:100-103
  type Memory = Nothing | Kept(Outcome)

  // fraktor-added: what one step showed for a key. An attempt sends all its questions at once.
  type Questions = NotSent | Sent({ name: int, server: int, first: bool, second: bool })

  // fraktor-added: the reply of one step and the number of askers that got it.
  type Notice = NobodyTold | Told({ outcome: Outcome, askers: int })

  // fraktor-added: everything about one key.
  type Slot = { flight: Flight, kept: Memory, sent: Questions, told: Notice }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:61-76
  type Immediate = Localhost | Literal | NumericZone | NamedZone | MalformedLiteral

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:104-119
  type AtOnce = NothingAtOnce | AddressOf(Immediate) | FailureOf(Immediate) | UnknownHost(Immediate)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:82-83
  type Policies = { keepsRecords: bool, keepsEmpty: bool }

  // fraktor-added: one slot for each key, the names that need no question, and the policies.
  type State = {
    relativeV4: Slot,
    dottedBoth: Slot,
    dottedSrv: Slot,
    atOnce: AtOnce,
    policies: Policies,
  }

  // fraktor-added: the one state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:94
  pure def initialWith(policies: Policies): State = {
    relativeV4: EMPTY_SLOT,
    dottedBoth: EMPTY_SLOT,
    dottedSrv: EMPTY_SLOT,
    atOnce: NothingAtOnce,
    policies: policies,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolverSpec.scala:44-45
  pure val initial: State = initialWith({ keepsRecords: true, keepsEmpty: false })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:437-458
  pure def attemptOf(key: Key, name: int, server: int): Attempt = {
    name: name,
    server: server,
    first: Pending,
    second: if (key == DottedBoth) Pending else NotAsked,
  }

  // fraktor-added: the questions of an attempt as the DNS client gets them.
  pure def sentBy(attempt: Attempt): Questions = Sent({
    name: attempt.name,
    server: attempt.server,
    first: attempt.first == Pending,
    second: attempt.second == Pending,
  })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:406-421
  pure def asking(slot: Slot, attempt: Attempt, waiters: int): Slot = {
    ...slot,
    flight: Asking({ attempt: attempt, waiters: waiters }),
    sent: sentBy(attempt),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:138-143
  pure def keeps(policies: Policies, outcome: Outcome): bool = match outcome {
    | Records(_) => policies.keepsRecords
    | NoRecords(_) => policies.keepsEmpty
    | ResolveFailed => false
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:135-150
  pure def ended(slot: Slot, policies: Policies, outcome: Outcome, waiters: int): Slot = {
    ...slot,
    flight: Idle,
    kept: if (keeps(policies, outcome)) Kept(outcome) else slot.kept,
    told: Told({ outcome: outcome, askers: waiters }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:398-401
  pure def afterFailure(slot: Slot, key: Key, attempt: Attempt, waiters: int): Slot =
    if (attempt.server < LAST_SERVER) asking(slot, attemptOf(key, 0, attempt.server + 1), waiters)
    else {
      ...slot,
      flight: Idle,
      told: Told({ outcome: ResolveFailed, askers: waiters }),
    }

  // fraktor-added: whether a reply has records.
  pure def hasRecords(reply: Reply): bool = reply == Answered(true)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:382-388
  pure def afterAnswer(slot: Slot, key: Key, policies: Policies, attempt: Attempt, waiters: int): Slot = {
    pure val first = hasRecords(attempt.first)
    pure val second = hasRecords(attempt.second)
    if (first or second) ended(slot, policies, Records({ name: attempt.name, first: first, second: second }), waiters)
    else if (attempt.name < LAST_NAME) asking(slot, attemptOf(key, attempt.name + 1, attempt.server), waiters)
    else ended(slot, policies, NoRecords(attempt.name), waiters)
  }

  // fraktor-added: whether a question was answered or was not part of the attempt.
  pure def isSettled(reply: Reply): bool = match reply {
    | NotAsked => true
    | Answered(_) => true
    | Pending => false
    | Failed => false
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:448-452
  pure def afterReply(slot: Slot, key: Key, policies: Policies, attempt: Attempt, waiters: int): Slot =
    if (attempt.first == Failed) afterFailure(slot, key, attempt, waiters)
    else if (not(isSettled(attempt.first))) {
      ...slot,
      flight: Asking({ attempt: attempt, waiters: waiters }),
    }
    else if (attempt.second == Failed) afterFailure(slot, key, attempt, waiters)
    else if (not(isSettled(attempt.second))) {
      ...slot,
      flight: Asking({ attempt: attempt, waiters: waiters }),
    }
    else afterAnswer(slot, key, policies, attempt, waiters)

  // fraktor-added: forgets what the step before showed.
  pure def quiet(slot: Slot): Slot = { ...slot, sent: NotSent, told: NobodyTold }

  // fraktor-added: forgets what the step before showed.
  pure def quietState(s: State): State = {
    ...s,
    relativeV4: quiet(s.relativeV4),
    dottedBoth: quiet(s.dottedBoth),
    dottedSrv: quiet(s.dottedSrv),
    atOnce: NothingAtOnce,
  }

  // fraktor-added: the slot of a key.
  pure def slotOf(s: State, key: Key): Slot = match key {
    | RelativeV4 => s.relativeV4
    | DottedBoth => s.dottedBoth
    | DottedSrv => s.dottedSrv
  }

  // fraktor-added: replaces the slot of a key.
  pure def withSlot(s: State, key: Key, slot: Slot): State = {
    ...s,
    relativeV4: if (key == RelativeV4) slot else s.relativeV4,
    dottedBoth: if (key == DottedBoth) slot else s.dottedBoth,
    dottedSrv: if (key == DottedSrv) slot else s.dottedSrv,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:99-133
  pure def resolvedSlot(slot: Slot, key: Key): Slot = match slot.kept {
    | Kept(outcome) => { ...slot, told: Told({ outcome: outcome, askers: 1 }) }
    | Nothing => match slot.flight {
        | Idle => asking(slot, attemptOf(key, 0, 0), 1)
        | Asking(flight) => { ...slot, flight: Asking({ ...flight, waiters: flight.waiters + 1 }) }
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:99-133
  pure def withResolve(s: State, key: Key): State = {
    pure val before = quietState(s)
    withSlot(before, key, resolvedSlot(slotOf(before, key), key))
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:371-375
  pure def repliedSlot(slot: Slot, key: Key, policies: Policies, isFirst: bool, reply: Reply): Slot =
    match slot.flight {
      | Idle => slot
      | Asking(flight) => {
          pure val attempt = {
            ...flight.attempt,
            first: if (isFirst) reply else flight.attempt.first,
            second: if (isFirst) flight.attempt.second else reply,
          }
          afterReply(slot, key, policies, attempt, flight.waiters)
      }
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:371-375
  pure def withReply(s: State, key: Key, isFirst: bool, reply: Reply): State = {
    pure val before = quietState(s)
    withSlot(before, key, repliedSlot(slotOf(before, key), key, s.policies, isFirst, reply))
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:390-402
  pure def timedOutSlot(slot: Slot, key: Key, policies: Policies): Slot = match slot.flight {
    | Idle => slot
    | Asking(flight) => {
        pure val attempt = {
          ...flight.attempt,
          first: if (flight.attempt.first == Pending) Failed else flight.attempt.first,
          second: if (flight.attempt.second == Pending) Failed else flight.attempt.second,
        }
        afterReply(slot, key, policies, attempt, flight.waiters)
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolverSpec.scala:84-97
  pure def withTimeout(s: State): State = {
    pure val before = quietState(s)
    {
      ...before,
      relativeV4: timedOutSlot(before.relativeV4, RelativeV4, s.policies),
      dottedBoth: timedOutSlot(before.dottedBoth, DottedBoth, s.policies),
      dottedSrv: timedOutSlot(before.dottedSrv, DottedSrv, s.policies),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:104-119
  pure def repliedAtOnce(name: Immediate): AtOnce = match name {
    | Localhost => AddressOf(name)
    | Literal => AddressOf(name)
    | NumericZone => AddressOf(name)
    | NamedZone => FailureOf(name)
    | MalformedLiteral => UnknownHost(name)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:104-119
  pure def withAtOnce(s: State, name: Immediate): State = { ...quietState(s), atOnce: repliedAtOnce(name) }

  // fraktor-added: whether the question of a key waits for a reply.
  pure def waits(s: State, key: Key, isFirst: bool): bool = match slotOf(s, key).flight {
    | Idle => false
    | Asking(flight) => (if (isFirst) flight.attempt.first else flight.attempt.second) == Pending
  }

  // fraktor-added: whether one more asker keeps the model finite.
  pure def takesAsker(s: State, key: Key): bool = match slotOf(s, key).flight {
    | Idle => true
    | Asking(flight) => flight.waiters < MAX_WAITERS
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:138-143
  pure def keptByPolicy(slot: Slot, policies: Policies): bool = match slot.kept {
    | Nothing => true
    | Kept(outcome) => keeps(policies, outcome)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:448-452
  pure def isUndecided(slot: Slot): bool = match slot.flight {
    | Idle => true
    | Asking(flight) => or {
        flight.attempt.first == Pending,
        isSettled(flight.attempt.first) and flight.attempt.second == Pending,
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:382-402
  pure def isWithinPlan(slot: Slot): bool = match slot.flight {
    | Idle => true
    | Asking(flight) => and {
        0 <= flight.attempt.name and flight.attempt.name <= LAST_NAME,
        0 <= flight.attempt.server and flight.attempt.server <= LAST_SERVER,
        flight.waiters > 0,
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:145-150
  pure def toldOnlyAtTheEnd(slot: Slot): bool = match slot.told {
    | NobodyTold => true
    | Told(_) => slot.flight == Idle and slot.sent == NotSent
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:384
  pure def emptyOnlyForLastName(slot: Slot): bool = match slot.told {
    | NobodyTold => true
    | Told(told) => match told.outcome {
        | NoRecords(name) => name == LAST_NAME
        | Records(found) => found.first or found.second
        | ResolveFailed => true
    }
  }

  // fraktor-added: the rules for one key.
  pure def slotIsSound(slot: Slot, policies: Policies): bool = and {
    keptByPolicy(slot, policies),
    isUndecided(slot),
    isWithinPlan(slot),
    toldOnlyAtTheEnd(slot),
    emptyOnlyForLastName(slot),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:94
  action init: bool = {
    nondet keepsRecords = Set(true, false).oneOf()
    nondet keepsEmpty = Set(true, false).oneOf()
    state' = initialWith({ keepsRecords: keepsRecords, keepsEmpty: keepsEmpty })
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:99-133
  action resolve: bool = {
    nondet key = Set(RelativeV4, DottedBoth, DottedSrv).oneOf()
    all {
      takesAsker(state, key),
      state' = withResolve(state, key),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:104-119
  action resolveAtOnce: bool = {
    nondet name = Set(Localhost, Literal, NumericZone, NamedZone, MalformedLiteral).oneOf()
    state' = withAtOnce(state, name)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:371-388
  action answer: bool = {
    nondet key = Set(RelativeV4, DottedBoth, DottedSrv).oneOf()
    nondet isFirst = Set(true, false).oneOf()
    nondet found = Set(true, false).oneOf()
    all {
      waits(state, key, isFirst),
      state' = withReply(state, key, isFirst, Answered(found)),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:390-402
  action failure: bool = {
    nondet key = Set(RelativeV4, DottedBoth, DottedSrv).oneOf()
    nondet isFirst = Set(true, false).oneOf()
    all {
      waits(state, key, isFirst),
      state' = withReply(state, key, isFirst, Failed),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolverSpec.scala:84-97
  action timeout: bool = state' = withTimeout(state)

  // fraktor-added: next-state relation of the model.
  action step: bool = any { resolve, resolveAtOnce, answer, failure, timeout }

  // fraktor-added: negative control, an empty answer goes to the next server.
  action mutantEmptyAnswerFailsOver: bool = {
    pure val asked = initial.withResolve(DottedSrv)
    pure val before = quietState(asked)
    pure val moved = asking(before.dottedSrv, attemptOf(DottedSrv, 0, 1), 1)
    state' = { ...before, dottedSrv: moved }
  }

  // fraktor-added: negative control, a failure leaves the key in flight.
  action mutantFailureKeepsKeyInFlight: bool = {
    pure val asked = initial.withResolve(RelativeV4)
    pure val second = asked.withReply(RelativeV4, true, Failed)
    pure val over = second.withReply(RelativeV4, true, Failed)
    state' = withResolve({ ...over, relativeV4: { ...over.relativeV4, flight: second.relativeV4.flight } }, RelativeV4)
  }

  // fraktor-added: negative control, a failed first question waits for the second one.
  action mutantFirstFailureWaits: bool = {
    pure val asked = initial.withResolve(DottedBoth)
    pure val before = quietState(asked)
    pure val attempt = { ...attemptOf(DottedBoth, 0, 0), first: Failed }
    pure val stuck = { ...before.dottedBoth, flight: Asking({ attempt: attempt, waiters: 1 }) }
    state' = { ...before, dottedBoth: stuck }
  }

  // fraktor-added: negative control, a failed second question does not wait for the first one.
  action mutantSecondFailureDecides: bool = {
    pure val asked = initial.withResolve(DottedBoth)
    pure val before = quietState(asked)
    pure val moved = asking(before.dottedBoth, attemptOf(DottedBoth, 0, 1), 1)
    state' = { ...before, dottedBoth: moved }
  }

  // fraktor-added: negative control, the next server is asked for the name that the last one failed for.
  action mutantFailureKeepsName: bool = {
    pure val asked = initial.withResolve(RelativeV4)
    pure val second = asked.withReply(RelativeV4, true, Answered(false))
    pure val before = quietState(second)
    pure val moved = asking(before.relativeV4, attemptOf(RelativeV4, 1, 1), 1)
    state' = { ...before, relativeV4: moved }
  }

  // fraktor-added: negative control, a second asker sends questions of its own.
  action mutantSecondAskerAsksAgain: bool = {
    pure val asked = initial.withResolve(DottedSrv)
    pure val joined = asked.withResolve(DottedSrv)
    state' = { ...joined, dottedSrv: { ...joined.dottedSrv, sent: asked.dottedSrv.sent } }
  }

  // fraktor-added: negative control, an empty answer is kept although the policy is never.
  action mutantNeverIsKept: bool = {
    pure val asked = initial.withResolve(DottedSrv)
    pure val second = asked.withReply(DottedSrv, true, Answered(false))
    pure val over = second.withReply(DottedSrv, true, Answered(false))
    state' = withResolve({ ...over, dottedSrv: { ...over.dottedSrv, kept: Kept(NoRecords(1)) } }, DottedSrv)
  }

  // fraktor-added: negative control, a zone that is a name is dropped from the address.
  action mutantNamedZoneIsDropped: bool = state' = { ...quietState(initial), atOnce: AddressOf(NamedZone) }

  // fraktor-added: negative control, a literal that is no address fails like a name that is not resolved.
  action mutantMalformedLiteralFails: bool = state' = { ...quietState(initial), atOnce: FailureOf(MalformedLiteral) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:98-150
  val invariant: bool = and {
    slotIsSound(state.relativeV4, state.policies),
    slotIsSound(state.dottedBoth, state.policies),
    slotIsSound(state.dottedSrv, state.policies),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolverSpec.scala:57-66
  run clientsAreAskedInOrderTest = init
    .then(state' = initial.withResolve(DottedSrv))
    .expect(state.dottedSrv.sent == Sent({ name: 0, server: 0, first: true, second: false }) and invariant)
    .then(state' = state.withReply(DottedSrv, true, Answered(true)))
    .expect(state.dottedSrv.told == Told({ outcome: Records({ name: 0, first: true, second: false }), askers: 1 }))
    .then(state' = state.withResolve(DottedSrv))
    .expect(state.dottedSrv.sent == NotSent and state.dottedSrv.told != NobodyTold and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolverSpec.scala:68-82
  run failureMovesToTheNextServerTest = init
    .then(state' = initial.withResolve(RelativeV4).withReply(RelativeV4, true, Answered(false)))
    .expect(state.relativeV4.sent == Sent({ name: 1, server: 0, first: true, second: false }) and invariant)
    .then(state' = state.withReply(RelativeV4, true, Failed))
    .expect(state.relativeV4.sent == Sent({ name: 0, server: 1, first: true, second: false }) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolverSpec.scala:135-140
  run everyServerTimesOutTest = init
    .then(state' = initial.withResolve(DottedBoth).withTimeout())
    .expect(state.dottedBoth.sent == Sent({ name: 0, server: 1, first: true, second: true }) and invariant)
    .then(timeout)
    .expect(state.dottedBoth.told == Told({ outcome: ResolveFailed, askers: 1 }) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolverSpec.scala:428-448
  run askersShareOneResolutionTest = init
    .then(state' = initial.withResolve(DottedSrv).withResolve(DottedSrv))
    .expect(state.dottedSrv.sent == NotSent and invariant)
    .then(state' = state.withReply(DottedSrv, true, Answered(true)))
    .expect(state.dottedSrv.told == Told({ outcome: Records({ name: 0, first: true, second: false }), askers: 2 }))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolverSpec.scala:170-192
  run literalsNeedNoQuestionTest = init
    .then(state' = initial.withAtOnce(NumericZone))
    .expect(state == { ...initial, atOnce: AddressOf(NumericZone) } and invariant)
    .then(state' = state.withAtOnce(NamedZone))
    .expect(state == { ...initial, atOnce: FailureOf(NamedZone) } and invariant)
    .then(state' = state.withAtOnce(MalformedLiteral))
    .expect(state == { ...initial, atOnce: UnknownHost(MalformedLiteral) } and invariant)

  // fraktor-added: the negative control sends a question that Pekko does not send.
  run mutantEmptyAnswerFailsOverTest = init.then(mutantEmptyAnswerFailsOver)
    .expect(state.dottedSrv.sent != initial.withResolve(DottedSrv).withReply(DottedSrv, true, Answered(false)).dottedSrv.sent)

  // fraktor-added: the negative control sends no question for the key.
  run mutantFailureKeepsKeyInFlightTest = init.then(mutantFailureKeepsKeyInFlight)
    .expect(state.relativeV4.sent != initial.withResolve(RelativeV4).relativeV4.sent)

  // fraktor-added: the negative control breaks the invariant.
  run mutantFirstFailureWaitsTest = init.then(mutantFirstFailureWaits).expect(not(invariant))

  // fraktor-added: the negative control sends a question that Pekko does not send.
  run mutantSecondFailureDecidesTest = init.then(mutantSecondFailureDecides)
    .expect(state.dottedBoth.sent != initial.withResolve(DottedBoth).withReply(DottedBoth, false, Failed).dottedBoth.sent)

  // fraktor-added: the negative control asks for another name than Pekko.
  run mutantFailureKeepsNameTest = init.then(mutantFailureKeepsName)
    .expect(state.relativeV4.sent != Sent({ name: 0, server: 1, first: true, second: false }))

  // fraktor-added: the negative control sends a question that Pekko does not send.
  run mutantSecondAskerAsksAgainTest = init.then(mutantSecondAskerAsksAgain)
    .expect(state.dottedSrv.sent != initial.withResolve(DottedSrv).withResolve(DottedSrv).dottedSrv.sent)

  // fraktor-added: the negative control breaks the invariant.
  run mutantNeverIsKeptTest = init.then(mutantNeverIsKept).expect(not(invariant))

  // fraktor-added: the negative control answers a name that has to fail.
  run mutantNamedZoneIsDroppedTest = init.then(mutantNamedZoneIsDropped)
    .expect(state.atOnce != initial.withAtOnce(NamedZone).atOnce)

  // fraktor-added: the negative control gives the asker another failure than Pekko.
  run mutantMalformedLiteralFailsTest = init.then(mutantMalformedLiteralFails)
    .expect(state.atOnce != initial.withAtOnce(MalformedLiteral).atOnce)
}
