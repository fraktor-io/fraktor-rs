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
  pure val EMPTY_SLOT: Slot = {
    flight: Idle, waiters: 0, name: 0, server: 0, first: NotAsked, second: NotAsked,
    outcome: NoResult, kept: false, sent: false, told: 0,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:94
  type Key = RelativeV4 | DottedBoth | DottedSrv

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:439-452
  type Reply = NotAsked | Pending | Found | Empty | Failed

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:94
  type Flight = Idle | Asking

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:135-150
  type Outcome = NoResult | Records | NoRecords | ResolveFailed

  // fraktor-added: the questions sent are those of the current attempt. A cached answer and a notice
  // share the same name and records, since a cache hit never starts a new attempt. Keeping these fields
  // once avoids nested choices over copies of the attempt, the notice and the cache entry in Apalache.
  type Slot = {
    flight: Flight, waiters: int, name: int, server: int, first: Reply, second: Reply,
    outcome: Outcome, kept: bool, sent: bool, told: int,
  }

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
  pure def asking(key: Key, name: int, server: int, waiters: int): Slot = {
    ...EMPTY_SLOT, flight: Asking, waiters: waiters, name: name, server: server, sent: true,
    first: Pending, second: if (key == DottedBoth) Pending else NotAsked,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:138-143
  pure def keeps(policies: Policies, outcome: Outcome): bool =
    (outcome == Records and policies.keepsRecords) or (outcome == NoRecords and policies.keepsEmpty)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:135-150
  pure def ended(slot: Slot, outcome: Outcome, keep: bool): Slot = {
    ...slot, flight: Idle, waiters: 0, server: 0, outcome: outcome, kept: keep, sent: false, told: slot.waiters,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:398-401
  pure def afterFailure(slot: Slot, key: Key): Slot =
    if (slot.server < LAST_SERVER) asking(key, 0, slot.server + 1, slot.waiters)
    else { ...EMPTY_SLOT, outcome: ResolveFailed, told: slot.waiters }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:382-388
  pure def afterAnswer(slot: Slot, key: Key, policies: Policies): Slot =
    if (slot.first == Found or slot.second == Found) ended(slot, Records, policies.keepsRecords)
    else if (slot.name < LAST_NAME) asking(key, slot.name + 1, slot.server, slot.waiters)
    else ended(slot, NoRecords, policies.keepsEmpty)

  // fraktor-added: a question that has an answer or was not part of the attempt.
  pure def isSettled(reply: Reply): bool = reply != Pending and reply != Failed

  // fraktor-added: forgets only the observations of the previous step.
  pure def quiet(slot: Slot): Slot =
    if (slot.flight == Idle and not(slot.kept)) EMPTY_SLOT else { ...slot, sent: false, told: 0 }

  // fraktor-added: forgets what the step before showed.
  pure def quietState(s: State): State = {
    ...s, relativeV4: quiet(s.relativeV4), dottedBoth: quiet(s.dottedBoth),
    dottedSrv: quiet(s.dottedSrv), atOnce: NothingAtOnce,
  }

  // fraktor-added: read the selected key for the guards. Each transition below only reads its own slot.
  pure def slotOf(s: State, key: Key): Slot = match key {
    | RelativeV4 => s.relativeV4
    | DottedBoth => s.dottedBoth
    | DottedSrv => s.dottedSrv
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:99-133
  pure def resolvedSlot(slot: Slot, key: Key): Slot =
    if (slot.kept) { ...slot, sent: false, told: 1 }
    else if (slot.flight == Idle) asking(key, 0, 0, 1)
    else { ...slot, sent: false, told: 0, waiters: slot.waiters + 1 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:99-133
  pure def withResolve(s: State, key: Key): State = {
    ...s, atOnce: NothingAtOnce,
    relativeV4: if (key == RelativeV4) resolvedSlot(s.relativeV4, RelativeV4) else quiet(s.relativeV4),
    dottedBoth: if (key == DottedBoth) resolvedSlot(s.dottedBoth, DottedBoth) else quiet(s.dottedBoth),
    dottedSrv: if (key == DottedSrv) resolvedSlot(s.dottedSrv, DottedSrv) else quiet(s.dottedSrv),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:448-452
  pure def afterReply(slot: Slot, key: Key, policies: Policies): Slot =
    if (slot.first == Pending) slot
    else if (slot.first == Failed or slot.second == Failed) afterFailure(slot, key)
    else if (slot.second == Pending) slot
    else afterAnswer(slot, key, policies)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:371-375
  pure def repliedSlot(slot: Slot, key: Key, policies: Policies, isFirst: bool, reply: Reply): Slot = {
    pure val updated = {
      ...slot, sent: false, told: 0,
      first: if (isFirst) reply else slot.first,
      second: if (isFirst) slot.second else reply,
    }
    afterReply(updated, key, policies)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:371-375
  pure def withReply(s: State, key: Key, isFirst: bool, reply: Reply): State = {
    ...s, atOnce: NothingAtOnce,
    relativeV4: if (key == RelativeV4) repliedSlot(s.relativeV4, RelativeV4, s.policies, isFirst, reply) else quiet(s.relativeV4),
    dottedBoth: if (key == DottedBoth) repliedSlot(s.dottedBoth, DottedBoth, s.policies, isFirst, reply) else quiet(s.dottedBoth),
    dottedSrv: if (key == DottedSrv) repliedSlot(s.dottedSrv, DottedSrv, s.policies, isFirst, reply) else quiet(s.dottedSrv),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:390-402
  // Every active attempt has a pending question (isUndecided). All pending questions expire together.
  pure def timedOutSlot(slot: Slot, key: Key): Slot =
    if (slot.flight == Asking) afterFailure(slot, key) else quiet(slot)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolverSpec.scala:84-97
  pure def withTimeout(s: State): State = {
    ...s, atOnce: NothingAtOnce,
    relativeV4: timedOutSlot(s.relativeV4, RelativeV4),
    dottedBoth: timedOutSlot(s.dottedBoth, DottedBoth),
    dottedSrv: timedOutSlot(s.dottedSrv, DottedSrv),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:161-175
  // A component outside the four decimal fields of one to three digits does not match the pattern.
  pure def v4Field(digits: int, decimal: bool): bool = decimal and 1 <= digits and digits <= 3

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:104-119
  // A pattern match may include a final line terminator that the address decoder cannot consume.
  pure def v4Literal(whole: bool, largest: int): Immediate =
    if (whole and largest <= 255) Literal else MalformedLiteral

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:104-119
  // After a percent sign the pattern requires a nonempty zone. A numeric scope fits a signed Int.
  pure def scopedLiteral(whole: bool, mapped: bool, decimal: bool, number: int): Immediate =
    if (not(whole) or mapped) MalformedLiteral
    else if (decimal and 0 <= number and number <= 2147483647) NumericZone
    else NamedZone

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
  pure def waits(s: State, key: Key, isFirst: bool): bool = {
    pure val slot = slotOf(s, key)
    slot.flight == Asking and (if (isFirst) slot.first else slot.second) == Pending
  }

  // fraktor-added: whether one more asker keeps the model finite.
  pure def takesAsker(s: State, key: Key): bool = slotOf(s, key).waiters < MAX_WAITERS

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:138-143
  pure def keptByPolicy(slot: Slot, policies: Policies): bool =
    not(slot.kept) or keeps(policies, slot.outcome)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:448-452
  pure def isUndecided(slot: Slot): bool = or {
    slot.flight == Idle, slot.first == Pending, isSettled(slot.first) and slot.second == Pending,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:382-402
  pure def isWithinPlan(slot: Slot): bool = slot.flight == Idle or and {
    0 <= slot.name and slot.name <= LAST_NAME,
    0 <= slot.server and slot.server <= LAST_SERVER,
    slot.waiters > 0 and slot.waiters <= MAX_WAITERS,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:145-150
  pure def toldOnlyAtTheEnd(slot: Slot): bool =
    slot.told == 0 or (slot.told > 0 and slot.flight == Idle and not(slot.sent) and slot.outcome != NoResult)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:384
  pure def emptyOnlyForLastName(slot: Slot): bool = or {
    slot.told == 0,
    slot.outcome == NoRecords and slot.name == LAST_NAME,
    slot.outcome == Records and (slot.first == Found or slot.second == Found),
    slot.outcome == ResolveFailed,
  }

  // fraktor-added: the questions observed by a client, including the name and both families.
  pure def sent(slot: Slot): (bool, int, int, bool, bool) =
    (slot.sent, slot.name, slot.server, slot.first == Pending, slot.second == Pending)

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
      state' = withReply(state, key, isFirst, if (found) Found else Empty),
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
    pure val moved = asking(DottedSrv, 0, 1, 1)
    state' = { ...before, dottedSrv: moved }
  }

  // fraktor-added: negative control, a failure leaves the key in flight.
  action mutantFailureKeepsKeyInFlight: bool = {
    pure val asked = initial.withResolve(RelativeV4)
    pure val second = asked.withReply(RelativeV4, true, Failed)
    pure val over = second.withReply(RelativeV4, true, Failed)
    state' = withResolve({ ...over, relativeV4: second.relativeV4 }, RelativeV4)
  }

  // fraktor-added: negative control, a failed first question waits for the second one.
  action mutantFirstFailureWaits: bool = {
    pure val asked = initial.withResolve(DottedBoth)
    pure val before = quietState(asked)
    state' = { ...before, dottedBoth: { ...before.dottedBoth, first: Failed } }
  }

  // fraktor-added: negative control, a failed second question does not wait for the first one.
  action mutantSecondFailureDecides: bool = {
    pure val asked = initial.withResolve(DottedBoth)
    pure val before = quietState(asked)
    pure val moved = asking(DottedBoth, 0, 1, 1)
    state' = { ...before, dottedBoth: moved }
  }

  // fraktor-added: negative control, the next server is asked for the name that the last one failed for.
  action mutantFailureKeepsName: bool = {
    pure val asked = initial.withResolve(RelativeV4)
    pure val second = asked.withReply(RelativeV4, true, Empty)
    pure val before = quietState(second)
    pure val moved = asking(RelativeV4, 1, 1, 1)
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
    pure val second = asked.withReply(DottedSrv, true, Empty)
    pure val over = second.withReply(DottedSrv, true, Empty)
    state' = withResolve({ ...over, dottedSrv: { ...over.dottedSrv, kept: true } }, DottedSrv)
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
    .expect(sent(state.dottedSrv) == (true, 0, 0, true, false) and invariant)
    .then(state' = state.withReply(DottedSrv, true, Found))
    .expect(state.dottedSrv == { ...EMPTY_SLOT, outcome: Records, first: Found, kept: true, told: 1 })
    .then(state' = state.withResolve(DottedSrv))
    .expect(not(state.dottedSrv.sent) and state.dottedSrv.told == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolverSpec.scala:68-82
  run failureMovesToTheNextServerTest = init
    .then(state' = initial.withResolve(RelativeV4).withReply(RelativeV4, true, Empty))
    .expect(sent(state.relativeV4) == (true, 1, 0, true, false) and invariant)
    .then(state' = state.withReply(RelativeV4, true, Failed))
    .expect(sent(state.relativeV4) == (true, 0, 1, true, false) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolverSpec.scala:135-140
  run everyServerTimesOutTest = init
    .then(state' = initial.withResolve(DottedBoth).withTimeout())
    .expect(sent(state.dottedBoth) == (true, 0, 1, true, true) and invariant)
    .then(timeout)
    .expect(state.dottedBoth.outcome == ResolveFailed and state.dottedBoth.told == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolverSpec.scala:428-448
  run askersShareOneResolutionTest = init
    .then(state' = initial.withResolve(DottedSrv).withResolve(DottedSrv))
    .expect(not(state.dottedSrv.sent) and invariant)
    .then(state' = state.withReply(DottedSrv, true, Found))
    .expect(state.dottedSrv == { ...EMPTY_SLOT, outcome: Records, first: Found, kept: true, told: 2 })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolverSpec.scala:170-192
  run literalsNeedNoQuestionTest = init
    .then(state' = initial.withAtOnce(scopedLiteral(true, false, true, 3)))
    .expect(state == { ...initial, atOnce: AddressOf(NumericZone) } and invariant)
    .then(state' = state.withAtOnce(scopedLiteral(true, false, false, 0)))
    .expect(state == { ...initial, atOnce: FailureOf(NamedZone) } and invariant)
    .then(state' = state.withAtOnce(v4Literal(true, 256)))
    .expect(state == { ...initial, atOnce: UnknownHost(MalformedLiteral) } and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:161-175
  run literalBoundariesTest = init.expect(and {
    not(v4Field(0, true)), v4Field(1, true), v4Field(3, true), not(v4Field(4, true)), not(v4Field(1, false)),
    v4Literal(true, 255) == Literal, v4Literal(false, 0) == MalformedLiteral,
    scopedLiteral(true, false, true, 2147483647) == NumericZone,
    scopedLiteral(true, false, true, 2147483648) == NamedZone,
    scopedLiteral(true, true, true, 1) == MalformedLiteral,
    scopedLiteral(false, false, false, 0) == MalformedLiteral,
  })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala:382-402
  run timeoutAdvancesEveryPendingKeyTest = init
    .then(state' = initial.withResolve(DottedBoth).withResolve(RelativeV4).withResolve(DottedSrv))
    .then(state' = state.withReply(DottedBoth, false, Found).withReply(DottedSrv, true, Found))
    .then(timeout)
    .expect(and {
      sent(state.dottedBoth) == (true, 0, 1, true, true),
      sent(state.relativeV4) == (true, 0, 1, true, false),
      state.dottedSrv.kept, state.dottedSrv.told == 0, not(state.dottedSrv.sent), invariant,
    })

  // fraktor-added: the negative control sends a question that Pekko does not send.
  run mutantEmptyAnswerFailsOverTest = init.then(mutantEmptyAnswerFailsOver)
    .expect(sent(state.dottedSrv) != sent(initial.withResolve(DottedSrv).withReply(DottedSrv, true, Empty).dottedSrv))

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
    .expect(sent(state.relativeV4) != (true, 0, 1, true, false))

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
