// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// Boundary between the work of a persistent actor on one command and the drops of the values in it
// (#4039): the command and its copies, the events or the state that it writes, what the store reads
// back, and the states that a write replaces.
//
// Pekko leaves such values to the garbage collector. Only the handler, the adapter and the store
// decide whether the actor fails. Rust drops the values on the thread of the actor or of the store,
// and a `Drop` of the user may panic. In a walk whose drops panic, every value does, from the start of
// the actor to the end of the system.
//
// Two panics at once abort the process, and a panic that leaves the run of a mailbox ends it. A panic
// that took the place of the failure of the store would give the supervisor the wrong cause. So each
// value drops by itself, and its panic stays inside.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:131-136, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:200-267, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:321-355, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/DurableStateStoreInteractions.scala:49-85, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/DurableStateBehaviorImpl.scala:127-179, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:296-301, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:536-700, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:843-867, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/StashManagement.scala:54-72, actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorAdapter.scala:93-101, actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:215-234
// spec: persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/state/scaladsl/DurableStateBehaviorSpec.scala:81-132, persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedBehaviorFailureSpec.scala:245-277
// Differences: a value may fail as it is dropped, which the garbage collector never does.
module handled_command_drop_rules {
  // fraktor-added: the two kinds of persistent actors.
  type Kind = EventSourced | StateSourced

  // fraktor-added: what becomes of the command. `OtherwiseWritten` is the other write of the kind: two
  // events at once, or the deletion of the state. `Recovered` is written, and the actor starts again
  // before the next command. The serializer fails in `Refused`, and the adapter in `Unadapted`. The event
  // handler fails in `Unapplied`. Four functions fail with what the store gets already made: the tagger in
  // `Untagged`, the manifest of the adapter in `Unnamed`, the clock in `Undated`, and the predicate for a
  // snapshot in `Unjudged`. The handler of the user owns the state that it gets, and guards it. The stash
  // has room for one command in the last three: `Overstashed` is stashed by the handler, and so is another
  // one like it, and during the write of `Crowded` and `Discarded` two commands arrive. The strategy of the
  // user discards what finds the stash full in `Discarded`, and fails the actor in the other two.
  type End =
    | Written
    | OtherwiseWritten
    | Recovered
    | Refused
    | Unadapted
    | Crashed
    | Unapplied
    | Untagged
    | Unnamed
    | Undated
    | Unjudged
    | Unhandled
    | Overstashed
    | Crowded
    | Discarded

  // fraktor-added: a command that is about to be sent, with whether the values panic as they are dropped.
  type Case = { kind: Kind, end: End, dropsPanic: bool }

  // fraktor-added: the failure that the parent hears of. `Crash` is the panic of a function of the user,
  // `Overflow` that of a full stash, and `Other` anything else, such as the panic of a drop.
  type Told = Nothing | Refusal | Crash | Overflow | Other

  // fraktor-added: what the command and the one behind it show outside.
  type Contract = {
    end: End,
    isOver: bool,
    told: Told,
    followers: int,
    commandsLeft: int,
    processRuns: bool,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:334-337
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:849-857
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedBehaviorFailureSpec.scala:268-277
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/StashManagement.scala:54-72
  pure def causeOf(end: End): Told = match end {
    | Refused => Refusal
    | Unadapted => Crash
    | Crashed => Crash
    | Unapplied => Crash
    | Untagged => Crash
    | Unnamed => Crash
    | Undated => Crash
    | Unjudged => Crash
    | Overstashed => Overflow
    | Crowded => Overflow
    | _ => Nothing
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorAdapter.scala:93-101
  // fraktor-added: the parent hears of the failure itself, and of no drop.
  pure def parentHearsOfFailure(c: Contract): bool = c.told == (if (c.isOver) causeOf(c.end) else Nothing)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/state/scaladsl/DurableStateBehaviorSpec.scala:115-132
  // fraktor-added: an actor that has not failed handles the next command.
  pure def nextCommandIsHandled(c: Contract): bool =
    c.followers == (if (c.isOver and causeOf(c.end) == Nothing) 1 else 0)

  // fraktor-added: nobody keeps a command behind its end.
  pure def noCommandStays(c: Contract): bool = c.isOver implies c.commandsLeft == 0

  // fraktor-added: the process outlives every drop.
  pure def processGoesOn(c: Contract): bool = c.processRuns

  // fraktor-added: all four rules together.
  pure def contractHolds(c: Contract): bool = and {
    parentHearsOfFailure(c),
    nextCommandIsHandled(c),
    noCommandStays(c),
    processGoesOn(c),
  }
}

module handled_command_drop_boundary {
  import handled_command_drop_rules.*

  // fraktor-added: the ends of an actor with events only. A state has no event handler, no tagger, no
  // manifest and no predicate for a snapshot.
  pure val ENDS_OF_EVENTS: Set[End] = Set(Unapplied, Untagged, Unnamed, Unjudged)

  // fraktor-added: the ends of both kinds.
  pure val ENDS_OF_BOTH: Set[End] = Set(
    Written,
    OtherwiseWritten,
    Recovered,
    Refused,
    Unadapted,
    Crashed,
    Undated,
    Unhandled,
    Overstashed,
    Crowded,
    Discarded
  )

  // fraktor-added: every kind with every end that it has, with quiet drops and with drops that panic.
  pure val CASES: Set[Case] =
    tuples(Set(EventSourced, StateSourced), ENDS_OF_BOTH.union(ENDS_OF_EVENTS), Set(false, true))
      .filter(((k, e, d)) => k == EventSourced or ENDS_OF_BOTH.contains(e))
      .map(((k, e, d)) => { kind: k, end: e, dropsPanic: d })

  // fraktor-added: the input that a replay gives to an actor of its own.
  type Action = Init | Handle(Case)

  // fraktor-added: an actor with one command, and what the system has shown of it. `commandsLeft` counts
  // the commands that somebody still keeps.
  type State = {
    end: End,
    isOver: bool,
    told: Told,
    followers: int,
    commandsLeft: int,
    processRuns: bool,
  }

  // fraktor-added: the single state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // fraktor-added: no command yet.
  pure val initial: State = {
    end: Written,
    isOver: false,
    told: Nothing,
    followers: 0,
    commandsLeft: 0,
    processRuns: true,
  }

  // fraktor-added: projects the state into the boundary contract.
  pure def view(s: State): Contract = {
    end: s.end,
    isOver: s.isOver,
    told: s.told,
    followers: s.followers,
    commandsLeft: s.commandsLeft,
    processRuns: s.processRuns,
  }

  // fraktor-added: the command and the ones behind it are sent to a new actor. A stash overflows with three.
  pure def sent(c: Case): State =
    { ...initial, end: c.end, commandsLeft: if (c.end.in(Set(Overstashed, Crowded, Discarded))) 3 else 2 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:215-234
  pure def failed(s: State, c: Case, cause: Told): State = { ...s, told: cause }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:131-136
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:296-301
  // fraktor-added: the handler decides about the command, or panics.
  pure def decided(s: State, c: Case): State = if (c.end == Crashed) failed(s, c, Crash) else s

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:200-213
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:536-592
  // fraktor-added: the adapter and the serializer see what the command writes. Either may fail.
  pure def written(s: State, c: Case): State = match c.end {
    | Unadapted => failed(s, c, Crash)
    | Refused => failed(s, c, Refusal)
    | _ => s
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:541-589
  // fraktor-added: a function of the user other than the adapter fails, before the store has anything.
  pure def prepared(s: State, c: Case): State =
    if (ENDS_OF_EVENTS.contains(c.end) or c.end == Undated) failed(s, c, Crash) else s

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/StashManagement.scala:54-72
  // fraktor-added: a command finds the stash full, and the strategy of the user fails the actor or discards
  // the command.
  pure def stashed(s: State, c: Case): State = match c.end {
    | Overstashed => failed(s, c, Overflow)
    | Crowded => failed(s, c, Overflow)
    | Discarded => { ...s, commandsLeft: s.commandsLeft - 1 }
    | _ => s
  }

  // fraktor-added: the values of the command go, and every command but the last one.
  pure def released(s: State, c: Case): State = { ...s, commandsLeft: 1 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:321-332
  // fraktor-added: the actor handles the next command. One that has failed leaves it to the dead letters.
  pure def followed(s: State, c: Case): State =
    { ...s, isOver: true, followers: if (s.told == Nothing) 1 else 0, commandsLeft: s.commandsLeft - 1 }

  // fraktor-added: everything that becomes of the commands.
  pure def handledAll(c: Case): State = {
    val behindHandler = decided(sent(c), c)
    val behindCallbacks = prepared(behindHandler, c)
    val behindStore = written(behindCallbacks, c)
    val behindStash = stashed(behindStore, c)
    val behindDrops = released(behindStash, c)
    followed(behindDrops, c)
  }

  // fraktor-added: no actor yet.
  action init: bool = all { state' = initial, lastAction' = Init }

  // fraktor-added: a new actor gets a command as `c` describes it, and another one behind it.
  action handle(c: Case): bool = all { state' = handledAll(c), lastAction' = Handle(c) }

  // fraktor-added: any of the commands.
  action handleAny: bool = {
    nondet sentCase = CASES.oneOf()
    handle(sentCase)
  }

  // fraktor-added: next-state relation of the model. Each step has an actor of its own.
  action step: bool = any { handleAny }

  // fraktor-added: `parentHearsOfFailure` of the contract in the current state.
  val parentHearsOfFailureNow: bool = parentHearsOfFailure(view(state))

  // fraktor-added: `nextCommandIsHandled` of the contract in the current state.
  val nextCommandIsHandledNow: bool = nextCommandIsHandled(view(state))

  // fraktor-added: `noCommandStays` of the contract in the current state.
  val noCommandStaysNow: bool = noCommandStays(view(state))

  // fraktor-added: `processGoesOn` of the contract in the current state.
  val processGoesOnNow: bool = processGoesOn(view(state))

  // fraktor-added: all rules of the contract hold in every reachable state.
  val contractKept: bool = contractHolds(view(state))

  // fraktor-added: invariant checked by `quint verify`.
  val invariant: bool = contractKept

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/state/scaladsl/DurableStateBehaviorSpec.scala:81-98
  run actorGoesOnBehindWriteTest = init
    .then(handle({ kind: EventSourced, end: Written, dropsPanic: false }))
    .then(handle({ kind: EventSourced, end: Written, dropsPanic: true }))
    .expect(state.told == Nothing and state.followers == 1 and invariant)
    .then(handle({ kind: StateSourced, end: Written, dropsPanic: false }))
    .then(handle({ kind: StateSourced, end: Written, dropsPanic: true }))
    .expect(state.told == Nothing and state.followers == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/state/scaladsl/DurableStateBehaviorSpec.scala:100-113
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:594-660
  run actorGoesOnBehindOtherWriteTest = init
    .then(handle({ kind: EventSourced, end: OtherwiseWritten, dropsPanic: false }))
    .then(handle({ kind: EventSourced, end: OtherwiseWritten, dropsPanic: true }))
    .expect(state.told == Nothing and state.followers == 1 and invariant)
    .then(handle({ kind: StateSourced, end: OtherwiseWritten, dropsPanic: false }))
    .then(handle({ kind: StateSourced, end: OtherwiseWritten, dropsPanic: true }))
    .expect(state.told == Nothing and state.followers == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Recovering.scala:162-199
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingEvents.scala:131-175
  run actorGoesOnBehindRecoveryTest = init
    .then(handle({ kind: EventSourced, end: Recovered, dropsPanic: false }))
    .then(handle({ kind: EventSourced, end: Recovered, dropsPanic: true }))
    .expect(state.told == Nothing and state.followers == 1 and invariant)
    .then(handle({ kind: StateSourced, end: Recovered, dropsPanic: false }))
    .then(handle({ kind: StateSourced, end: Recovered, dropsPanic: true }))
    .expect(state.told == Nothing and state.followers == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:334-337
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedBehaviorFailureSpec.scala:245-266
  run parentHearsOfRefusalTest = init
    .then(handle({ kind: EventSourced, end: Refused, dropsPanic: false }))
    .then(handle({ kind: EventSourced, end: Refused, dropsPanic: true }))
    .expect(state.told == Refusal and state.followers == 0 and invariant)
    .then(handle({ kind: StateSourced, end: Refused, dropsPanic: false }))
    .then(handle({ kind: StateSourced, end: Refused, dropsPanic: true }))
    .expect(state.told == Refusal and state.followers == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:200-213
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:536-592
  run parentHearsOfCrashOfAdapterTest = init
    .then(handle({ kind: EventSourced, end: Unadapted, dropsPanic: false }))
    .then(handle({ kind: EventSourced, end: Unadapted, dropsPanic: true }))
    .expect(state.told == Crash and state.followers == 0 and invariant)
    .then(handle({ kind: StateSourced, end: Unadapted, dropsPanic: false }))
    .then(handle({ kind: StateSourced, end: Unadapted, dropsPanic: true }))
    .expect(state.told == Crash and state.followers == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedBehaviorFailureSpec.scala:268-277
  run parentHearsOfCrashOfHandlerTest = init
    .then(handle({ kind: EventSourced, end: Crashed, dropsPanic: false }))
    .then(handle({ kind: EventSourced, end: Crashed, dropsPanic: true }))
    .expect(state.told == Crash and state.followers == 0 and invariant)
    .then(handle({ kind: StateSourced, end: Crashed, dropsPanic: false }))
    .then(handle({ kind: StateSourced, end: Crashed, dropsPanic: true }))
    .expect(state.told == Crash and state.followers == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:541-589
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:617-640
  run parentHearsOfCrashOfCallbackTest = init
    .then(handle({ kind: EventSourced, end: Unapplied, dropsPanic: false }))
    .then(handle({ kind: EventSourced, end: Unapplied, dropsPanic: true }))
    .expect(state.told == Crash and state.followers == 0 and invariant)
    .then(handle({ kind: EventSourced, end: Untagged, dropsPanic: false }))
    .then(handle({ kind: EventSourced, end: Untagged, dropsPanic: true }))
    .expect(state.told == Crash and state.followers == 0 and invariant)
    .then(handle({ kind: EventSourced, end: Unnamed, dropsPanic: false }))
    .then(handle({ kind: EventSourced, end: Unnamed, dropsPanic: true }))
    .expect(state.told == Crash and state.followers == 0 and invariant)
    .then(handle({ kind: EventSourced, end: Unjudged, dropsPanic: false }))
    .then(handle({ kind: EventSourced, end: Unjudged, dropsPanic: true }))
    .expect(state.told == Crash and state.followers == 0 and invariant)
    .then(handle({ kind: EventSourced, end: Undated, dropsPanic: false }))
    .then(handle({ kind: EventSourced, end: Undated, dropsPanic: true }))
    .expect(state.told == Crash and state.followers == 0 and invariant)
    .then(handle({ kind: StateSourced, end: Undated, dropsPanic: false }))
    .then(handle({ kind: StateSourced, end: Undated, dropsPanic: true }))
    .expect(state.told == Crash and state.followers == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:251-255
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:688-692
  run actorGoesOnBehindUnhandledCommandTest = init
    .then(handle({ kind: EventSourced, end: Unhandled, dropsPanic: false }))
    .then(handle({ kind: EventSourced, end: Unhandled, dropsPanic: true }))
    .expect(state.told == Nothing and state.followers == 1 and invariant)
    .then(handle({ kind: StateSourced, end: Unhandled, dropsPanic: false }))
    .then(handle({ kind: StateSourced, end: Unhandled, dropsPanic: true }))
    .expect(state.told == Nothing and state.followers == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/StashManagement.scala:60-69
  run actorGoesOnBehindDiscardedCommandTest = init
    .then(handle({ kind: EventSourced, end: Discarded, dropsPanic: false }))
    .then(handle({ kind: EventSourced, end: Discarded, dropsPanic: true }))
    .expect(state.told == Nothing and state.followers == 1 and invariant)
    .then(handle({ kind: StateSourced, end: Discarded, dropsPanic: false }))
    .then(handle({ kind: StateSourced, end: Discarded, dropsPanic: true }))
    .expect(state.told == Nothing and state.followers == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/StashManagement.scala:54-72
  run parentHearsOfFullStashTest = init
    .then(handle({ kind: EventSourced, end: Overstashed, dropsPanic: false }))
    .then(handle({ kind: EventSourced, end: Overstashed, dropsPanic: true }))
    .expect(state.told == Overflow and state.followers == 0 and invariant)
    .then(handle({ kind: StateSourced, end: Overstashed, dropsPanic: false }))
    .then(handle({ kind: StateSourced, end: Overstashed, dropsPanic: true }))
    .expect(state.told == Overflow and state.followers == 0 and invariant)
    .then(handle({ kind: EventSourced, end: Crowded, dropsPanic: false }))
    .then(handle({ kind: EventSourced, end: Crowded, dropsPanic: true }))
    .expect(state.told == Overflow and state.followers == 0 and invariant)
    .then(handle({ kind: StateSourced, end: Crowded, dropsPanic: false }))
    .then(handle({ kind: StateSourced, end: Crowded, dropsPanic: true }))
    .expect(state.told == Overflow and state.followers == 0 and invariant)
}
