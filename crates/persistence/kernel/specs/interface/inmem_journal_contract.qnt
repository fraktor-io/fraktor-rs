// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What a persistent actor and a subscriber of the event stream see of the in-memory journal: it publishes an
// operation for each stored event and for each deletion, and answers what every journal answers. It keeps an event
// as the object that was persisted. Only with `test-serialization = on` does it serialize the event and read it back
// first, and then a write fails at the first event that does not survive that.
//
// The numbers 1 to 3 stand for the events of a persistence id, and 9 for `Long.MaxValue`.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: persistence/src/main/scala/org/apache/pekko/persistence/journal/inmem/InmemJournal.scala:48-52, persistence/src/main/scala/org/apache/pekko/persistence/journal/inmem/InmemJournal.scala:74-160, persistence/src/main/scala/org/apache/pekko/persistence/journal/inmem/InmemJournal.scala:166-204, persistence/src/main/resources/reference.conf:262-273
// spec: persistence/src/test/scala/org/apache/pekko/persistence/journal/inmem/InmemJournalSpec.scala:53-73
// Differences: none.
module inmem_journal_contract {
  // fraktor-added: bound of the events of one persistence id.
  pure val MAX_NUMBER = 3

  // fraktor-added: bound of the published operations in one run of the model.
  pure val MAX_OPERATIONS = 6

  // fraktor-added: stands for `Long.MaxValue`.
  pure val NO_BOUND = 9

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/test/scala/org/apache/pekko/persistence/journal/inmem/InmemJournalSpec.scala:55-63
  pure val IDS = Set("p1", "p2")

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/inmem/InmemJournal.scala:152-160
  type Event = Readable | Unreadable | Unregistered

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/resources/reference.conf:268-269
  type Serialization = Untested | Tested

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/inmem/InmemJournal.scala:48-52
  type Operation =
    | Wrote({ persistenceId: str, number: int, event: Event })
    | Removed({ persistenceId: str, upTo: int })

  // fraktor-added: the last answer to the persistent actor.
  type Answer =
    | Unasked
    | Written(int)
    | Failed
    | Deleted(int)
    | Replayed({ persistenceId: str, shown: List[{ number: int, event: Event }], highest: int })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/inmem/InmemJournal.scala:166-170
  type State = {
    serialization: Serialization,
    stored: str -> List[{ number: int, event: Event }],
    highest: str -> int,
    published: List[Operation],
    answer: Answer,
  }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Init({ serialization: Serialization })
    | Write({ persistenceId: str, first: Event, second: Event, count: int })
    | Delete({ persistenceId: str, upTo: int })
    | Replay({ persistenceId: str, from: int, upTo: int, max: int })

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/inmem/InmemJournal.scala:166-170
  pure def initial(serialization: Serialization): State = {
    serialization: serialization,
    stored: IDS.mapBy(_ => List()),
    highest: IDS.mapBy(_ => 0),
    published: List(),
    answer: Unasked,
  }

  // fraktor-added: the smaller number (`math.min`).
  pure def smaller(a: int, b: int): int = if (a < b) a else b

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/inmem/InmemJournal.scala:152-160
  pure def survives(serialization: Serialization, event: Event): bool =
    serialization == Untested or event == Readable

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/inmem/InmemJournal.scala:173-185
  pure def added(s: State, id: str, event: Event): State = {
    val number = s.highest.get(id) + 1
    {
      ...s,
      stored: s.stored.set(id, s.stored.get(id).append({ number: number, event: event })),
      highest: s.highest.set(id, number),
      published: s.published.append(Wrote({ persistenceId: id, number: number, event: event })),
      answer: Written(number),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/inmem/InmemJournal.scala:92-111
  pure def written(s: State, id: str, first: Event, second: Event, count: int): State = {
    if (not(survives(s.serialization, first))) { ...s, answer: Failed }
    else if (count == 1) added(s, id, first)
    else if (not(survives(s.serialization, second))) { ...added(s, id, first), answer: Failed }
    else added(added(s, id, first), id, second)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/inmem/InmemJournal.scala:128-137
  pure def deleted(s: State, id: str, upTo: int): State = {
    val last = smaller(upTo, s.highest.get(id))
    {
      ...s,
      stored: s.stored.set(id, s.stored.get(id).select(e => e.number > last)),
      published: s.published.append(Removed({ persistenceId: id, upTo: last })),
      answer: Deleted(upTo),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/inmem/InmemJournal.scala:118-126
  pure def replayed(s: State, id: str, from: int, upTo: int, max: int): State = {
    val shown = s.stored.get(id).select(e => and { e.number >= from, e.number <= upTo })
    {
      ...s,
      answer: Replayed({
        persistenceId: id,
        shown: shown.slice(0, smaller(max, shown.length())),
        highest: s.highest.get(id),
      }),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/resources/reference.conf:268-269
  action initWith(serialization: Serialization): bool = all {
    state' = initial(serialization),
    lastAction' = Init({ serialization: serialization }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/inmem/InmemJournal.scala:76-80
  action init: bool = {
    nondet serialization = Set(Untested, Tested).oneOf()
    initWith(serialization)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/inmem/InmemJournal.scala:92-111
  action write(id: str, first: Event, second: Event, count: int): bool = all {
    state.highest.get(id) + count <= MAX_NUMBER,
    state.published.length() + count <= MAX_OPERATIONS,
    state' = written(state, id, first, second, count),
    lastAction' = Write({ persistenceId: id, first: first, second: second, count: count }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/test/scala/org/apache/pekko/persistence/journal/inmem/InmemJournalSpec.scala:62-72
  action deleteUpTo(id: str, upTo: int): bool = all {
    state.published.length() < MAX_OPERATIONS,
    state' = deleted(state, id, upTo),
    lastAction' = Delete({ persistenceId: id, upTo: upTo }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/inmem/InmemJournal.scala:118-126
  action replay(id: str, from: int, upTo: int, max: int): bool = all {
    state' = replayed(state, id, from, upTo, max),
    lastAction' = Replay({ persistenceId: id, from: from, upTo: upTo, max: max }),
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = {
    nondet id = IDS.oneOf()
    nondet first = Set(Readable, Unreadable, Unregistered).oneOf()
    nondet second = Set(Readable, Unreadable, Unregistered).oneOf()
    nondet count = Set(1, 2).oneOf()
    nondet from = Set(1, 2).oneOf()
    nondet upTo = Set(1, 2, NO_BOUND).oneOf()
    nondet max = Set(1, NO_BOUND).oneOf()
    any {
      write(id, first, second, count),
      deleteUpTo(id, upTo),
      replay(id, from, upTo, max),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/test/scala/org/apache/pekko/persistence/journal/inmem/InmemJournalSpec.scala:58-59
  val everyStoredEventIsPublished: bool = IDS.forall(id => 1.to(MAX_NUMBER).forall(number =>
    number <= state.highest.get(id) iff state.published.indices().exists(i =>
      match (state.published[i]) {
        | Wrote(wrote) => wrote.persistenceId == id and wrote.number == number
        | Removed(_) => false
      })))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/inmem/InmemJournal.scala:95-101
  val storedEventsAreTheOriginals: bool = IDS.forall(id => state.stored.get(id).indices().forall(j => {
    val stored = state.stored.get(id)[j]
    state.published.indices().exists(i =>
      state.published[i] == Wrote({ persistenceId: id, number: stored.number, event: stored.event }))
  }))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/inmem/InmemJournal.scala:152-160
  val onlyTestedEventsAreRefused: bool = and {
    state.answer == Failed implies state.serialization == Tested,
    state.serialization == Tested implies state.published.indices().forall(i =>
      match (state.published[i]) {
        | Wrote(wrote) => wrote.event == Readable
        | Removed(_) => true
      }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/inmem/InmemJournal.scala:129-135
  val deletionsStopAtTheHighest: bool = state.published.indices().forall(i =>
    match (state.published[i]) {
      | Wrote(_) => true
      | Removed(removed) => removed.upTo <= state.highest.get(removed.persistenceId)
    })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/inmem/InmemJournal.scala:130-134
  val deletedEventsAreGone: bool = state.published.indices().forall(i =>
    match (state.published[i]) {
      | Wrote(_) => true
      | Removed(removed) => {
        val stored = state.stored.get(removed.persistenceId)
        stored.indices().forall(j => stored[j].number > removed.upTo)
      }
    })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/inmem/InmemJournal.scala:192-196
  val replaysShowStoredEvents: bool = match (state.answer) {
    | Replayed(replay) => replay.shown.indices().forall(i => {
        val stored = state.stored.get(replay.persistenceId)
        stored.indices().exists(j => stored[j] == replay.shown[i])
      })
    | _ => true
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/inmem/InmemJournal.scala:192-196
  val replaysKeepTheirBounds: bool = match (lastAction) {
    | Replay(asked) => match (state.answer) {
        | Replayed(replay) => and {
            replay.shown.length() <= asked.max,
            replay.shown.indices().forall(i =>
              asked.from <= replay.shown[i].number and replay.shown[i].number <= asked.upTo),
          }
        | _ => false
      }
    | _ => true
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/inmem/InmemJournal.scala:94-110
  val failuresKeepTheEventsBefore: bool = match (lastAction) {
    | Write(asked) => state.answer == Failed and survives(state.serialization, asked.first) implies and {
        state.published.length() > 0,
        state.published[state.published.length() - 1] == Wrote({
          persistenceId: asked.persistenceId,
          number: state.highest.get(asked.persistenceId),
          event: asked.first,
        }),
      }
    | _ => true
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/test/scala/org/apache/pekko/persistence/journal/inmem/InmemJournalSpec.scala:53-73
  val invariant: bool = and {
    everyStoredEventIsPublished,
    storedEventsAreTheOriginals,
    onlyTestedEventsAreRefused,
    deletionsStopAtTheHighest,
    deletedEventsAreGone,
    replaysShowStoredEvents,
    replaysKeepTheirBounds,
    failuresKeepTheEventsBefore,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/test/scala/org/apache/pekko/persistence/journal/inmem/InmemJournalSpec.scala:54-60
  run publishWritesTest = initWith(Untested)
    .then(write("p1", Readable, Readable, 1)).expect(state.answer == Written(1))
    .then(write("p1", Readable, Readable, 1))
    .expect(state.published == List(
      Wrote({ persistenceId: "p1", number: 1, event: Readable }),
      Wrote({ persistenceId: "p1", number: 2, event: Readable }),
    ) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/test/scala/org/apache/pekko/persistence/journal/inmem/InmemJournalSpec.scala:62-72
  run publishDeletesTest = initWith(Untested)
    .then(write("p2", Readable, Readable, 1)).then(write("p2", Readable, Readable, 1))
    .then(write("p2", Readable, Readable, 1)).then(deleteUpTo("p2", 2))
    .expect(state.published == List(
      Wrote({ persistenceId: "p2", number: 1, event: Readable }),
      Wrote({ persistenceId: "p2", number: 2, event: Readable }),
      Wrote({ persistenceId: "p2", number: 3, event: Readable }),
      Removed({ persistenceId: "p2", upTo: 2 }),
    ) and invariant)
    .then(replay("p2", 1, NO_BOUND, NO_BOUND))
    .expect(state.answer ==
      Replayed({ persistenceId: "p2", shown: List({ number: 3, event: Readable }), highest: 3 }))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/inmem/InmemJournal.scala:129-135
  run deletionStopsAtTheHighestTest = initWith(Untested)
    .then(write("p1", Readable, Readable, 1)).then(deleteUpTo("p1", NO_BOUND)).then(deleteUpTo("p2", 1))
    .then(write("p1", Readable, Readable, 1))
    .expect(state.published == List(
      Wrote({ persistenceId: "p1", number: 1, event: Readable }),
      Removed({ persistenceId: "p1", upTo: 1 }),
      Removed({ persistenceId: "p2", upTo: 0 }),
      Wrote({ persistenceId: "p1", number: 2, event: Readable }),
    ) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/resources/reference.conf:268-269
  run untestedEventsAreKeptAsTheyAreTest = initWith(Untested)
    .then(write("p1", Unregistered, Unreadable, 2)).expect(state.answer == Written(2))
    .then(replay("p1", 1, NO_BOUND, NO_BOUND))
    .expect(state.answer == Replayed({
      persistenceId: "p1",
      shown: List({ number: 1, event: Unregistered }, { number: 2, event: Unreadable }),
      highest: 2,
    }) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/inmem/InmemJournal.scala:107-110
  run testedEventsFailTheirWriteTest = initWith(Tested)
    .then(write("p1", Unregistered, Readable, 2)).expect(state.answer == Failed and state.published == List())
    .then(write("p1", Readable, Unreadable, 2)).expect(state.answer == Failed and state.published.length() == 1)
    .then(replay("p1", 1, NO_BOUND, NO_BOUND))
    .expect(state.answer ==
      Replayed({ persistenceId: "p1", shown: List({ number: 1, event: Readable }), highest: 1 }))
    .then(write("p1", Readable, Readable, 1)).expect(state.answer == Written(2) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/inmem/InmemJournal.scala:118-126
  run replayKeepsItsBoundsTest = initWith(Untested)
    .then(write("p1", Readable, Unregistered, 2)).then(write("p1", Readable, Readable, 1))
    .then(write("p2", Readable, Readable, 1))
    .then(replay("p1", 2, NO_BOUND, 1))
    .expect(state.answer ==
      Replayed({ persistenceId: "p1", shown: List({ number: 2, event: Unregistered }), highest: 3 }))
    .then(replay("p1", 1, 2, NO_BOUND))
    .expect(state.answer == Replayed({
      persistenceId: "p1",
      shown: List({ number: 1, event: Readable }, { number: 2, event: Unregistered }),
      highest: 3,
    }) and invariant)
}
