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
// The state has one place for each number of each id and no list that grows from step to step, which keeps
// `quint verify` fast. `published` has the operations of the last request, and `heard` and `removed` what a
// subscriber knows from all of them.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: persistence/src/main/scala/org/apache/pekko/persistence/journal/inmem/InmemJournal.scala:48-52, persistence/src/main/scala/org/apache/pekko/persistence/journal/inmem/InmemJournal.scala:74-160, persistence/src/main/scala/org/apache/pekko/persistence/journal/inmem/InmemJournal.scala:166-204, persistence/src/main/resources/reference.conf:262-273
// spec: persistence/src/test/scala/org/apache/pekko/persistence/journal/inmem/InmemJournalSpec.scala:53-73
// Differences: none.
module inmem_journal_contract {
  // fraktor-added: bound of the events of one persistence id.
  pure val MAX_NUMBER = 3

  // fraktor-added: stands for `Long.MaxValue`.
  pure val NO_BOUND = 9

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/test/scala/org/apache/pekko/persistence/journal/inmem/InmemJournalSpec.scala:55-63
  pure val IDS = Set("p1", "p2")

  // fraktor-added: every place of an event, which is its persistence id and its number.
  pure val PLACES = tuples(IDS, 1.to(MAX_NUMBER))

  // fraktor-added: what the serialization makes of an event. `Absent` marks a place without one.
  type Event = Absent | Readable | Unreadable | Unregistered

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
    stored: (str, int) -> Event,
    highest: str -> int,
    published: List[Operation],
    heard: (str, int) -> Event,
    removed: str -> int,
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
    stored: PLACES.mapBy(_ => Absent),
    highest: IDS.mapBy(_ => 0),
    published: List(),
    heard: PLACES.mapBy(_ => Absent),
    removed: IDS.mapBy(_ => 0),
    answer: Unasked,
  }

  // fraktor-added: the smaller number (`math.min`).
  pure def smaller(a: int, b: int): int = if (a < b) a else b

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/inmem/InmemJournal.scala:152-160
  pure def survives(serialization: Serialization, event: Event): bool =
    serialization == Untested or event == Readable

  // fraktor-added: the state before a request, whose operations are still to come.
  pure def asked(s: State): State = { ...s, published: List() }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/inmem/InmemJournal.scala:101
  pure def publishedWrite(s: State, id: str, number: int, event: Event): State = {
    ...s,
    published: s.published.append(Wrote({ persistenceId: id, number: number, event: event })),
    heard: s.heard.set((id, number), event),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/inmem/InmemJournal.scala:135
  pure def publishedDelete(s: State, id: str, upTo: int): State = {
    ...s,
    published: s.published.append(Removed({ persistenceId: id, upTo: upTo })),
    removed: s.removed.set(id, if (upTo > s.removed.get(id)) upTo else s.removed.get(id)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/inmem/InmemJournal.scala:172-185
  pure def added(s: State, id: str, event: Event): State = {
    val number = s.highest.get(id) + 1
    val kept = {
      ...s,
      stored: s.stored.set((id, number), event),
      highest: s.highest.set(id, number),
      answer: Written(number),
    }
    publishedWrite(kept, id, number, event)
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
    val kept = {
      ...s,
      stored: PLACES.mapBy(place => if (place._1 == id and place._2 <= last) Absent else s.stored.get(place)),
      answer: Deleted(upTo),
    }
    publishedDelete(kept, id, last)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/inmem/InmemJournal.scala:118-126
  pure def replayed(s: State, id: str, from: int, upTo: int, max: int): State = {
    val shown = range(1, MAX_NUMBER + 1).foldl(List(), (found, number) => {
      val event = s.stored.get((id, number))
      if (event != Absent and from <= number and number <= upTo and found.length() < max)
        found.append({ number: number, event: event })
      else found
    })
    { ...s, answer: Replayed({ persistenceId: id, shown: shown, highest: s.highest.get(id) }) }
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
    state' = written(asked(state), id, first, second, count),
    lastAction' = Write({ persistenceId: id, first: first, second: second, count: count }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/test/scala/org/apache/pekko/persistence/journal/inmem/InmemJournalSpec.scala:62-72
  action deleteUpTo(id: str, upTo: int): bool = all {
    state' = deleted(asked(state), id, upTo),
    lastAction' = Delete({ persistenceId: id, upTo: upTo }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/inmem/InmemJournal.scala:118-126
  action replay(id: str, from: int, upTo: int, max: int): bool = all {
    state' = replayed(asked(state), id, from, upTo, max),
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
  val everyStoredEventIsPublished: bool = PLACES.forall(place =>
    place._2 <= state.highest.get(place._1) iff state.heard.get(place) != Absent)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/inmem/InmemJournal.scala:95-101
  val storedEventsAreTheOriginals: bool = PLACES.forall(place =>
    state.stored.get(place) == Absent or state.stored.get(place) == state.heard.get(place))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/inmem/InmemJournal.scala:152-160
  val onlyTestedEventsAreRefused: bool = and {
    state.answer == Failed implies state.serialization == Tested,
    state.serialization == Tested implies PLACES.forall(place =>
      state.heard.get(place) == Absent or state.heard.get(place) == Readable),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/inmem/InmemJournal.scala:129-135
  val deletionsStopAtTheHighest: bool = IDS.forall(id => state.removed.get(id) <= state.highest.get(id))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/inmem/InmemJournal.scala:130-134
  val deletedEventsAreGone: bool = PLACES.forall(place =>
    place._2 <= state.removed.get(place._1) implies state.stored.get(place) == Absent)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/inmem/InmemJournal.scala:192-196
  val replaysShowStoredEvents: bool = match (state.answer) {
    | Replayed(replay) => replay.shown.indices().forall(i => and {
        replay.shown[i].event != Absent,
        state.stored.get((replay.persistenceId, replay.shown[i].number)) == replay.shown[i].event,
      })
    | _ => true
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/inmem/InmemJournal.scala:192-196
  val replaysKeepTheirBounds: bool = match (lastAction) {
    | Replay(request) => match (state.answer) {
        | Replayed(replay) => and {
            replay.shown.length() <= request.max,
            replay.shown.indices().forall(i =>
              request.from <= replay.shown[i].number and replay.shown[i].number <= request.upTo),
          }
        | _ => false
      }
    | _ => true
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/inmem/InmemJournal.scala:94-110
  val failuresKeepTheEventsBefore: bool = match (lastAction) {
    | Write(request) => state.answer == Failed and survives(state.serialization, request.first) implies
        state.published == List(Wrote({
          persistenceId: request.persistenceId,
          number: state.highest.get(request.persistenceId),
          event: request.first,
        }))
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
    .expect(state.published == List(Wrote({ persistenceId: "p1", number: 1, event: Readable })))
    .then(write("p1", Readable, Readable, 1))
    .expect(state.published == List(Wrote({ persistenceId: "p1", number: 2, event: Readable })) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/test/scala/org/apache/pekko/persistence/journal/inmem/InmemJournalSpec.scala:62-72
  run publishDeletesTest = initWith(Untested)
    .then(write("p2", Readable, Readable, 1)).expect(state.published == List(Wrote({ persistenceId: "p2", number: 1, event: Readable })))
    .then(write("p2", Readable, Readable, 1)).expect(state.published == List(Wrote({ persistenceId: "p2", number: 2, event: Readable })))
    .then(write("p2", Readable, Readable, 1)).expect(state.published == List(Wrote({ persistenceId: "p2", number: 3, event: Readable })))
    .then(deleteUpTo("p2", 2))
    .expect(state.published == List(Removed({ persistenceId: "p2", upTo: 2 })) and invariant)
    .then(replay("p2", 1, NO_BOUND, NO_BOUND))
    .expect(state.answer ==
      Replayed({ persistenceId: "p2", shown: List({ number: 3, event: Readable }), highest: 3 }))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/inmem/InmemJournal.scala:129-135
  run deletionStopsAtTheHighestTest = initWith(Untested)
    .then(write("p1", Readable, Readable, 1))
    .then(deleteUpTo("p1", NO_BOUND)).expect(state.published == List(Removed({ persistenceId: "p1", upTo: 1 })))
    .then(deleteUpTo("p2", 1)).expect(state.published == List(Removed({ persistenceId: "p2", upTo: 0 })))
    .then(write("p1", Readable, Readable, 1))
    .expect(state.published == List(Wrote({ persistenceId: "p1", number: 2, event: Readable })) and invariant)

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
    .then(write("p1", Readable, Unreadable, 2)).expect(state.answer == Failed)
    .expect(state.published == List(Wrote({ persistenceId: "p1", number: 1, event: Readable })))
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
