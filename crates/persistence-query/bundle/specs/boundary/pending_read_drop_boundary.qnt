// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// Boundary between a query stream that ends during a read and the drops of that read and of the read
// journal plugin (#4157).
//
// In Pekko the stage of a query asks the journal by a message. When it ends, the late answer goes to
// nobody, and the garbage collector gets the rest. In Rust the stage owns the future of the open read,
// and that read borrows a copy of the plugin. The end of the stream drops both. Here the drop of each read
// and of each plugin panics, and a second panic in one unwinding would end the process.
//
// So the read and the plugin go one by one, each of them once, and the stream ends as if no drop had
// failed: the stage reports no error. The plugin stays as long as the test holds its journal or a stream
// still runs.
//
// | spec | Rust |
// |---|---|
// | `open` | one of the five queries of `PortReadJournal`, and `Source::run_with` |
// | `demand` | `TestSubscriber::request`, until the stage has polled the read of the plugin |
// | `release` | the drop of the `PortReadJournal` of the test |
// | `cancel` | `TestSubscriber::cancel`, and so `OutHandler::on_downstream_finish` of the stage |
// | `shutDown` | `StreamMaterializer::shutdown`, and so the `post_stop` of the stage |
// | `wake` | the plugin wakes the read, also after the stream has ended |
// | `renew` | the test makes another plugin |
//
// Rust-specific transitions (docs/guides/testing-and-verification.md 4.1): a read is in flight from `demand`
// to the end of its stream, `wake` is a deferred callback to a stage that may be gone, and `cancel` and
// `shutDown` run the two drops that panic.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: persistence-query/src/main/scala/org/apache/pekko/persistence/query/journal/leveldb/EventsByPersistenceIdStage.scala:64-99, persistence-query/src/main/scala/org/apache/pekko/persistence/query/journal/leveldb/EventsByTagStage.scala:69, persistence-query/src/main/scala/org/apache/pekko/persistence/query/journal/leveldb/AllPersistenceIdsStage.scala:46-52, stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:2154-2157, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:859-868, stream/src/main/scala/org/apache/pekko/stream/impl/PhasedFusingActorMaterializer.scala:447-448
// spec: persistence-query/src/test/scala/org/apache/pekko/persistence/query/journal/leveldb/EventsByTagSpec.scala:186-209
// Differences: a value may fail as it is dropped, which the garbage collector never does.
module pending_read_drop_rules {
  // fraktor-added: what the test holds and runs, and the history of the drops. `reads` and `plugins` count
  // what was made.
  type Contract = {
    isHeld: bool,
    isStreaming: bool,
    isReading: bool,
    reads: int,
    readsDropped: int,
    plugins: int,
    pluginsDropped: int,
    errors: int,
    othersRun: bool,
  }

  // fraktor-added: a read goes once, with its stream and not before.
  pure def everyReadGoesOnce(c: Contract): bool = c.readsDropped == c.reads - (if (c.isReading) 1 else 0)

  // fraktor-added: a plugin goes once, with its last owner and not before.
  pure def everyPluginGoesOnce(c: Contract): bool =
    c.pluginsDropped == c.plugins - (if (c.isHeld or c.isStreaming) 1 else 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:864-867
  // fraktor-added: an error of a stage is one of its own code. The drop of a value of the user is none.
  pure def noDropIsAnError(c: Contract): bool = c.errors == 0

  // fraktor-added: the end of a stream never ends the process.
  pure def processGoesOn(c: Contract): bool = c.othersRun

  // fraktor-added: all four rules together.
  pure def contractHolds(c: Contract): bool = and {
    everyReadGoesOnce(c),
    everyPluginGoesOnce(c),
    noDropIsAnError(c),
    processGoesOn(c),
  }
}

module pending_read_drop_boundary {
  import pending_read_drop_rules.*

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-query/src/main/scala/org/apache/pekko/persistence/query/journal/leveldb/EventsByPersistenceIdStage.scala:87-99
  // fraktor-added: every query, because each one makes its read in a future of its own.
  pure val QUERIES: List[Query] = [EventsOfAnEntity, EventsWithATag, ChangesOfStates, StoredNames, FollowedNames]

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-query/src/main/scala/org/apache/pekko/persistence/query/journal/leveldb/EventsByPersistenceIdStage.scala:52-60
  // fraktor-added: the query that a stream runs.
  type Query = EventsOfAnEntity | EventsWithATag | ChangesOfStates | StoredNames | FollowedNames

  // fraktor-added: whether the test still holds the journal through which it makes its queries.
  type Handle = Held | Released

  // fraktor-added: the stream of the last query. `Cut` is one that ended during a read, whose waker the plugin
  // still has.
  type Stream = Absent | Waiting | Reading | Cut

  // fraktor-added: the input that a replay gives to the test.
  type Action = Init | Open({ query: Query }) | Demand | Release | Cancel | ShutDown | Wake | Renew

  // fraktor-added: the owners, and what the drops have shown so far.
  type State = {
    handle: Handle,
    stream: Stream,
    reads: int,
    readsDropped: int,
    plugins: int,
    pluginsDropped: int,
    errors: int,
    othersRun: bool,
  }

  // fraktor-added: the single state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // fraktor-added: the test holds a journal with a plugin, and no query runs.
  pure val initial: State = {
    handle: Held,
    stream: Absent,
    reads: 0,
    readsDropped: 0,
    plugins: 1,
    pluginsDropped: 0,
    errors: 0,
    othersRun: true,
  }

  // fraktor-added: whether a stream still owns the plugin.
  pure def isStreaming(s: State): bool = s.stream == Waiting or s.stream == Reading

  // fraktor-added: projects the state into the boundary contract.
  pure def view(s: State): Contract = {
    isHeld: s.handle == Held,
    isStreaming: isStreaming(s),
    isReading: s.stream == Reading,
    reads: s.reads,
    readsDropped: s.readsDropped,
    plugins: s.plugins,
    pluginsDropped: s.pluginsDropped,
    errors: s.errors,
    othersRun: s.othersRun,
  }

  // fraktor-added: the plugin goes once neither the test nor a stream has it.
  pure def settled(s: State): State =
    if (s.handle == Held or isStreaming(s)) s else { ...s, pluginsDropped: s.pluginsDropped + 1 }

  // fraktor-added: the stream ends, and takes its open read with it.
  pure def ended(s: State): State =
    settled(
      if (s.stream == Reading) { ...s, stream: Cut, readsDropped: s.readsDropped + 1 } else { ...s, stream: Absent }
    )

  // fraktor-added: sets the state and the label of a replay.
  action take(a: Action, s: State): bool = all { state' = s, lastAction' = a }

  // fraktor-added: the test has a journal.
  action init: bool = take(Init, initial)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-query/src/main/scala/org/apache/pekko/persistence/query/journal/leveldb/EventsByPersistenceIdStage.scala:64-85
  // fraktor-added: the test runs `query`. No read starts before its demand.
  action open(query: Query): bool = all {
    state.handle == Held,
    not(isStreaming(state)),
    take(Open({ query: query }), { ...state, stream: Waiting }),
  }

  // fraktor-added: any query.
  action openAny: bool = {
    nondet query = QUERIES.indices().map(i => QUERIES[i]).oneOf()
    open(query)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-query/src/main/scala/org/apache/pekko/persistence/query/journal/leveldb/EventsByPersistenceIdStage.scala:163-168
  // fraktor-added: the demand of the subscriber starts a read that never ends by itself.
  action demand: bool = all {
    state.stream == Waiting,
    take(Demand, { ...state, stream: Reading, reads: state.reads + 1 }),
  }

  // fraktor-added: the test drops its journal.
  action release: bool = all {
    state.handle == Held,
    take(Release, settled({ ...state, handle: Released })),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:2154-2157
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-query/src/test/scala/org/apache/pekko/persistence/query/journal/leveldb/EventsByTagSpec.scala:206-208
  // fraktor-added: the subscriber cancels.
  action cancel: bool = all { isStreaming(state), take(Cancel, ended(state)) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/PhasedFusingActorMaterializer.scala:447-448
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:859-868
  // fraktor-added: the materializer of the stream shuts down.
  action shutDown: bool = all { isStreaming(state), take(ShutDown, ended(state)) }

  // fraktor-added: the plugin wakes the last read. Nothing goes, whether or not its stream still runs.
  action wake: bool = all { state.stream == Reading or state.stream == Cut, take(Wake, state) }

  // fraktor-added: the test makes a journal with a new plugin.
  action renew: bool = all {
    state.handle == Released,
    not(isStreaming(state)),
    take(Renew, { ...state, handle: Held, plugins: state.plugins + 1 }),
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { openAny, demand, release, cancel, shutDown, wake, renew }

  // fraktor-added: broken version in which the panic of the plugin meets the one of the read at `label`.
  action mutantSecondPanicAborts(label: Action): bool = all {
    state.stream == Reading,
    state.handle == Released,
    take(label, { ...ended(state), othersRun: false }),
  }

  // fraktor-added: broken version in which the panic of the read keeps the plugin at `label`.
  action mutantPluginStays(label: Action): bool = all {
    state.stream == Reading,
    state.handle == Released,
    take(label, { ...ended(state), pluginsDropped: state.pluginsDropped }),
  }

  // fraktor-added: broken version in which the panic of the read becomes an error of the stage at `label`.
  action mutantPanicIsAnError(label: Action): bool = all {
    state.stream == Reading,
    take(label, { ...ended(state), errors: state.errors + 1 }),
  }

  // fraktor-added: broken version in which the stream ends and leaves its read behind at `label`.
  action mutantReadStays(label: Action): bool = all {
    state.stream == Reading,
    take(label, { ...ended(state), readsDropped: state.readsDropped }),
  }

  // fraktor-added: broken version in which the test takes the plugin from a stream that reads.
  action mutantReleaseTakesThePlugin: bool = all {
    state.stream == Reading,
    state.handle == Held,
    take(Release, { ...state, handle: Released, pluginsDropped: state.pluginsDropped + 1 }),
  }

  // fraktor-added: broken version in which a late wake drops the read a second time.
  action mutantWakeDropsAgain: bool = all {
    state.stream == Cut,
    take(Wake, { ...state, readsDropped: state.readsDropped + 1 }),
  }

  // fraktor-added: invariant checked by `quint verify`.
  val invariant: bool = and {
    contractHolds(view(state)),
    state.stream == Reading or state.stream == Cut implies state.reads > 0,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-query/src/test/scala/org/apache/pekko/persistence/query/journal/leveldb/EventsByTagSpec.scala:186-209
  // fraktor-added: each query is cancelled during its read, when the stream is the last owner of the plugin.
  run cancelEndsTheLastOwnerTest = init
    .then(5.reps(i => open(QUERIES[i])
      .then(demand)
      .then(release)
      .expect(state.pluginsDropped == i and invariant)
      .then(cancel)
      .expect(state.readsDropped == i + 1 and state.pluginsDropped == i + 1 and invariant)
      .then(renew)))

  // fraktor-added: the same, with a materializer that shuts down.
  run shutDownEndsTheLastOwnerTest = init
    .then(5.reps(i => open(QUERIES[i])
      .then(demand)
      .then(release)
      .then(shutDown)
      .expect(state.readsDropped == i + 1 and state.pluginsDropped == i + 1 and invariant)
      .then(renew)))

  // fraktor-added: the test keeps its journal over all queries, so only the reads go.
  run journalOutlivesItsStreamsTest = init
    .then(5.reps(i => open(QUERIES[i])
      .then(demand)
      .then(if (i % 2 == 0) cancel else shutDown)
      .expect(state.readsDropped == i + 1 and state.pluginsDropped == 0 and invariant)))
    .then(release)
    .expect(state.pluginsDropped == 1 and invariant)

  // fraktor-added: the plugin wakes its read during the stream and after it.
  run lateWakeTest = init
    .then(open(EventsWithATag))
    .then(demand)
    .then(wake)
    .then(release)
    .then(cancel)
    .then(wake)
    .expect(state.readsDropped == 1 and state.pluginsDropped == 1 and invariant)

  // fraktor-added: a stream without demand has no read, and still owns the plugin.
  run noReadWithoutDemandTest = init
    .then(open(ChangesOfStates))
    .then(release)
    .expect(state.pluginsDropped == 0 and invariant)
    .then(cancel)
    .expect(state.reads == 0 and state.pluginsDropped == 1 and invariant)

  // fraktor-added: negative control, the second panic ends the process as the subscriber cancels.
  run mutantCancelAbortsTest = init
    .then(open(EventsOfAnEntity))
    .then(demand)
    .then(release)
    .then(mutantSecondPanicAborts(Cancel))
    .expect(not(processGoesOn(view(state))))

  // fraktor-added: negative control, the second panic ends the process as the materializer shuts down.
  run mutantShutDownAbortsTest = init
    .then(open(FollowedNames))
    .then(demand)
    .then(release)
    .then(mutantSecondPanicAborts(ShutDown))
    .expect(not(processGoesOn(view(state))))

  // fraktor-added: negative control, the stage fails with the panic of its read as the subscriber cancels.
  run mutantCancelReportsAnErrorTest = init
    .then(open(ChangesOfStates))
    .then(demand)
    .then(mutantPanicIsAnError(Cancel))
    .expect(not(noDropIsAnError(view(state))))

  // fraktor-added: negative control, the stage fails with the panic of its read as the materializer shuts down.
  run mutantShutDownReportsAnErrorTest = init
    .then(open(EventsOfAnEntity))
    .then(demand)
    .then(mutantPanicIsAnError(ShutDown))
    .expect(not(noDropIsAnError(view(state))))

  // fraktor-added: negative control, the plugin outlives its last owner.
  run mutantCancelKeepsThePluginTest = init
    .then(open(StoredNames))
    .then(demand)
    .then(release)
    .then(mutantPluginStays(Cancel))
    .expect(not(everyPluginGoesOnce(view(state))))

  // fraktor-added: negative control, the read outlives its stream.
  run mutantCancelKeepsTheReadTest = init
    .then(open(EventsWithATag))
    .then(demand)
    .then(mutantReadStays(Cancel))
    .expect(not(everyReadGoesOnce(view(state))))

  // fraktor-added: negative control, the plugin goes while a stream reads from it.
  run mutantReleaseTakesThePluginTest = init
    .then(open(ChangesOfStates))
    .then(demand)
    .then(mutantReleaseTakesThePlugin)
    .expect(not(everyPluginGoesOnce(view(state))))

  // fraktor-added: negative control, a late wake drops the read again.
  run mutantWakeDropsAgainTest = init
    .then(open(EventsOfAnEntity))
    .then(demand)
    .then(cancel)
    .then(mutantWakeDropsAgain)
    .expect(not(everyReadGoesOnce(view(state))))
}
