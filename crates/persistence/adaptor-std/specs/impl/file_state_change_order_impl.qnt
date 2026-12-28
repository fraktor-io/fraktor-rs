// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// spec-version: 0.2.0
//
// The global offsets of a `FileDurableStateStore`. A write replaces the file of its state and then syncs the
// directory. The index names a change only once it is synced. A failed sync leaves the change in its file, and
// the next call completes the sync before its own work, or fails as well.
//
// One reader follows the tag of both states with the exclusive offset of the last change it got.
//
// Pekko: no counterpart.
module file_state_change_order_impl {
  import file_row_visibility_rules as contract from "../boundary/file_row_visibility_rules"

  // The state holds one plain field for each state of the store, so that Apalache gets no quantifier.
  // fraktor-added: bound of the offsets of one run.
  pure val MAX_OFFSET = 8

  // fraktor-added: two states with one tag.
  pure val IDS = Set("a", "b")

  // fraktor-added: the sync that a failed write has left, by the state that it wrote.
  type Sync = Done | OwedA | OwedB

  // fraktor-added: the store, the reader, and the contract state. Offset zero stands for none.
  type State = {
    last: int,
    // Offset of the change in the file of each state.
    fileA: int,
    fileB: int,
    // Offset of the change that the index names for each state.
    indexA: int,
    indexB: int,
    sync: Sync,
    // Highest offset that a query reports.
    highest: int,
    cursor: int,
    // Offset of the last change that the reader got for each state.
    gotA: int,
    gotB: int,
    seen: contract::Contract,
  }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: an empty store, and a reader that has got nothing.
  pure val initial: State = {
    last: 0,
    fileA: 0,
    fileB: 0,
    indexA: 0,
    indexB: 0,
    sync: Done,
    highest: 0,
    cursor: 0,
    gotA: 0,
    gotB: 0,
    seen: contract::initial,
  }

  // fraktor-added: the sync that a failed write of `id` leaves.
  pure def owed(id: str): Sync = if (id == "a") OwedA else OwedB

  // fraktor-added: the higher one of two offsets.
  pure def higher(a: int, b: int): int = if (a > b) a else b

  // fraktor-added: the reader has passed the synced change `file` without getting it.
  pure def missedAt(unsynced: bool, file: int, got: int, cursor: int): bool =
    not(unsynced) and 0 < file and file <= cursor and got != file

  // fraktor-added: the state after a step, with the offset that queries report and the promises.
  pure def rested(moved: State): State = {
    val unsyncedA = moved.sync == OwedA
    val unsyncedB = moved.sync == OwedB
    val missed = or {
      missedAt(unsyncedA, moved.fileA, moved.gotA, moved.cursor),
      missedAt(unsyncedB, moved.fileB, moved.gotB, moved.cursor),
    }
    val early = (unsyncedA and moved.gotA == moved.fileA) or (unsyncedB and moved.gotB == moved.fileB)
    val hidden = or {
      not(unsyncedA) and moved.indexA != moved.fileA,
      not(unsyncedB) and moved.indexB != moved.fileB,
    }
    {
      ...moved,
      highest: higher(moved.indexA, moved.indexB),
      seen: contract::rests(moved.seen, missed, early, hidden),
    }
  }

  // fraktor-added: the sync that a failed write has left is complete, and the index names its change.
  pure def flushed(s: State): State = {
    val moved = { ...s, sync: Done, indexA: s.fileA, indexB: s.fileB }
    rested(moved)
  }

  // fraktor-added: the file of `id` has a new change.
  pure def written(s: State, id: str): State = {
    ...s,
    last: s.last + 1,
    fileA: if (id == "a") s.last + 1 else s.fileA,
    fileB: if (id == "a") s.fileB else s.last + 1,
  }

  // fraktor-added: a write of `id` and its sync succeed.
  pure def changed(s: State, id: str): State = {
    val file = written(s, id)
    flushed(file)
  }

  // fraktor-added: the reader gets the change of the states that are asked for.
  pure def followed(s: State, takesA: bool, takesB: bool): State = {
    val passedA = if (takesA) higher(s.cursor, s.fileA) else s.cursor
    val passedB = if (takesB) higher(passedA, s.fileB) else passedA
    val moved = {
      ...s,
      gotA: if (takesA) s.fileA else s.gotA,
      gotB: if (takesB) s.fileB else s.gotB,
      cursor: passedB,
    }
    rested(moved)
  }

  // The file of an unsynced state holds another change than the index names, so a page leaves it out.
  // fraktor-added: a page after `cursor` holds the change of the state with `index` and `file`.
  pure def onPage(index: int, file: int, cursor: int): bool = index > cursor and index == file

  // fraktor-added: an empty store, and a reader that has got nothing.
  action init: bool = state' = initial

  // fraktor-added: an update succeeds.
  action upsert(id: str): bool = all { state.last < MAX_OFFSET, state' = changed(state, id) }

  // fraktor-added: a deletion of a stored state succeeds, and is a change with the tag of the state.
  action delete(id: str): bool = all {
    state.last < MAX_OFFSET,
    if (id == "a") state.fileA > 0 else state.fileB > 0,
    state' = changed(state, id),
  }

  // fraktor-added: an update whose sync of the directory fails, after the file has the change.
  action upsertUnsynced(id: str): bool = all {
    state.last < MAX_OFFSET,
    state.sync == Done,
    state' = {
      val moved = { ...written(state, id), sync: owed(id) }
      rested(moved)
    },
  }

  // fraktor-added: an update that has to complete a sync first, and cannot. It changes nothing.
  action upsertRefused(id: str): bool = all { state.sync != Done, state' = rested(state) }

  // fraktor-added: a read of `id` completes the sync that a failed write has left.
  action load(id: str): bool = state' = flushed(state)

  // fraktor-added: the reader asks for the changes after its cursor.
  action follow: bool =
    state' = followed(
      state,
      onPage(state.indexA, state.fileA, state.cursor),
      onPage(state.indexB, state.fileB, state.cursor)
    )

  // fraktor-added: the store is opened again. It syncs the directory, and reads the files.
  action reopen: bool = state' = flushed(state)

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    { nondet id = IDS.oneOf() upsert(id) },
    { nondet id = IDS.oneOf() delete(id) },
    { nondet id = IDS.oneOf() upsertUnsynced(id) },
    { nondet id = IDS.oneOf() upsertRefused(id) },
    { nondet id = IDS.oneOf() load(id) },
    follow,
    reopen,
  }

  // fraktor-added: negative control, a reader that gets a change before its sync.
  action mutantFollowUnsynced: bool = all {
    state.sync != Done,
    state' = followed(state, state.sync == OwedA, state.sync == OwedB),
  }

  // fraktor-added: negative control, a completed sync that does not tell the index of its change.
  action mutantFlushForgets(id: str): bool = all {
    state.sync != Done,
    state' = {
      val moved = { ...state, sync: Done }
      rested(moved)
    },
  }

  // fraktor-added: negative control, a write that fails to sync and puts its change into the index.
  action mutantPublishUnsynced(id: str): bool = all {
    state.last < MAX_OFFSET,
    state.sync == Done,
    state' = {
      val file = written(state, id)
      val moved = { ...file, indexA: file.fileA, indexB: file.fileB, sync: owed(id) }
      rested(moved)
    },
  }

  // `follow` stays enabled, so that no walk ends before its last step.
  // fraktor-added: the model with a reader that gets unsynced changes.
  action mutantFollowStep: bool = any {
    { nondet id = IDS.oneOf() upsert(id) },
    { nondet id = IDS.oneOf() upsertUnsynced(id) },
    follow,
    mutantFollowUnsynced,
  }

  // fraktor-added: the model with an index that misses a change.
  action mutantFlushStep: bool = any {
    { nondet id = IDS.oneOf() upsert(id) },
    { nondet id = IDS.oneOf() upsertUnsynced(id) },
    follow,
    { nondet id = IDS.oneOf() mutantFlushForgets(id) },
  }

  // fraktor-added: the model with an index that names unsynced changes.
  action mutantPublishStep: bool = any {
    { nondet id = IDS.oneOf() upsert(id) },
    { nondet id = IDS.oneOf() load(id) },
    follow,
    { nondet id = IDS.oneOf() mutantPublishUnsynced(id) },
  }

  // fraktor-added: the index names no change before its sync.
  val indexIsSynced: bool = and {
    state.sync == OwedA implies state.indexA < state.fileA,
    state.sync == OwedB implies state.indexB < state.fileB,
  }

  // fraktor-added: the contract and the rules of the model.
  val invariant: bool = and {
    contract::contractHolds(state.seen),
    indexIsSynced,
    state.fileA <= state.last,
    state.fileB <= state.last,
  }

  // fraktor-added: the reader passes a later change of the other state only after the failed sync is complete.
  run failedSyncHoldsBackTest = init
    .then(upsert("a")).then(upsertUnsynced("b")).then(follow)
    .expect(state.last == 2 and state.highest == 1 and state.cursor == 1 and invariant)
    .then(upsertRefused("a")).then(upsert("a")).then(follow)
    .expect(state.cursor == 3 and state.gotA == 3 and state.gotB == 2 and invariant)

  // fraktor-added: a read completes the sync, and the reader gets the change.
  run readCompletesSyncTest = init
    .then(upsertUnsynced("a")).then(follow).expect(state.gotA == 0 and invariant)
    .then(load("b")).expect(state.highest == 1 and invariant)
    .then(follow).expect(state.gotA == 1 and invariant)

  // fraktor-added: a store that is opened again names the unsynced change, and goes on after it.
  run reopenedStoreContinuesTest = init
    .then(upsert("a")).then(follow).then(upsertUnsynced("a")).then(reopen).then(delete("a")).then(follow)
    .expect(state.last == 3 and state.gotA == 3 and invariant)

  // fraktor-added: the negative control breaks the contract.
  run mutantFollowUnsyncedTest = init
    .then(upsertUnsynced("a")).then(mutantFollowUnsynced).expect(state.seen.early and not(invariant))

  // fraktor-added: the negative control breaks the contract.
  run mutantFlushForgetsTest = init
    .then(upsertUnsynced("a")).then(mutantFlushForgets("a")).expect(state.seen.hidden and not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantPublishUnsyncedTest = init.then(mutantPublishUnsynced("a")).expect(not(indexIsSynced) and not(invariant))
}
