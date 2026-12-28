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

  // fraktor-added: bound of the offsets of one run.
  pure val MAX_OFFSET = 8

  // fraktor-added: two states with one tag.
  pure val IDS = Set("a", "b")

  // fraktor-added: the sync that a failed write has left.
  type Sync = Done | Owed(str)

  // fraktor-added: the store, the reader, and the contract state. Offset zero stands for none.
  type State = {
    last: int,
    // Offset of the change in the file of each state.
    files: str -> int,
    // Offset of the change that the index names for each state.
    index: str -> int,
    sync: Sync,
    // Highest offset that a query reports.
    highest: int,
    cursor: int,
    // Offset of the last change that the reader got for each state.
    got: str -> int,
    seen: contract::Contract,
  }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: an empty store, and a reader that has got nothing.
  pure val initial: State = {
    last: 0,
    files: IDS.mapBy(_ => 0),
    index: IDS.mapBy(_ => 0),
    sync: Done,
    highest: 0,
    cursor: 0,
    got: IDS.mapBy(_ => 0),
    seen: contract::initial,
  }

  // fraktor-added: the file of `id` holds a change that is not synced.
  pure def unsynced(s: State, id: str): bool = s.sync == Owed(id)

  // fraktor-added: the state after a step, with the offset that queries report and the promises.
  pure def rested(s: State): State = {
    val missed = IDS.exists(id => and {
      not(unsynced(s, id)), 0 < s.files.get(id), s.files.get(id) <= s.cursor, s.got.get(id) != s.files.get(id),
    })
    val early = IDS.exists(id => unsynced(s, id) and s.got.get(id) == s.files.get(id))
    val hidden = IDS.exists(id => not(unsynced(s, id)) and s.index.get(id) != s.files.get(id))
    {
      ...s,
      highest: IDS.fold(0, (top, id) => if (s.index.get(id) > top) s.index.get(id) else top),
      seen: contract::rests(s.seen, missed, early, hidden),
    }
  }

  // fraktor-added: the sync that a failed write has left is complete, and the index names its change.
  pure def flushed(s: State): State = { ...s, sync: Done, index: s.files }

  // fraktor-added: a write of `id` and its sync succeed.
  pure def changed(s: State, id: str): State =
    rested({ ...flushed(s), last: s.last + 1, files: s.files.set(id, s.last + 1), index: s.files.set(id, s.last + 1) })

  // fraktor-added: the reader gets the changes of `ids`.
  pure def followed(s: State, ids: Set[str]): State =
    rested({
      ...s,
      got: IDS.mapBy(id => if (ids.contains(id)) s.files.get(id) else s.got.get(id)),
      cursor: ids.fold(s.cursor, (top, id) => if (s.files.get(id) > top) s.files.get(id) else top),
    })

  // The file of an unsynced state holds another change than the index names, so a page leaves it out.
  // fraktor-added: the states whose change a page after the cursor holds.
  pure def page(s: State): Set[str] =
    IDS.filter(id => s.index.get(id) > s.cursor and s.index.get(id) == s.files.get(id))

  // fraktor-added: an empty store, and a reader that has got nothing.
  action init: bool = state' = initial

  // fraktor-added: an update succeeds.
  action upsert(id: str): bool = all { state.last < MAX_OFFSET, state' = changed(state, id) }

  // fraktor-added: a deletion of a stored state succeeds, and is a change with the tag of the state.
  action delete(id: str): bool = all {
    state.last < MAX_OFFSET,
    state.files.get(id) > 0,
    state' = changed(state, id),
  }

  // fraktor-added: an update whose sync of the directory fails, after the file has the change.
  action upsertUnsynced(id: str): bool = all {
    state.last < MAX_OFFSET,
    state.sync == Done,
    state' = rested({ ...state, last: state.last + 1, files: state.files.set(id, state.last + 1), sync: Owed(id) }),
  }

  // fraktor-added: an update that has to complete a sync first, and cannot. It changes nothing.
  action upsertRefused(id: str): bool = all { state.sync != Done, state' = rested(state) }

  // fraktor-added: a read of `id` completes the sync that a failed write has left.
  action load(id: str): bool = state' = rested(flushed(state))

  // fraktor-added: the reader asks for the changes after its cursor.
  action follow: bool = state' = followed(state, page(state))

  // fraktor-added: the store is opened again. It syncs the directory, and reads the files.
  action reopen: bool = state' = rested(flushed(state))

  // fraktor-added: next-state relation of the model.
  action step: bool = {
    nondet id = IDS.oneOf()
    any { upsert(id), delete(id), upsertUnsynced(id), upsertRefused(id), load(id), follow, reopen }
  }

  // fraktor-added: negative control, a reader that gets a change before its sync.
  action mutantFollowUnsynced: bool = all {
    state.sync != Done,
    state' = followed(state, IDS.filter(id => unsynced(state, id))),
  }

  // fraktor-added: negative control, a completed sync that does not tell the index of its change.
  action mutantFlushForgets(id: str): bool = all {
    state.sync != Done,
    state' = rested({ ...state, sync: Done }),
  }

  // fraktor-added: negative control, a write that fails to sync and puts its change into the index.
  action mutantPublishUnsynced(id: str): bool = all {
    state.last < MAX_OFFSET,
    state.sync == Done,
    state' = {
      val files = state.files.set(id, state.last + 1)
      rested({ ...state, last: state.last + 1, files: files, index: files, sync: Owed(id) })
    },
  }

  // `follow` stays enabled, so that no walk ends before its last step.
  // fraktor-added: the model with a reader that gets unsynced changes.
  action mutantFollowStep: bool = {
    nondet id = IDS.oneOf()
    any { upsert(id), upsertUnsynced(id), follow, mutantFollowUnsynced }
  }

  // fraktor-added: the model with an index that misses a change.
  action mutantFlushStep: bool = {
    nondet id = IDS.oneOf()
    any { upsert(id), upsertUnsynced(id), follow, mutantFlushForgets(id) }
  }

  // fraktor-added: the model with an index that names unsynced changes.
  action mutantPublishStep: bool = {
    nondet id = IDS.oneOf()
    any { upsert(id), load(id), follow, mutantPublishUnsynced(id) }
  }

  // fraktor-added: the index names no change before its sync.
  val indexIsSynced: bool = IDS.forall(id => unsynced(state, id) implies state.index.get(id) < state.files.get(id))

  // fraktor-added: the contract and the rules of the model.
  val invariant: bool = and {
    contract::contractHolds(state.seen),
    indexIsSynced,
    IDS.forall(id => state.files.get(id) <= state.last),
  }

  // fraktor-added: the reader passes a later change of the other state only after the failed sync is complete.
  run failedSyncHoldsBackTest = init
    .then(upsert("a")).then(upsertUnsynced("b")).then(follow)
    .expect(state.last == 2 and state.highest == 1 and state.cursor == 1 and invariant)
    .then(upsertRefused("a")).then(upsert("a")).then(follow)
    .expect(state.cursor == 3 and state.got == Map("a" -> 3, "b" -> 2) and invariant)

  // fraktor-added: a read completes the sync, and the reader gets the change.
  run readCompletesSyncTest = init
    .then(upsertUnsynced("a")).then(follow).expect(state.got.get("a") == 0 and invariant)
    .then(load("b")).expect(state.highest == 1 and invariant)
    .then(follow).expect(state.got.get("a") == 1 and invariant)

  // fraktor-added: a store that is opened again names the unsynced change, and goes on after it.
  run reopenedStoreContinuesTest = init
    .then(upsert("a")).then(follow).then(upsertUnsynced("a")).then(reopen).then(delete("a")).then(follow)
    .expect(state.last == 3 and state.got.get("a") == 3 and invariant)

  // fraktor-added: the negative control breaks the contract.
  run mutantFollowUnsyncedTest = init
    .then(upsertUnsynced("a")).then(mutantFollowUnsynced).expect(state.seen.early and not(invariant))

  // fraktor-added: the negative control breaks the contract.
  run mutantFlushForgetsTest = init
    .then(upsertUnsynced("a")).then(mutantFlushForgets("a")).expect(state.seen.hidden and not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantPublishUnsyncedTest = init.then(mutantPublishUnsynced("a")).expect(not(indexIsSynced) and not(invariant))
}
