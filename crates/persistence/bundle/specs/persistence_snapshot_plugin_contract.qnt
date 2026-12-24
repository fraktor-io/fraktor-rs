// spec-kind: interface

// What a snapshot store has to do when it is called.
//
// Pekko v2.0.0 (commit 9fbd2283b1cf701c90a1223bf621942c191db61f). A snapshot store extends SnapshotStore
// and implements four methods: loadAsync, saveAsync, and deleteAsync for one snapshot and for all that
// match criteria. Scala paths are below persistence/src/main/scala/org/apache/pekko/persistence/, test
// paths below the same package of src/test, documentation paths below docs/src/main/paradox/. The same
// methods for Java are in persistence/src/main/java/org/apache/pekko/persistence/snapshot/japi/
// SnapshotStorePlugin.java, and the test kit for snapshot stores is persistence-tck/src/main/scala/org/
// apache/pekko/persistence/snapshot/SnapshotStoreSpec.scala. "Code only" marks what the code does and no
// document promises.
//
// What a persistent actor makes of the answers is stated in persistence_recovery_contract.qnt, and the
// other plugin in persistence_journal_plugin_contract.qnt.
//
// What another model imports: the module `persistence_snapshot_plugin_rules`, and nothing else.
//
//   import persistence_snapshot_plugin_rules.* from "./persistence_snapshot_plugin_contract"
//
// 1. Carry one more variable, `var s: Contract`, which starts as `fresh(false)`. It is `fresh(true)` if
//    your store keeps a single snapshot for each persistence id and says so (`only-one-snapshot`).
// 2. Tell it each call and each answer of your store, with the functions under "What the store is asked"
//    and "What the store answers". Each kind of call is numbered from 0 by itself, in the order in which
//    the calls were made. An answer is that of the store, not that of the circuit breaker, which can give
//    up earlier.
//    A snapshot is its place in `s.saves`. That stands for its content and its metadata: a load that finds
//    snapshot 3 has given back both as they were saved (SnapshotStoreSpec.scala:106-109 and 196-210).
//    To delete one snapshot means both bounds at its number and no bound for the time.
//    If there is a snapshot that your store cannot read any more, tell it with `damage`.
// 3. Check `contractHolds(s, quiet)`. `quiet` says that your store has no step left by itself.
//
// What a snapshot store has to do:
//
// - `criteriaAreKept`. A load gives back a snapshot of this persistence id, with a number and a time
//   between the bounds, all included: SnapshotProtocol.scala:159-172 and 189-191,
//   SnapshotStoreSpec.scala:90-125.
// - `youngestIsLoaded`. Of all snapshots that match it gives back the youngest: persistence.md:615,
//   SnapshotStoreSpec.scala:106-125. That is the one with the highest number, and with one number the one
//   that was saved last (175-185). That the number counts before the time is code only:
//   SnapshotProtocol.scala:75-81.
// - `nothingMeansNoSnapshot`. An empty answer means that no snapshot matches, and the actor replays all
//   events. If there is one that cannot be read, the load fails, because events may have been deleted:
//   snapshot/SnapshotStore.scala:141-145. So a save succeeds only when every later load sees the snapshot.
// - `deletedIsNeverLoaded`. A deletion that has succeeded holds for all that match, bounds included:
//   snapshot/SnapshotStore.scala:165 and 174, SnapshotStoreSpec.scala:126-158. It takes no others, or one
//   of the two rules above breaks (159-174).
// - `everyCallEnds`. Every call ends with success or failure: snapshot/japi/SnapshotStorePlugin.java:29,
//   40, 49 and 59.
//
// What a snapshot store can rely on, stated for the caller in the other contracts:
//
// - Its methods are called one after the other. Their futures overlap, also those for one persistence id:
//   persistence-journals.md:79-81, snapshot/SnapshotStore.scala:50-126. An actor can save again before it
//   has heard of the last save, and after a restart it loads while a save is open.
// - The time of a save is that of the clock when the store is asked (line 66). So two saves can have one
//   time, and the later one an earlier time if the clock went back.
// - Nobody asks to load with `SnapshotSelectionCriteria.None`, and the upper bound is at most the number
//   up to which the actor recovers: snapshot/SnapshotStore.scala:51-55, SnapshotProtocol.scala:183-184.
// - Who deletes one snapshot does not name its time. The timestamp is 0 then: Snapshotter.scala:61-63,
//   SnapshotStoreSpec.scala:127.
// - After a failed save the store is asked to delete what has that number, and nobody waits for the answer
//   (snapshot/SnapshotStore.scala:80-84, code only). That can take an earlier snapshot with it.
// - A call that takes longer than `call-timeout` has failed for the caller: snapshot/SnapshotStore.scala:
//   35-41, persistence/src/main/resources/reference.conf:190-194. The store can still finish it.
//
// Where Pekko leaves a choice:
//
// - If the youngest one cannot be read, "the Future should be completed with failure"
//   (snapshot/SnapshotStore.scala:142-143). Pekko's own store for files takes an older one first, up to
//   `max-load-attempts` in all: reference.conf:285-290, snapshot/local/LocalSnapshotStore.scala:59-63 and
//   112-125, SnapshotFailureRobustnessSpec.scala:126-185. The contract allows both, but not to be silent.
// - "Some snapshot store plugins only store the latest snapshot" (reference.conf:204-207). The test kit
//   refuses them (SnapshotStoreSpec.scala:110-125). The contract allows it if the store says so. It leaves
//   open whether the latest is the last one or the one with the highest number.
// - With two snapshots of one number, a store can keep the new one or both
//   (snapshot/local/LocalSnapshotStore.scala:84-86). It makes a difference if the criteria mean the time of
//   the older one only, or if the clock went back. The contract allows both.
//
// Where Pekko promises less than one might expect:
//
// - A failed save can have been stored, or still be stored later, and a failed deletion can have deleted:
//   SnapshotFailureRobustnessSpec.scala:97-107.
// - A load that overlaps a save or a deletion may see its effect or not. If two saves with one number
//   overlap, either can be the one that is left.
// - A store may fail every save and find nothing. An actor gets that one if no store is configured:
//   snapshot/NoSnapshotStore.scala.
//
// Pekko's own store for files does not keep this contract in one case (on the jar). While a snapshot is
// saved with the number and the millisecond of an earlier one, the earlier one is hidden, and for good if
// that save fails (snapshot/local/LocalSnapshotStore.scala:76, 101 and 176). A load gives back an older one
// or nothing. `settledStep` does not get there.
//
// The execution model, by its principles. Sequential processing: a snapshot store is an actor on
// `plugin-dispatcher` (reference.conf:187-188), and its methods run in its turns. They return at once and
// complete a future on any thread. No shared mutable state: such a thread must not touch the state of the
// actor; it can send it a message (snapshot/SnapshotStore.scala:183-189). Let it crash: a snapshot that
// cannot be read is a failed call, and the actor that needs it stops (persistence.md:659).
//
// How it was checked. TLC has searched two systems with one persistence id, two numbers, one deletion and
// one load completely: two saves with two times (4,237,184 states, depth 11), and three saves with one time
// (11,449,630 states, depth 14). Apalache has searched the sizes below up to depth 5. Pekko's own store for
// files, from the published jar, has played 1,000 walks of `settledStep` with up to twelve calls of each
// kind, compared after every load. 16 broken versions, played the same way, differ from it. The other two,
// a save without an end and a damaged snapshot that is hidden, do not show in such walks. 1,050 histories
// of the jar with calls that overlap, failed saves and damaged files keep `contractHolds`; no two saves in
// them have one number and one time. Other stores that the documents allow are accepted: one that keeps all
// snapshots, one that keeps a single one with the highest number, and one that works before it answers.
// Every exception in the rules is needed: without it, one of these stores is refused.
//
// Changed on purpose: nothing that a store or its caller can observe. Numbers, times, contents and
// persistence ids are small integers. The optional metadata for replication are left out.

// The contract as pure functions. This is the module to import.
module persistence_snapshot_plugin_rules {
  // Which snapshots are meant, by their number and their time. All bounds are included.
  type Criteria = { minNumber: int, maxNumber: int, minTime: int, maxTime: int }

  // `how` is "open", "done" or "failed" for each call.
  type Save = {
    owner: int, number: int, time: int, how: str,
    // The saves that had succeeded when it was asked for.
    after: Set[int],
  }
  type Deletion = {
    owner: int, criteria: Criteria, how: str,
    // Which of the snapshots that it means had been saved when it was asked for, and how many saves there
    // were when it ended.
    saved: Set[int], until: int,
  }
  type Load = {
    owner: int, criteria: Criteria, how: str,
    // Its answer: a snapshot, or `Nothing`.
    found: int,
    // What had been saved and what had been deleted for certain when it was asked for.
    saved: Set[int], deleted: Set[int],
  }
  pure val Nothing = -1

  type Contract = {
    // The store says that it keeps a single snapshot for each persistence id.
    keepsOne: bool,
    saves: List[Save],
    deletions: List[Deletion],
    loads: List[Load],
    // Snapshots that the store cannot read any more.
    damaged: Set[int],
  }

  pure def fresh(keepsOne: bool): Contract = {
    keepsOne: keepsOne, saves: List(), deletions: List(), loads: List(), damaged: Set(),
  }

  pure def isMeant(save: Save, owner: int, criteria: Criteria): bool = and {
    save.owner == owner,
    criteria.minNumber <= save.number, save.number <= criteria.maxNumber,
    criteria.minTime <= save.time, save.time <= criteria.maxTime,
  }

  pure def saved(c: Contract): Set[int] = c.saves.indices().filter(id => c.saves[id].how == "done")

  pure def isDeleted(c: Contract, id: int): bool = c.deletions.indices().exists(d =>
    c.deletions[d].how == "done" and id.in(c.deletions[d].saved))

  // A deletion was asked for that can have taken this snapshot with it, whether it succeeded or not.
  pure def isTouched(c: Contract, id: int): bool = c.deletions.indices().exists(d => {
    val deletion = c.deletions[d]
    isMeant(c.saves[id], deletion.owner, deletion.criteria) and
      (deletion.how == "open" or id < deletion.until)
  })

  // The deletion of the other snapshot had succeeded before this one was saved.
  pure def wasGone(c: Contract, other: int, id: int): bool = c.deletions.indices().exists(d => and {
    c.deletions[d].how == "done", other.in(c.deletions[d].saved), c.deletions[d].until <= id,
  })

  // The store can have the other snapshot instead of this one. It may keep one for each number, the last
  // one. If it keeps a single one, that is the last one or the one with the highest number.
  pure def canReplace(c: Contract, other: int, id: int): bool = and {
    other != id, c.saves[other].owner == c.saves[id].owner,
    or {
      and {
        c.keepsOne or c.saves[other].number == c.saves[id].number,
        not(other.in(c.saves[id].after)),
      },
      and { c.keepsOne, c.saves[other].number > c.saves[id].number, not(wasGone(c, other, id)) },
    },
  }

  // What the store is asked. The new snapshot is `c.saves.length()`, and the other calls are counted in the
  // same way.
  pure def askToSave(c: Contract, owner: int, number: int, time: int): Contract = {
    ...c, saves: c.saves.append(
      { owner: owner, number: number, time: time, how: "open", after: saved(c) }),
  }
  pure def askToDelete(c: Contract, owner: int, criteria: Criteria): Contract = {
    ...c, deletions: c.deletions.append({
      owner: owner, criteria: criteria, how: "open", until: 0,
      saved: saved(c).filter(id => isMeant(c.saves[id], owner, criteria)),
    }),
  }
  pure def askToLoad(c: Contract, owner: int, criteria: Criteria): Contract = {
    ...c, loads: c.loads.append({
      owner: owner, criteria: criteria, how: "open", found: Nothing, saved: saved(c),
      deleted: c.saves.indices().filter(id => isDeleted(c, id)),
    }),
  }

  // What the store answers.
  pure def endSave(c: Contract, id: int, how: str): Contract =
    { ...c, saves: c.saves.replaceAt(id, { ...c.saves[id], how: how }) }
  pure def endDeletion(c: Contract, call: int, how: str): Contract =
    { ...c, deletions: c.deletions.replaceAt(call,
      { ...c.deletions[call], how: how, until: c.saves.length() }) }
  pure def answerLoad(c: Contract, call: int, found: int): Contract =
    { ...c, loads: c.loads.replaceAt(call, { ...c.loads[call], how: "done", found: found }) }
  pure def failLoad(c: Contract, call: int): Contract =
    { ...c, loads: c.loads.replaceAt(call, { ...c.loads[call], how: "failed" }) }

  // The store cannot read this snapshot any more, because its file is damaged or its class is gone.
  pure def damage(c: Contract, id: int): Contract = { ...c, damaged: c.damaged.union(Set(id)) }

  // The load has to see this snapshot, or another one in its place.
  pure def isThere(c: Contract, load: Load, id: int): bool = id.in(load.saved) and
    c.saves.indices().forall(other => (other == id or canReplace(c, other, id)) implies
      (isMeant(c.saves[other], load.owner, load.criteria) and not(isTouched(c, other))))

  pure def isUnreadable(c: Contract, id: int): bool =
    c.damaged.exists(other => other == id or canReplace(c, other, id))

  // Snapshots are ordered by number, and those with one number by time. If the clock went back, nobody
  // knows which one of two with one number is left.
  pure def isYounger(c: Contract, id: int, other: int): bool = id != other and or {
    c.saves[id].number > c.saves[other].number,
    c.saves[id].number == c.saves[other].number and c.saves[id].time >= c.saves[other].time,
  }

  pure def everyFind(c: Contract, keeps: (Load, int) => bool): bool = c.loads.indices().forall(l =>
    (c.loads[l].how == "done" and c.loads[l].found != Nothing) implies
      keeps(c.loads[l], c.loads[l].found))

  // The promises of the store.
  pure def criteriaAreKept(c: Contract): bool =
    everyFind(c, (load, found) => isMeant(c.saves[found], load.owner, load.criteria))

  pure def youngestIsLoaded(c: Contract): bool = everyFind(c, (load, found) =>
    c.saves.indices().forall(id => (isThere(c, load, id) and isYounger(c, id, found)) implies
      (canReplace(c, found, id) or isUnreadable(c, id))))

  pure def nothingMeansNoSnapshot(c: Contract): bool = c.loads.indices().forall(l =>
    (c.loads[l].how == "done" and c.loads[l].found == Nothing) implies
      c.saves.indices().forall(id => not(isThere(c, c.loads[l], id))))

  pure def deletedIsNeverLoaded(c: Contract): bool =
    everyFind(c, (load, found) => not(found.in(load.deleted)))

  pure def everyCallEnds(c: Contract, quiet: bool): bool = quiet implies and {
    c.saves.indices().forall(id => c.saves[id].how != "open"),
    c.deletions.indices().forall(d => c.deletions[d].how != "open"),
    c.loads.indices().forall(l => c.loads[l].how != "open"),
  }

  pure def contractHolds(c: Contract, quiet: bool): bool = and {
    criteriaAreKept(c),
    youngestIsLoaded(c),
    nothingMeansNoSnapshot(c),
    deletedIsNeverLoaded(c),
    everyCallEnds(c, quiet),
  }
}

// The simplest snapshot store that keeps the contract, and callers that ask whatever Pekko can ask. It has
// one snapshot for each number, or a single one if it says so.
module persistence_snapshot_plugin_contract {
  import persistence_snapshot_plugin_rules.*

  pure val Owners = Set(0, 1)
  pure val Numbers = Set(1, 2, 3)
  pure val Times = Set(1, 2, 3)
  // How often each method is called.
  pure val MaxSaves = 5
  pure val MaxCalls = 3
  // No bound: Long.MaxValue in Pekko.
  pure val NoBound = 9

  pure val Latest: Criteria = { minNumber: 0, maxNumber: NoBound, minTime: 0, maxTime: NoBound }
  // How a single snapshot is meant.
  pure def only(number: int): Criteria = { ...Latest, minNumber: number, maxNumber: number }
  pure val Selections: Set[Criteria] = Set(
    Latest, { ...Latest, maxNumber: 2 }, { ...Latest, minNumber: 2 }, { ...Latest, maxTime: 2 },
    { ...Latest, minTime: 2 }, { ...Latest, maxNumber: 2, maxTime: 1 }, only(1), only(2), only(3),
  )

  type Store = {
    content: Set[int],
    // Snapshots of failed saves that it can still finish.
    pending: Set[int],
  }

  var s: Contract
  var store: Store

  // The new snapshot takes the place of the one with its number, or of all.
  pure def storing(before: Store, c: Contract, id: int): Store = {
    content: before.content.filter(other => not(and {
      c.saves[other].owner == c.saves[id].owner,
      c.keepsOne or c.saves[other].number == c.saves[id].number,
    })).union(Set(id)),
    pending: before.pending.exclude(Set(id)),
  }
  pure def without(before: Store, ids: Set[int]): Store =
    { ...before, content: before.content.exclude(ids) }

  pure def highestOf(c: Contract, ids: Set[int]): int = ids.fold(Nothing, (best, id) =>
    if (best == Nothing or c.saves[best].number < c.saves[id].number) id else best)
  def meantBy(owner: int, criteria: Criteria): Set[int] =
    store.content.filter(id => isMeant(s.saves[id], owner, criteria))
  def foundFor(owner: int, criteria: Criteria): int =
    highestOf(s, meantBy(owner, criteria).exclude(s.damaged))

  val openSaves = s.saves.indices().filter(id => s.saves[id].how == "open")
  val openDeletions = s.deletions.indices().filter(d => s.deletions[d].how == "open")
  val openLoads = s.loads.indices().filter(l => s.loads[l].how == "open")
  val quiet = and { openSaves == Set(), openDeletions == Set(), openLoads == Set() }

  action change(after: Contract, kept: Store): bool = all {
    after.saves.length() <= MaxSaves, after.deletions.length() <= MaxCalls,
    after.loads.length() <= MaxCalls,
    s' = after, store' = kept,
  }

  // The calls.
  action asksToSave(owner: int, number: int, time: int): bool =
    change(askToSave(s, owner, number, time), store)
  action asksToDelete(owner: int, criteria: Criteria): bool =
    change(askToDelete(s, owner, criteria), store)
  action asksToLoad(owner: int, criteria: Criteria): bool =
    change(askToLoad(s, owner, criteria), store)

  // The answers. The store does the work at that moment.
  action saveSucceeds(id: int): bool = change(endSave(s, id, "done"), storing(store, s, id))
  action saveFails(id: int, isStored: bool): bool = change(endSave(s, id, "failed"),
    if (isStored) storing(store, s, id) else { ...store, pending: store.pending.union(Set(id)) })
  action failedSaveLands(id: int): bool = change(s, storing(store, s, id))
  action deletionEnds(call: int, how: str, taken: Set[int]): bool =
    change(endDeletion(s, call, how), without(store, taken))
  // If it cannot read a snapshot, it takes an older one. If there is none, the load fails.
  action loadSucceeds(call: int): bool = {
    val load = s.loads[call]
    val found = foundFor(load.owner, load.criteria)
    all {
      found != Nothing or meantBy(load.owner, load.criteria) == Set(),
      change(answerLoad(s, call, found), store),
    }
  }
  action loadFails(call: int): bool = change(failLoad(s, call), store)
  action snapshotIsDamaged(id: int): bool = change(damage(s, id), store)

  def takenBy(call: int): Set[int] = meantBy(s.deletions[call].owner, s.deletions[call].criteria)

  action init = {
    nondet keepsOne = Set(false, true).oneOf()
    all { s' = fresh(keepsOne), store' = { content: Set(), pending: Set() } }
  }
  action step = any {
    {
      nondet owner = Owners.oneOf()
      nondet number = Numbers.oneOf()
      nondet time = Times.oneOf()
      asksToSave(owner, number, time)
    },
    {
      nondet owner = Owners.oneOf()
      nondet criteria = Selections.oneOf()
      any { asksToDelete(owner, criteria), asksToLoad(owner, criteria) }
    },
    { nondet id = openSaves.oneOf() any { saveSucceeds(id), saveFails(id, true), saveFails(id, false) } },
    { nondet id = store.pending.oneOf() failedSaveLands(id) },
    { nondet call = openDeletions.oneOf() deletionEnds(call, "done", takenBy(call)) },
    {
      nondet call = openDeletions.oneOf()
      nondet taken = takenBy(call).powerset().oneOf()
      deletionEnds(call, "failed", taken)
    },
    { nondet call = openLoads.oneOf() any { loadSucceeds(call), loadFails(call) } },
    { nondet id = store.content.exclude(s.damaged).oneOf() snapshotIsDamaged(id) },
  }

  val invariant = contractHolds(s, quiet)

  // A call with its answer in one step: the store does its work at once.
  action savesAs(owner: int, number: int, time: int, keeps: (Contract, int) => Store,
    hears: (Contract, int) => Contract): bool = {
    val asked = askToSave(s, owner, number, time)
    val id = s.saves.length()
    change(hears(asked, id), keeps(asked, id))
  }
  action deletesAs(owner: int, criteria: Criteria, kept: Store): bool =
    change(endDeletion(askToDelete(s, owner, criteria), s.deletions.length(), "done"), kept)
  action loadsAs(owner: int, criteria: Criteria, found: int): bool =
    change(answerLoad(askToLoad(s, owner, criteria), s.loads.length(), found), store)

  pure def isDone(c: Contract, id: int): Contract = endSave(c, id, "done")
  action saves(owner: int, number: int, time: int): bool =
    savesAs(owner, number, time, (c, id) => storing(store, c, id), isDone)
  action deletes(owner: int, criteria: Criteria): bool =
    deletesAs(owner, criteria, without(store, meantBy(owner, criteria)))
  action loads(owner: int, criteria: Criteria): bool =
    loadsAs(owner, criteria, foundFor(owner, criteria))

  // The part of the behavior with one possible outcome, for the replay on a real store. A snapshot is
  // loaded only if the contract leaves no choice, so that a store may also keep more than this one does.
  def possible(owner: int, criteria: Criteria): Set[int] =
    s.saves.indices().union(Set(Nothing)).filter(found =>
      contractHolds(answerLoad(askToLoad(s, owner, criteria), s.loads.length(), found), true))
  action settledStep = any {
    {
      nondet owner = Owners.oneOf()
      nondet number = Numbers.oneOf()
      nondet time = Times.oneOf()
      saves(owner, number, time)
    },
    {
      nondet owner = Owners.oneOf()
      nondet criteria = Selections.oneOf()
      any {
        deletes(owner, criteria),
        all { possible(owner, criteria).size() == 1, loads(owner, criteria) },
      }
    },
  }

  // Broken versions of a call with its answer. None is part of `step`; each run below names what catches
  // it. One is taken only where it makes a difference.
  action savesWrongly(keeps: (Contract, int) => Store): bool = {
    nondet owner = Owners.oneOf()
    nondet number = Numbers.oneOf()
    nondet time = Times.oneOf()
    val id = s.saves.length()
    val asked = askToSave(s, owner, number, time)
    all { keeps(asked, id) != storing(store, asked, id), savesAs(owner, number, time, keeps, isDone) }
  }
  action saveBugStoresNothing = savesWrongly((c, id) => store)
  // It does not write if there is a snapshot with this number.
  action saveBugKeepsTheOldOne = savesWrongly((c, id) =>
    if (store.content.exists(other =>
      c.saves[other].owner == c.saves[id].owner and c.saves[other].number == c.saves[id].number)) store
    else storing(store, c, id))
  // It keeps a single snapshot and does not say so.
  action saveBugKeepsOneInSecret =
    savesWrongly((c, id) => storing(store, { ...c, keepsOne: true }, id))
  // It keeps the one with the highest number, and still knows that number after the deletion.
  action saveBugRemembersTheHighest = savesWrongly((c, id) =>
    if (c.keepsOne and c.saves.indices().exists(other =>
      c.saves[other].owner == c.saves[id].owner and c.saves[other].number > c.saves[id].number)) store
    else storing(store, c, id))
  action saveBugNeverEnds = {
    nondet owner = Owners.oneOf()
    nondet number = Numbers.oneOf()
    savesAs(owner, number, 1, (c, id) => storing(store, c, id), (c, id) => c)
  }

  action deletesWrongly(takes: (int, Criteria) => Set[int]): bool = {
    nondet owner = Owners.oneOf()
    nondet criteria = Selections.oneOf()
    all {
      takes(owner, criteria) != meantBy(owner, criteria),
      deletesAs(owner, criteria, without(store, takes(owner, criteria))),
    }
  }
  action deletionBugTakesNothing = deletesWrongly((owner, criteria) => Set())
  action deletionBugKeepsTheLast = deletesWrongly((owner, criteria) =>
    meantBy(owner, { ...criteria, maxNumber: criteria.maxNumber - 1 }))
  action deletionBugIgnoresTheLowerBound = deletesWrongly((owner, criteria) =>
    meantBy(owner, { ...criteria, minNumber: 0 }))
  action deletionBugIgnoresTheTime = deletesWrongly((owner, criteria) =>
    meantBy(owner, { ...criteria, minTime: 0, maxTime: NoBound }))
  action deletionBugIgnoresTheOwner = deletesWrongly((owner, criteria) =>
    Owners.map(other => meantBy(other, criteria)).flatten())

  action loadsWrongly(finds: (int, Criteria) => int): bool = {
    nondet owner = Owners.oneOf()
    nondet criteria = Selections.oneOf()
    all {
      possible(owner, criteria).size() == 1,
      not(finds(owner, criteria).in(possible(owner, criteria))),
      loadsAs(owner, criteria, finds(owner, criteria)),
    }
  }
  action loadBugOldestFirst = loadsWrongly((owner, criteria) =>
    meantBy(owner, criteria).fold(Nothing, (best, id) =>
      if (best == Nothing or s.saves[id].number < s.saves[best].number) id else best))
  // It takes the one that was saved last, whatever its number is.
  action loadBugLastSavedFirst = loadsWrongly((owner, criteria) =>
    meantBy(owner, criteria).fold(Nothing, (best, id) => if (best < id) id else best))
  action loadBugIgnoresTheNumbers = loadsWrongly((owner, criteria) =>
    foundFor(owner, { ...criteria, minNumber: 0, maxNumber: NoBound }))
  action loadBugIgnoresTheTimes = loadsWrongly((owner, criteria) =>
    foundFor(owner, { ...criteria, minTime: 0, maxTime: NoBound }))
  action loadBugIgnoresTheOwner = loadsWrongly((owner, criteria) => foundFor(1 - owner, criteria))
  // Deleted snapshots are only marked.
  action loadBugShowsTheDeleted = loadsWrongly((owner, criteria) => highestOf(s,
    saved(s).filter(id => isMeant(s.saves[id], owner, criteria))))
  // It cannot read the snapshot and says that there is none.
  action loadBugHidesTheDamage = {
    nondet owner = Owners.oneOf()
    nondet criteria = Selections.oneOf()
    all {
      meantBy(owner, criteria) != Set(), foundFor(owner, criteria) == Nothing,
      loadsAs(owner, criteria, Nothing),
    }
  }
  action loadBugNeverEnds = {
    nondet owner = Owners.oneOf()
    asksToLoad(owner, Latest)
  }

  // What the runs below begin with and ask for.
  action starts(keepsOne: bool): bool =
    all { s' = fresh(keepsOne), store' = { content: Set(), pending: Set() } }
  def lastFound: int = s.loads[s.loads.length() - 1].found
  action asksAll = any { loads(0, Latest), loads(1, Latest) }

  run youngestIsLoadedTest =
    starts(false).then(saves(0, 1, 1)).then(saves(0, 3, 2)).then(saves(0, 2, 3)).then(saves(1, 3, 3))
      .then(loads(0, Latest)).expect(invariant and lastFound == 1)
      .then(loads(0, { ...Latest, maxNumber: 2 })).expect(invariant and lastFound == 2)
      .then(loads(0, { ...Latest, maxNumber: 2, maxTime: 1 })).expect(invariant and lastFound == 0)

  run nothingIsNoFailureTest =
    starts(false).then(loads(0, Latest)).expect(invariant and lastFound == Nothing)
      .then(saves(0, 3, 1)).then(loads(1, Latest)).expect(invariant and lastFound == Nothing)
      .then(loads(0, { ...Latest, maxNumber: 2 })).expect(invariant and lastFound == Nothing)

  // A store may keep one snapshot for each number, or all. It makes a difference only for the times.
  run numberIsUsedTwiceTest =
    starts(false).then(saves(0, 2, 1)).then(saves(0, 2, 3))
      .then(loads(0, Latest)).expect(invariant and lastFound == 1 and possible(0, Latest) == Set(1))
      .then(loads(0, { ...Latest, maxTime: 2 }))
      .expect(invariant and lastFound == Nothing and
        possible(0, { ...Latest, maxTime: 2 }) == Set(0, Nothing))
      // The clock went back.
      .then(saves(0, 2, 2)).expect(possible(0, Latest) == Set(1, 2))

  run deletionKeepsTheOthersTest =
    starts(false).then(saves(0, 1, 1)).then(saves(0, 2, 2)).then(saves(0, 3, 3)).then(saves(1, 2, 2))
      .then(deletes(0, only(3))).then(loads(0, Latest)).expect(invariant and lastFound == 1)
      .then(deletes(0, { ...Latest, maxTime: 2 })).then(loads(0, Latest))
      .expect(invariant and lastFound == Nothing)
      .then(loads(1, Latest)).expect(invariant and lastFound == 3)

  // A failed save can be stored, at once or later. A later one with its number does not end that.
  run failedSaveCanBeStoredTest =
    starts(false).then(saves(0, 1, 1)).then(asksToSave(0, 2, 2)).then(saveFails(1, false))
      .then(loads(0, Latest)).expect(invariant and lastFound == 0)
      .then(failedSaveLands(1)).then(loads(0, Latest)).expect(invariant and lastFound == 1)
      .then(asksToSave(0, 3, 2)).then(saveFails(2, false)).then(saves(0, 3, 3)).then(failedSaveLands(2))
      .then(loads(0, Latest)).expect(invariant and lastFound == 2)

  // A save that has succeeded is there, as itself or replaced by one that nobody has heard of yet.
  run savesOverlapTest =
    starts(false).then(asksToSave(0, 2, 1)).then(asksToSave(0, 2, 2))
      .then(saveSucceeds(1)).then(saveSucceeds(0)).then(loads(0, Latest))
      .expect(invariant and quiet and lastFound == 0 and possible(0, Latest) == Set(0, 1))
      .then(asksToSave(0, 2, 3)).then(loads(0, Latest)).expect(invariant and lastFound == 0)
      .then(loads(0, only(2))).expect(invariant)
      .expect(not(nothingMeansNoSnapshot(
        answerLoad(askToLoad(s, 0, Latest), s.loads.length(), Nothing))))

  // A load that overlaps a deletion may give the snapshot back or not, and so may one behind a deletion
  // that has failed.
  run callsOverlapTest =
    starts(false).then(saves(0, 1, 1)).then(saves(0, 2, 2)).then(asksToLoad(0, Latest))
      .then(asksToDelete(0, Latest)).then(loadSucceeds(0)).then(deletionEnds(0, "failed", Set(1)))
      .expect(invariant and quiet and lastFound == 1)
      .then(loads(0, Latest)).expect(invariant and lastFound == 0)
      .expect(possible(0, Latest) == Set(0, 1, Nothing))

  // An older one is better than nothing, but nothing would be wrong.
  run damagedSnapshotTest =
    starts(false).then(saves(0, 1, 1)).then(saves(0, 2, 2)).then(snapshotIsDamaged(1))
      .then(loads(0, Latest)).expect(invariant and lastFound == 0)
      .then(asksToLoad(0, only(2))).expect(foundFor(0, only(2)) == Nothing)
      .then(loadFails(1)).expect(invariant and quiet)

  run storeKeepsOneTest =
    starts(true).then(saves(0, 1, 1)).then(saves(0, 2, 2)).then(loads(0, only(1)))
      .expect(invariant and lastFound == Nothing)
      // The last one or the highest one: that is not said. But a deleted one does not count.
      .then(saves(0, 1, 3)).then(loads(0, Latest))
      .expect(invariant and lastFound == 2 and possible(0, Latest) == Set(1, 2))
      .then(deletes(0, Latest)).then(saves(0, 1, 3)).expect(possible(0, Latest) == Set(3))

  // What an actor gets that has not configured any store: NoSnapshotStore.scala.
  run noSnapshotStoreTest =
    starts(false).then(asksToSave(0, 1, 1)).then(saveFails(0, false)).then(loads(0, Latest))
      .then(asksToDelete(0, Latest)).then(deletionEnds(0, "failed", Set()))
      .expect(invariant and quiet and lastFound == Nothing)

  run saveBugStoresNothingTest =
    starts(false).then(saveBugStoresNothing).then(loads(0, Latest)).then(loads(1, Latest))
      .expect(criteriaAreKept(s) and not(nothingMeansNoSnapshot(s)))

  run saveBugKeepsTheOldOneTest =
    starts(false).then(saves(0, 2, 1)).then(saveBugKeepsTheOldOne).then(loads(0, Latest))
      .expect(nothingMeansNoSnapshot(s) and not(youngestIsLoaded(s)))

  run saveBugKeepsOneInSecretTest =
    starts(false).then(saves(0, 1, 1)).then(saveBugKeepsOneInSecret).then(loads(0, Latest))
      .expect(invariant).then(loads(0, only(1))).expect(not(nothingMeansNoSnapshot(s)))

  run saveBugRemembersTheHighestTest =
    starts(true).then(saves(0, 3, 1)).then(deletes(0, Latest)).then(saveBugRemembersTheHighest)
      .then(loads(0, Latest)).expect(deletedIsNeverLoaded(s) and not(nothingMeansNoSnapshot(s)))

  run saveBugNeverEndsTest =
    starts(false).then(saveBugNeverEnds).then(asksAll).expect(invariant and not(everyCallEnds(s, true)))

  run deletionBugTakesNothingTest =
    starts(false).then(saves(0, 2, 2)).then(deletionBugTakesNothing).then(loads(0, Latest))
      .expect(youngestIsLoaded(s) and not(deletedIsNeverLoaded(s)))

  run deletionBugKeepsTheLastTest =
    starts(false).then(saves(0, 2, 1)).then(deletionBugKeepsTheLast).then(loads(0, Latest))
      .expect(youngestIsLoaded(s) and not(deletedIsNeverLoaded(s)))

  run deletionBugIgnoresTheLowerBoundTest =
    starts(false).then(saves(0, 1, 2)).then(deletionBugIgnoresTheLowerBound).then(loads(0, only(1)))
      .expect(deletedIsNeverLoaded(s) and not(nothingMeansNoSnapshot(s)))

  run deletionBugIgnoresTheTimeTest =
    starts(false).then(saves(0, 2, 3)).then(deletionBugIgnoresTheTime).then(loads(0, Latest))
      .expect(deletedIsNeverLoaded(s) and not(nothingMeansNoSnapshot(s)))

  run deletionBugIgnoresTheOwnerTest =
    starts(false).then(saves(0, 2, 2)).then(deletionBugIgnoresTheOwner).then(loads(0, Latest))
      .expect(deletedIsNeverLoaded(s) and not(nothingMeansNoSnapshot(s)))

  run loadBugOldestFirstTest =
    starts(false).then(saves(0, 1, 1)).then(saves(0, 2, 2)).then(loadBugOldestFirst)
      .expect(criteriaAreKept(s) and not(youngestIsLoaded(s)))

  run loadBugLastSavedFirstTest =
    starts(false).then(saves(0, 2, 1)).then(saves(0, 1, 2)).then(loadBugLastSavedFirst)
      .expect(criteriaAreKept(s) and not(youngestIsLoaded(s)))

  run loadBugIgnoresTheNumbersTest =
    starts(false).then(saves(0, 3, 1)).then(loadBugIgnoresTheNumbers).expect(not(criteriaAreKept(s)))

  run loadBugIgnoresTheTimesTest =
    starts(false).then(saves(0, 2, 3)).then(loadBugIgnoresTheTimes).expect(not(criteriaAreKept(s)))

  run loadBugIgnoresTheOwnerTest =
    starts(false).then(saves(0, 2, 2)).then(loadBugIgnoresTheOwner)
      .expect(not(criteriaAreKept(s)) or not(nothingMeansNoSnapshot(s)))

  run loadBugShowsTheDeletedTest =
    starts(false).then(saves(0, 2, 2)).then(deletes(0, Latest)).then(loadBugShowsTheDeleted)
      .expect(criteriaAreKept(s) and not(deletedIsNeverLoaded(s)))

  run loadBugHidesTheDamageTest =
    starts(false).then(saves(0, 2, 2)).then(snapshotIsDamaged(0)).then(loadBugHidesTheDamage)
      .expect(youngestIsLoaded(s) and not(nothingMeansNoSnapshot(s)))

  run loadBugNeverEndsTest =
    starts(false).then(loadBugNeverEnds).expect(invariant and not(everyCallEnds(s, true)))
}
