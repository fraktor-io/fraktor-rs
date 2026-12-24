// spec-kind: interface
// The deletion that follows a failed save of a snapshot (#2491).
//
// Pekko v2.0.0 sources (persistence/src/main):
// - scala/org/apache/pekko/persistence/snapshot/SnapshotStore.scala:65-84 (when a save fails or exceeds the
//   call-timeout, the store actor calls deleteAsync, and then reports the failure of the save. Both steps are the
//   handling of one message, so "answer" and "tick" do them at once. failed_save_test.rs checks their order. Nobody
//   waits for the future of deleteAsync, so the deletion ends in a step of its own, "endDeletion")
// - SnapshotStore.scala:73, 80-83 and snapshot/local/LocalSnapshotStore.scala:81-89, 209-213 (the deletion has the
//   timestamp 0, so it takes every snapshot with the sequence number, and nobody gets its result)
// - actor/src/main/scala/org/apache/pekko/pattern/CircuitBreaker.scala:804-857 (a save that exceeds its limit goes on)
// - resources/reference.conf:192 (call-timeout 20 s)
//
// Deliberate differences:
// - A caller can cancel a save. Pekko has no such request. The store still judges the save, as Pekko does for an
//   actor that has stopped.
// - There is no circuit breaker (#2673). In Pekko an open one also refuses the deletion.
//
// The model has one persistence ID. Until a deletion has ended, a recovery can still load the snapshot. The store may
// finish a save after its limit, as in Pekko. A deletion that still runs then takes the snapshot, and otherwise the
// snapshot stays.
module persistence_failed_snapshot_save {
  type Action =
    | Init({ deletionsFail: bool })
    | Save({ id: str, seq: int })
    // "failedButStored": the store has the data, but answers with an error.
    | Answer({ id: str, result: str })
    | Cancel({ id: str })
    | EndDeletion({ seq: int })
    | Tick
    | Load

  var lastAction: Action
  var deletionsFail: bool
  var seqs: str -> int
  // The time since the store received the save.
  var ages: str -> int
  // The saves that the store works on.
  var open: Set[str]
  // What the store actor of Pekko decides about each save: "none", "saved", "failed" or "timedOut".
  var verdicts: str -> str
  // What the caller gets.
  var replies: str -> str
  // The saves whose snapshots the store has.
  var kept: Set[str]
  // The number of deletions of each sequence number that the store has received.
  var deletions: int -> int
  // How many of them have not ended.
  var deleting: int -> int
  // The save whose snapshot the last recovery loaded, or "none".
  var loaded: str

  pure val TICK = 10
  pure val LIMIT = 20
  pure val IDS = Set("a", "b", "c")
  pure val SEQS = Set(1, 2)
  pure val RESULTS = Set("saved", "failed", "failedButStored", "panicked")

  pure def mapIds(value: str => a): str -> a = Map("a" -> value("a"), "b" -> value("b"), "c" -> value("c"))
  pure def every(holds: str => bool): bool = and { holds("a"), holds("b"), holds("c") }
  pure def count(holds: str => bool): int =
    (if (holds("a")) 1 else 0) + (if (holds("b")) 1 else 0) + (if (holds("c")) 1 else 0)
  // The saves arrive in the order "a", "b", "c".
  pure def rank(id: str): int = if (id == "a") 1 else if (id == "b") 2 else 3

  def isFailed(id: str): bool = verdicts.get(id) == "failed" or verdicts.get(id) == "timedOut"
  // The time limit of a save, which counts also when its caller has gone.
  def expires(id: str): bool = and { id.in(open), verdicts.get(id) == "none", ages.get(id) + TICK >= LIMIT }
  // Whether the store actor deletes after this verdict.
  pure def deletes(verdict: str): bool = verdict == "failed" or verdict == "timedOut"
  def withoutNumber(ids: Set[str], seq: int): Set[str] =
    if (deletionsFail) ids else ids.filter(o => seqs.get(o) != seq)

  val nextId = if (seqs.get("a") == 0) "a" else if (seqs.get("b") == 0) "b" else "c"

  action initWith(fails: bool): bool = all {
    lastAction' = Init({ deletionsFail: fails }),
    deletionsFail' = fails,
    seqs' = mapIds(_ => 0),
    ages' = mapIds(_ => 0),
    open' = Set(),
    verdicts' = mapIds(_ => "none"),
    replies' = mapIds(_ => "none"),
    kept' = Set(),
    deletions' = Map(1 -> 0, 2 -> 0),
    deleting' = Map(1 -> 0, 2 -> 0),
    loaded' = "none",
  }

  action init = {
    nondet fails = Set(true, false).oneOf()
    initWith(fails)
  }

  action save(id: str, seq: int): bool = all {
    id == nextId and seqs.get(id) == 0,
    lastAction' = Save({ id: id, seq: seq }),
    seqs' = seqs.set(id, seq),
    open' = open.union(Set(id)),
    deletionsFail' = deletionsFail, ages' = ages, verdicts' = verdicts, replies' = replies, kept' = kept,
    deletions' = deletions, deleting' = deleting, loaded' = loaded,
  }

  action answer(id: str, result: str): bool = {
    val seq = seqs.get(id)
    val isLate = verdicts.get(id) != "none"
    val verdict = if (isLate) verdicts.get(id) else if (result == "saved") "saved" else "failed"
    val isDeleted = not(isLate) and deletes(verdict)
    all {
      id.in(open),
      lastAction' = Answer({ id: id, result: result }),
      open' = open.exclude(Set(id)),
      verdicts' = verdicts.set(id, verdict),
      replies' = if (replies.get(id) == "none") replies.set(id, verdict) else replies,
      kept' = if (result == "saved" or result == "failedButStored") kept.union(Set(id)) else kept,
      deletions' = if (isDeleted) deletions.set(seq, deletions.get(seq) + 1) else deletions,
      deleting' = if (isDeleted) deleting.set(seq, deleting.get(seq) + 1) else deleting,
      deletionsFail' = deletionsFail, seqs' = seqs, ages' = ages, loaded' = loaded,
    }
  }

  action endDeletion(seq: int): bool = all {
    deleting.get(seq) > 0,
    lastAction' = EndDeletion({ seq: seq }),
    kept' = withoutNumber(kept, seq),
    deleting' = deleting.set(seq, deleting.get(seq) - 1),
    deletionsFail' = deletionsFail, seqs' = seqs, ages' = ages, open' = open, verdicts' = verdicts,
    replies' = replies, deletions' = deletions, loaded' = loaded,
  }

  // The caller gets its reply at once, and the store goes on.
  action cancel(id: str): bool = all {
    id.in(open) and replies.get(id) == "none",
    lastAction' = Cancel({ id: id }),
    replies' = replies.set(id, "cancelled"),
    deletionsFail' = deletionsFail, seqs' = seqs, ages' = ages, open' = open, verdicts' = verdicts, kept' = kept,
    deletions' = deletions, deleting' = deleting, loaded' = loaded,
  }

  action tick = {
    val expired = IDS.filter(expires)
    val verdict = "timedOut"
    def started(seq: int): int = if (deletes(verdict)) count(id => id.in(expired) and seqs.get(id) == seq) else 0
    all {
      IDS.exists(id => id.in(open) and verdicts.get(id) == "none"),
      lastAction' = Tick,
      ages' = mapIds(id => if (id.in(open) and verdicts.get(id) == "none") ages.get(id) + TICK else ages.get(id)),
      verdicts' = mapIds(id => if (id.in(expired)) verdict else verdicts.get(id)),
      replies' = mapIds(id => if (id.in(expired) and replies.get(id) == "none") verdict else replies.get(id)),
      deletions' = Map(1 -> (deletions.get(1) + started(1)), 2 -> (deletions.get(2) + started(2))),
      deleting' = Map(1 -> (deleting.get(1) + started(1)), 2 -> (deleting.get(2) + started(2))),
      deletionsFail' = deletionsFail, seqs' = seqs, open' = open, kept' = kept, loaded' = loaded,
    }
  }

  // A recovery loads the snapshot with the highest number, and the later one of two with the same number.
  pure def isNewer(numbers: str -> int, one: str, other: str): bool =
    numbers.get(one) > numbers.get(other) or (numbers.get(one) == numbers.get(other) and rank(one) > rank(other))

  action load = {
    def isNewest(id: str): bool =
      id.in(kept) and every(o => o == id or not(o.in(kept)) or isNewer(seqs, id, o))
    all {
      lastAction' = Load,
      loaded' = if (isNewest("a")) "a" else if (isNewest("b")) "b" else if (isNewest("c")) "c" else "none",
      deletionsFail' = deletionsFail, seqs' = seqs, ages' = ages, open' = open, verdicts' = verdicts,
      replies' = replies, kept' = kept, deletions' = deletions, deleting' = deleting,
    }
  }

  action step = {
    nondet id = IDS.oneOf()
    nondet seq = SEQS.oneOf()
    nondet result = RESULTS.oneOf()
    any { save(nextId, seq), answer(id, result), endDeletion(seq), cancel(id), tick, load }
  }

  // Each failed save leads to one deletion of its number, whoever waits for it, and no other save does.
  val eachFailureDeletesOnce = and {
    deletions.get(1) == count(id => isFailed(id) and seqs.get(id) == 1),
    deletions.get(2) == count(id => isFailed(id) and seqs.get(id) == 2),
  }
  // The caller learns the end of the save, and nothing about the deletion, for which it does not wait.
  val replyIsVerdict = every(id => replies.get(id) == "cancelled" or replies.get(id) == verdicts.get(id))
  val silentSaveEnds = every(id => (id.in(open) and verdicts.get(id) == "none") implies ages.get(id) < LIMIT)
  // The snapshot of a failed save is gone once no deletion of its number runs.
  val failedSnapshotIsGone = deletionsFail or every(id =>
    (verdicts.get(id) == "failed" and deleting.get(seqs.get(id)) == 0) implies not(id.in(kept))
  )
  // Only a failure takes away a saved snapshot.
  val savedSnapshotStays = every(id =>
    (verdicts.get(id) == "saved" and IDS.forall(o => isFailed(o) implies seqs.get(o) != seqs.get(id)))
      implies id.in(kept)
  )
  // What the store has stored stays until a deletion ends, also when the save has failed.
  val runningDeletionKeepsSnapshot = match lastAction {
    | Answer(ended) => (ended.result == "saved" or ended.result == "failedButStored") implies ended.id.in(kept)
    | _ => true
  }
  // The deletion takes every snapshot with the number, also the one of an earlier save.
  val wholeNumberIsDeleted = match lastAction {
    | EndDeletion(ended) => deletionsFail or every(o => o.in(kept) implies seqs.get(o) != ended.seq)
    | _ => true
  }

  // One negated "or", so that the model checker proves it in one query.
  val invariant = not(or {
    not(eachFailureDeletesOnce), not(replyIsVerdict), not(silentSaveEnds), not(failedSnapshotIsGone),
    not(savedSnapshotStays), not(runningDeletionKeepsSnapshot), not(wholeNumberIsDeleted),
  })

  run failedSaveTest = initWith(false)
    .then(save("a", 1)).then(answer("a", "saved"))
    .then(save("b", 2)).then(answer("b", "failedButStored"))
    .expect(replies.get("b") == "failed" and deletions.get(2) == 1)
    // The caller has its reply, and the deletion still runs.
    .then(load)
    .expect(loaded == "b")
    .then(endDeletion(2)).then(load)
    .expect(loaded == "a")

  run timedOutSaveTest = initWith(false)
    .then(save("a", 1)).then(tick).then(save("b", 2)).then(tick)
    .expect(replies == Map("a" -> "timedOut", "b" -> "none", "c" -> "none") and deletions.get(1) == 1)
    .then(endDeletion(1)).then(tick)
    .expect(replies.get("b") == "timedOut")
    .then(endDeletion(2))
    // The late end of the save changes nothing for the caller. The store keeps the snapshot.
    .then(answer("a", "saved")).then(answer("b", "failedButStored"))
    .expect(deletions == Map(1 -> 1, 2 -> 1))
    .then(load)
    .expect(loaded == "b")

  // The late save ends before the deletion, which then takes its snapshot.
  run lateSaveBeforeDeletionTest = initWith(false)
    .then(save("a", 1)).then(tick).then(tick).then(answer("a", "saved")).then(load)
    .expect(loaded == "a" and replies.get("a") == "timedOut" and deletions.get(1) == 1)
    .then(endDeletion(1)).then(load)
    .expect(loaded == "none" and deletions.get(1) == 1)

  run cancelledSaveTest = initWith(false)
    .then(save("a", 1)).then(cancel("a"))
    .expect(replies.get("a") == "cancelled" and deletions.get(1) == 0)
    .then(answer("a", "failedButStored"))
    .expect(deletions.get(1) == 1)
    .then(endDeletion(1))
    .expect(kept == Set())
    .then(save("b", 1)).then(cancel("b")).then(tick).then(tick)
    .expect(deletions.get(1) == 2)
    .then(save("c", 2)).then(cancel("c")).then(answer("c", "saved")).then(load)
    .expect(loaded == "c")

  run sameNumberTest = initWith(false)
    .then(save("a", 1)).then(answer("a", "saved"))
    .then(save("b", 1)).then(answer("b", "failed")).then(endDeletion(1))
    .expect(kept == Set())
    .then(save("c", 1)).then(answer("c", "saved")).then(load)
    .expect(loaded == "c" and deletions.get(1) == 1)

  run panickedSaveTest = initWith(false)
    .then(save("a", 1)).then(answer("a", "panicked"))
    .expect(replies.get("a") == "failed" and deletions.get(1) == 1)

  run silentSaveTest = initWith(false)
    .then(save("a", 1)).then(tick).then(tick)
    .expect(replies.get("a") == "timedOut" and deletions.get(1) == 1)

  run failureAfterCancelTest = initWith(false)
    .then(save("a", 1)).then(cancel("a")).then(answer("a", "failed"))
    .expect(replies.get("a") == "cancelled" and deletions.get(1) == 1)

  run failedDeletionTest = initWith(true)
    .then(save("a", 1)).then(answer("a", "failedButStored"))
    .expect(replies.get("a") == "failed" and deletions.get(1) == 1)
    .then(endDeletion(1)).then(load)
    .expect(loaded == "a")
}
