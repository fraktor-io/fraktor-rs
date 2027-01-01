// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// What `xtask itf-cache push` changes in the bucket, in which order, and how it ends.
//
// The command asks the health probe and then works on all blobs at once: a `HEAD` for each, and a `PUT`
// for each that the bucket lacks. With `--snapshot` it does the same for the snapshot, once every blob is
// there. A refused request fails the run. Blobs whose requests are on their way are still finished, but
// nothing new begins, so a snapshot never stands for blobs that could not be checked or uploaded.
//
// This is a model of its own. `itf_cache_fetch_boundary.qnt` is about the sources of missing traces and
// writes to no bucket, and `itf_cache_size_cap_boundary.qnt` is about a lockfile and has no server.
//
// The model has two blobs, fewer than the command has threads, so both always begin. A trace that differs
// from its manifest, missing credentials, and `--snapshot-out` are not in it: they need no answer from the
// bucket, and `tests/itf_cache_remote.rs` covers them.
//
// Pekko: no counterpart.
module itf_cache_push_rules {
  // fraktor-added: what a push can store. The first two are the blobs.
  type Object = First | Second | Snapshot

  // fraktor-added: what the server sees.
  type Request = Probe | Head(Object) | Put(Object)

  // fraktor-added: how the command ended.
  type Outcome = Running | Published | Failed

  // fraktor-added: one push, as the user and the server see it. `before` is what the bucket had at its
  // start, `wanted` what it has to have at the end, `waiting` the requests without an answer, and `sent`
  // and `refused` all requests so far that were sent and refused.
  type Contract = {
    before: Set[Object],
    wanted: Set[Object],
    bucket: Set[Object],
    waiting: Set[Request],
    sent: Set[Request],
    refused: Set[Request],
    outcome: Outcome,
  }

  // fraktor-added: the blobs.
  pure val BLOBS: Set[Object] = Set(First, Second)

  // fraktor-added: every object.
  pure val OBJECTS: Set[Object] = Set(First, Second, Snapshot)

  // fraktor-added: both requests for the snapshot.
  pure val FOR_SNAPSHOT: Set[Request] = Set(Head(Snapshot), Put(Snapshot))

  // fraktor-added: the run goes on while a request waits. It succeeds only when nothing was refused and
  // everything is there, and fails only when something was refused.
  pure def outcomeIsRight(c: Contract): bool = match c.outcome {
    | Running => c.waiting != Set()
    | Published => c.waiting == Set() and c.refused == Set() and c.wanted.subseteq(c.bucket)
    | Failed => c.waiting == Set() and c.refused != Set()
  }

  // fraktor-added: what the bucket has is neither sent again nor lost, and only an upload adds to it.
  pure def uploadsAreRight(c: Contract): bool = and {
    c.before.forall(object => not(c.sent.contains(Put(object)))),
    c.bucket.forall(object => not(c.waiting.contains(Put(object)))),
    c.before.subseteq(c.bucket),
    c.bucket.exclude(c.before).forall(object => c.sent.contains(Put(object))),
  }

  // fraktor-added: the snapshot is touched only if it is wanted, and only after every blob is known to be
  // in the bucket.
  pure def snapshotIsLast(c: Contract): bool =
    c.sent.intersect(FOR_SNAPSHOT) != Set() implies and {
      c.wanted.contains(Snapshot),
      BLOBS.subseteq(c.bucket),
      c.refused.subseteq(FOR_SNAPSHOT),
    }

  // fraktor-added: a bucket that fails its probe gets no other request.
  pure def probeIsFirst(c: Contract): bool =
    c.waiting.contains(Probe) or c.refused.contains(Probe) implies c.sent == Set(Probe)

  // fraktor-added: what every push keeps to.
  pure def contractHolds(c: Contract): bool =
    and { outcomeIsRight(c), uploadsAreRight(c), snapshotIsLast(c), probeIsFirst(c) }
}

module itf_cache_push_boundary {
  import itf_cache_push_rules.*

  // fraktor-added: one record.
  type State = { seen: Contract }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Begin({ bucket: Set[Object], snapshot: bool })
    | Repeat({ snapshot: bool })
    | Answer({ request: Request, refuse: bool })
    | MutantUploadExisting
    | MutantSnapshotEarly
    | MutantAcceptRefusal

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // fraktor-added: a push has asked the health probe of a bucket with these objects.
  pure def started(bucket: Set[Object], snapshot: bool): State = {
    seen: {
      before: bucket,
      wanted: if (snapshot) OBJECTS else BLOBS,
      bucket: bucket,
      waiting: Set(Probe),
      sent: Set(Probe),
      refused: Set(),
      outcome: Running,
    },
  }

  // fraktor-added: what the command sends next for the object of an accepted request.
  pure def followUp(c: Contract, request: Request): Set[Request] = match request {
    | Probe => BLOBS.map(blob => Head(blob))
    | Head(object) => if (c.bucket.contains(object)) Set() else Set(Put(object))
    | Put(object) => Set()
  }

  // fraktor-added: what the bucket has after an accepted request.
  pure def stored(c: Contract, request: Request): Set[Object] = match request {
    | Put(object) => c.bucket.union(Set(object))
    | _ => c.bucket
  }

  // fraktor-added: the contract after the server has answered `request`. When nothing waits any more, the
  // run goes on to the snapshot once, or ends.
  pure def answered(c: Contract, request: Request, refuse: bool): Contract = {
    pure val refused = if (refuse) c.refused.union(Set(request)) else c.refused
    pure val after = if (refuse) Set() else followUp(c, request)
    pure val open = c.waiting.exclude(Set(request)).union(after)
    pure val goesOn = and {
      open == Set(),
      refused == Set(),
      c.wanted.contains(Snapshot),
      not(c.sent.contains(Head(Snapshot))),
    }
    pure val waiting = if (goesOn) Set(Head(Snapshot)) else open
    {
      ...c,
      bucket: if (refuse) c.bucket else stored(c, request),
      waiting: waiting,
      sent: c.sent.union(waiting),
      refused: refused,
      outcome: if (waiting != Set()) Running else if (refused == Set()) Published else Failed,
    }
  }

  // fraktor-added: the first push to this bucket.
  action begin(bucket: Set[Object], snapshot: bool): bool = all {
    state' = started(bucket, snapshot),
    lastAction' = Begin({ bucket: bucket, snapshot: snapshot }),
  }

  // fraktor-added: the next push, to the bucket that the last one left.
  action repeat(snapshot: bool): bool = all {
    state.seen.outcome != Running,
    state' = started(state.seen.bucket, snapshot),
    lastAction' = Repeat({ snapshot: snapshot }),
  }

  // fraktor-added: the server accepts or refuses one of the waiting requests.
  action answer(request: Request, refuse: bool): bool = all {
    state.seen.waiting.contains(request),
    state' = { seen: answered(state.seen, request, refuse) },
    lastAction' = Answer({ request: request, refuse: refuse }),
  }

  // fraktor-added: any bucket. It may even have a snapshot without the blobs.
  action init: bool = {
    nondet bucket = OBJECTS.powerset().oneOf()
    nondet snapshot = Set(true, false).oneOf()
    begin(bucket, snapshot)
  }

  // fraktor-added: next-state relation of the model. The requests are answered in any order.
  action step: bool = any {
    all {
      state.seen.waiting != Set(),
      nondet request = state.seen.waiting.oneOf()
      nondet refuse = Set(true, false).oneOf()
      answer(request, refuse),
    },
    all {
      nondet snapshot = Set(true, false).oneOf()
      repeat(snapshot),
    },
  }

  // fraktor-added: negative control, a push that sends a blob although the bucket has it.
  action mutantUploadExisting: bool = all {
    state.seen.bucket.contains(First),
    state.seen.waiting.contains(Head(First)),
    state' = {
      seen: {
        ...state.seen,
        waiting: state.seen.waiting.exclude(Set(Head(First))).union(Set(Put(First))),
        sent: state.seen.sent.union(Set(Put(First))),
      },
    },
    lastAction' = MutantUploadExisting,
  }

  // fraktor-added: negative control, a push that goes on to the snapshot although a blob is not there.
  action mutantSnapshotEarly: bool = all {
    not(BLOBS.subseteq(state.seen.bucket)),
    state' = {
      seen: {
        ...state.seen,
        waiting: state.seen.waiting.union(Set(Head(Snapshot))),
        sent: state.seen.sent.union(Set(Head(Snapshot))),
        outcome: Running,
      },
    },
    lastAction' = MutantSnapshotEarly,
  }

  // fraktor-added: negative control, a push that succeeds although a request was refused.
  action mutantAcceptRefusal: bool = all {
    state.seen.outcome == Failed,
    state' = { seen: { ...state.seen, outcome: Published } },
    lastAction' = MutantAcceptRefusal,
  }

  // fraktor-added: the contract at every step.
  val invariant: bool = contractHolds(state.seen)

  // fraktor-added: an empty bucket gets both blobs, and the snapshot after the slower one.
  run emptyBucketTest = begin(Set(), true)
    .then(answer(Probe, false)).then(answer(Head(First), false)).then(answer(Head(Second), false))
    .then(answer(Put(Second), false)).expect(state.seen.waiting == Set(Put(First)) and invariant)
    .then(answer(Put(First), false)).expect(state.seen.waiting == Set(Head(Snapshot)) and invariant)
    .then(answer(Head(Snapshot), false)).then(answer(Put(Snapshot), false))
    .expect(state.seen.outcome == Published and state.seen.bucket == OBJECTS and invariant)

  // fraktor-added: without `--snapshot` the push ends with the blobs.
  run withoutSnapshotTest = begin(Set(), false)
    .then(answer(Probe, false)).then(answer(Head(Second), false)).then(answer(Put(Second), false))
    .then(answer(Head(First), false)).then(answer(Put(First), false))
    .expect(state.seen.outcome == Published and state.seen.bucket == BLOBS and invariant)

  // fraktor-added: a blob that the bucket has is not sent.
  run existingBlobTest = begin(Set(First), false)
    .then(answer(Probe, false)).then(answer(Head(Second), false)).then(answer(Put(Second), false))
    .then(answer(Head(First), false))
    .expect(state.seen.outcome == Published and not(state.seen.sent.contains(Put(First))) and invariant)

  // fraktor-added: a second push finds everything and uploads nothing.
  run repeatedPushTest = begin(BLOBS, true)
    .then(answer(Probe, false)).then(answer(Head(First), false)).then(answer(Head(Second), false))
    .then(answer(Head(Snapshot), false)).then(answer(Put(Snapshot), false))
    .expect(state.seen.outcome == Published and invariant)
    .then(repeat(true)).then(answer(Probe, false)).then(answer(Head(Second), false))
    .then(answer(Head(First), false)).then(answer(Head(Snapshot), false))
    .expect(state.seen.outcome == Published and OBJECTS.forall(o => not(state.seen.sent.contains(Put(o)))))

  // fraktor-added: a refused upload fails the push before the snapshot, and the next push sends only what
  // is still missing.
  run refusedUploadTest = begin(Set(), true)
    .then(answer(Probe, false)).then(answer(Head(First), false)).then(answer(Head(Second), false))
    .then(answer(Put(Second), false)).then(answer(Put(First), true))
    .expect(state.seen.outcome == Failed and state.seen.bucket == Set(Second) and invariant)
    .then(repeat(true)).then(answer(Probe, false)).then(answer(Head(Second), false))
    .then(answer(Head(First), false)).then(answer(Put(First), false))
    .then(answer(Head(Snapshot), false)).then(answer(Put(Snapshot), false))
    .expect(state.seen.outcome == Published and state.seen.bucket == OBJECTS and invariant)

  // fraktor-added: after a refusal the other blob is finished, and the snapshot is not begun although the
  // bucket has every blob.
  run refusedHeadTest = begin(Set(First), true)
    .then(answer(Probe, false)).then(answer(Head(First), true))
    .expect(state.seen.outcome == Running and invariant)
    .then(answer(Head(Second), false)).then(answer(Put(Second), false))
    .expect(state.seen.outcome == Failed and state.seen.bucket == BLOBS and invariant)

  // fraktor-added: a bucket that fails its probe gets nothing.
  run refusedProbeTest = begin(Set(), true)
    .then(answer(Probe, true)).expect(state.seen.outcome == Failed and state.seen.bucket == Set() and invariant)

  // fraktor-added: a refused snapshot fails the push.
  run refusedSnapshotTest = begin(BLOBS, true)
    .then(answer(Probe, false)).then(answer(Head(First), false)).then(answer(Head(Second), false))
    .then(answer(Head(Snapshot), false)).then(answer(Put(Snapshot), true))
    .expect(state.seen.outcome == Failed and state.seen.bucket == BLOBS and invariant)

  // fraktor-added: the first negative control breaks the contract.
  run mutantUploadExistingTest = begin(Set(First), false)
    .then(answer(Probe, false)).then(mutantUploadExisting).expect(not(uploadsAreRight(state.seen)))

  // fraktor-added: the second negative control breaks the contract before the uploads and after a refusal.
  run mutantSnapshotEarlyTest = begin(Set(), true)
    .then(answer(Probe, false)).then(mutantSnapshotEarly).expect(not(snapshotIsLast(state.seen)))
    .then(begin(Set(First), true)).then(answer(Probe, false)).then(answer(Head(First), false))
    .then(answer(Head(Second), false)).then(answer(Put(Second), true)).expect(invariant)
    .then(mutantSnapshotEarly).expect(not(snapshotIsLast(state.seen)))

  // fraktor-added: the third negative control breaks the contract.
  run mutantAcceptRefusalTest = begin(BLOBS, true)
    .then(answer(Probe, false)).then(answer(Head(First), false)).then(answer(Head(Second), false))
    .then(answer(Head(Snapshot), false)).then(answer(Put(Snapshot), true)).expect(invariant)
    .then(mutantAcceptRefusal).expect(not(outcomeIsRight(state.seen)))
}
