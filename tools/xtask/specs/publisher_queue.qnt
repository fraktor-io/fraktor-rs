// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// #2510: workflow_run and schedule runs of PR Readiness share one concurrency group. A push run and a
// merge_group run keep a group of their own and can overlap the shared one.
// How GitHub queues runs is an assumption. Its documentation says that a group has one active and at
// most one waiting run, that a new run cancels and replaces the waiting one, and that the active run is
// not cancelled. It does not say that the waiting run starts when the active one ends: that is our
// reading of it. The order of runs is not assumed: the run of an older event can join after, and
// replace, the run of a newer one. The replay reads the group from the workflow file but cannot run
// GitHub's own scheduler.
// #2211: every run of CI Success shares its one group. It is the same queue without a push run and
// without a merge_group run, so the invariants cover it, and sharedRunsNeverRegress holds for it.
// newestEventIsReadFromStart is not asked of PR Readiness, which has push runs. The push run of the newest event
// can fail while a shared run that started before that event reads it, writes the result and so makes up for the
// failure: completed, pushed, read(1), failed(2), write(1), confirm(1), end(1). As long as a read is one moment,
// which this model assumes, no old status stays, because the shown result was read from the newest evidence.
// A real read can span the push event. If the push run then fails, an old status can stay until the next run that
// reads, at the latest the next five-minute scheduled run that GitHub starts. PR Readiness already behaved this way
// before #2211. It does not apply to CI Success, where newestEventIsReadFromStart holds. For every queue,
// newestEventStartsRun holds.
// Pekko counterpart: none. This models the CI of this repository only.
// `latest` is the evidence on GitHub and `shown` the published status. One version stands for the
// evidence of every head, because one sweep covers them all. A sweep reads, writes when the status
// differs, and reads again after each write. The limit of four writes per sweep is not modelled.
// A read is assumed to return the newest evidence. GitHub returning an older value is not modelled.
// A waiting run that someone cancels by hand is not modelled: nothing then reads the events that it stood for.
// Merge groups are only counted: the content of the status on their heads is not modelled.
// Without a fault, neverFalseGreen, neverCrowds, ownRunsStay, neverStarves and nextStarts hold by the
// construction of the model. The replay and check-workflows tie them to the workflow file.
// `settles` compares versions only, so a pending status for unreadable evidence counts as settled.
module publisher_queue {
  type Evidence = { version: int, green: bool }
  type Run = {
    live: bool, own: bool, sweeps: bool, skips: bool, born: Evidence,
    // The version of the evidence when the run started. A waiting run has not started: 0.
    start: int,
    read: bool, seen: Evidence, readable: bool,
    // `writes`: the status that it saw differs, so it writes. `unconfirmed`: it wrote and has not read since.
    writes: bool, unconfirmed: bool,
    // It read or wrote after the last failure, so its end makes up for that failure.
    mends: bool,
  }
  // The reviewed workflow has every flag false. Each control turns on one of them.
  type Faults = { runGroups: bool, sharesOwn: bool, cancelsActive: bool, skipsJobs: bool,
    readsPayload: bool, trustsUnreadable: bool, skipsConfirm: bool, stallsWaiting: bool }
  type World = {
    faults: Faults, latest: Evidence, shown: Evidence,
    active: Run, waiting: Run,
    // The run of an event that happened, which GitHub has not queued yet.
    late: Run,
    // Two push runs, which overlap each other and the shared group.
    pushes: int -> Run,
    // The workflow has a push trigger, and a push run has existed. CI Success has neither.
    pushable: bool, pushed: bool,
    // The merge_group runs in progress, and the merge group heads without a first status.
    groups: int, unserved: int,
    // The newest version that a sweep read, and the newest that was shown.
    readUpTo: int, newest: int,
    // The version of the newest event, and the newest start among the runs that read and among those that failed.
    announced: int, readFrom: int, failedFrom: int,
    // Whose write is shown: 0 is a run that ended, 1 the active run, 2 and 3 the push runs 1 and 2.
    writer: int,
    // The oldest event that no run has read (0 is none), and how many shared runs ended since.
    owed: int, passes: int,
    // A run ended without finishing its work, and no later run has made up for it.
    lost: bool,
    crowd: int, displaced: int, cutShort: int, falseGreen: bool,
  }
  type Event = Start | Completed({ green: bool, skipped: bool }) | Moved({ green: bool }) | Delayed({ green: bool }) | Joined
    | Pushed({ green: bool, id: int }) | GroupQueued | GroupServed
    | Read({ id: int, readable: bool }) | Wrote({ id: int }) | Confirmed({ id: int }) | Ended({ id: int }) | Failed({ id: int }) | Skipped

  var world: World
  var event: Event

  pure val nothing = { version: 0, green: false }
  pure val noRun = { live: false, own: false, sweeps: true, skips: false, born: nothing, start: 0, read: false, seen: nothing,
    readable: false, writes: false, unconfirmed: false, mends: false }
  pure val reviewed = { runGroups: false, sharesOwn: false, cancelsActive: false, skipsJobs: false,
    readsPayload: false, trustsUnreadable: false, skipsConfirm: false, stallsWaiting: false }
  pure val ids = Set(1, 2, 3)

  pure def initially(faults: Faults, pushable: bool): World = {
    faults: faults, pushable: pushable, latest: nothing, shown: nothing, active: noRun, waiting: noRun, late: noRun,
    pushes: Map(1 -> noRun, 2 -> noRun), pushed: false, groups: 0, unserved: 0, readUpTo: 0, newest: 0,
    announced: 0, readFrom: 0, failedFrom: 0, writer: 0,
    owed: 0, passes: 0, lost: false, crowd: 0, displaced: 0, cutShort: 0, falseGreen: false,
  }
  action initFor(faults: Faults, pushable: bool): bool = all { world' = initially(faults, pushable), event' = Start }
  action initWith(faults: Faults): bool = initFor(faults, true)
  action init = initWith(reviewed)
  action initCiSuccess = initFor(reviewed, false)
  action update(w: World, e: Event): bool = all { world' = w, event' = e }

  pure def runAt(w: World, id: int): Run = if (id == 1) w.active else w.pushes.get(id - 1)
  pure def withRun(w: World, id: int, r: Run): World =
    if (id == 1) w.with("active", r) else w.with("pushes", w.pushes.set(id - 1, r))

  // The evidence changes first. Its run then joins its group.
  pure def starts(w: World, r: Run): Run = r.with("start", w.latest.version)
  // With a group per run, the run starts beside the active one, in a free place of the two push runs.
  pure def beside(w: World, r: Run): World = {
    val after = w.with("crowd", w.crowd + 1)
    if (not(w.pushes.get(1).live)) after.with("pushes", w.pushes.set(1, starts(w, r)))
    else if (not(w.pushes.get(2).live)) after.with("pushes", w.pushes.set(2, starts(w, r)))
    else after
  }
  pure def join(w: World, r: Run): World =
    if (not(w.active.live)) w.with("active", starts(w, r))
    else if (w.faults.runGroups) beside(w, r)
    else if (w.faults.cancelsActive) w.with("active", starts(w, r)).with("cutShort", w.cutShort + 1)
    else w.with("waiting", r).with("displaced", if (w.waiting.live and w.waiting.own) w.displaced + 1 else w.displaced)

  pure def announce(w: World, green: bool): World = {
    val now = { version: w.latest.version + 1, green: green }
    w.with("latest", now).with("announced", now.version).with("owed", if (w.owed == 0) now.version else w.owed)
  }
  pure def runOf(w: World): Run = noRun.with("live", true).with("born", w.latest)
  pure def complete(w: World, green: bool, skipped: bool): World = {
    val after = announce(w, green)
    join(after, runOf(after).with("skips", skipped and w.faults.skipsJobs))
  }
  pure def delay(w: World, green: bool): World = {
    val after = announce(w, green)
    after.with("late", runOf(after))
  }
  pure def push(w: World, green: bool, id: int): World = {
    val after = announce(w, green)
    val r = runOf(after).with("own", true)
    if (w.faults.sharesOwn) join(after, r) else after.with("pushes", after.pushes.set(id, starts(after, r))).with("pushed", true)
  }
  // A merge_group run writes the first status of its head and reads no open pull request.
  pure def queueGroup(w: World): World = {
    val after = w.with("unserved", w.unserved + 1)
    if (w.faults.sharesOwn) join(after, noRun.with("live", true).with("own", true).with("sweeps", false))
    else after.with("groups", w.groups + 1)
  }

  pure def status(w: World, r: Run): Evidence =
    { version: r.seen.version, green: r.seen.green and (r.readable or w.faults.trustsUnreadable) }
  pure def covers(w: World, version: int): World = {
    val after = w.with("readUpTo", if (version > w.readUpTo) version else w.readUpTo)
    if (version >= w.owed) after.with("owed", 0).with("passes", 0) else after
  }
  pure def reads(w: World, id: int, readable: bool): World = {
    val r = runAt(w, id).with("read", true).with("readable", readable).with("mends", true)
      .with("seen", if (w.faults.readsPayload) runAt(w, id).born else w.latest)
    covers(withRun(w, id, r.with("writes", status(w, r) != w.shown)), r.seen.version)
      .with("readFrom", if (r.start > w.readFrom) r.start else w.readFrom)
  }
  // Unreadable evidence is published as pending, which is never green.
  pure def writes(w: World, id: int): World = {
    val r = runAt(w, id)
    val written = status(w, r)
    withRun(w, id, r.with("writes", false).with("unconfirmed", not(w.faults.skipsConfirm)).with("mends", true))
      .with("shown", written).with("writer", id)
      .with("newest", if (written.version > w.newest) written.version else w.newest)
      .with("falseGreen", w.falseGreen or (written.green and not(r.readable)))
  }
  // The second read does not move `readFrom`: only the first read of a run counts for the event it runs for.
  pure def confirms(w: World, id: int): World = {
    val r = runAt(w, id)
    val seen = if (w.faults.readsPayload) r.born else w.latest
    covers(withRun(w, id, r.with("unconfirmed", false).with("seen", seen).with("writes", seen != r.seen)), seen.version)
  }
  // A push run leaves its own group. The shared group starts the waiting run.
  pure def leaves(w: World, id: int): World = {
    val after = w.with("writer", if (w.writer == id) 0 else w.writer)
    if (id != 1) withRun(after, id, noRun)
    else if (w.faults.stallsWaiting or not(w.waiting.live)) after.with("active", noRun)
    else after.with("active", starts(w, w.waiting)).with("waiting", noRun)
  }
  pure def passed(w: World, id: int): World =
    if (id != 1 or w.owed == 0) w else w.with("passes", w.passes + 1)
  pure def ends(w: World, id: int): World =
    leaves(passed(w, id), id).with("lost", w.lost and not(runAt(w, id).mends))
  pure def fails(w: World, id: int): World = {
    val start = runAt(w, id).start
    val after = leaves(w, id).with("lost", true)
      .with("failedFrom", if (start > w.failedFrom) start else w.failedFrom)
    after.with("active", after.active.with("mends", false))
      .with("pushes", after.pushes.keys().mapBy(k => after.pushes.get(k).with("mends", false)))
  }

  action completed(green: bool, skipped: bool): bool =
    update(complete(world, green, skipped), Completed({ green: green, skipped: skipped }))
  action delayed(green: bool): bool = all {
    not(world.late.live), update(delay(world, green), Delayed({ green: green })),
  }
  action joined = all { world.late.live, update(join(world.with("late", noRun), world.late), Joined) }
  action pushed(green: bool, id: int): bool = all {
    world.pushable, not(world.pushes.get(id).live), update(push(world, green, id), Pushed({ green: green, id: id })),
  }
  action groupQueued = update(queueGroup(world), GroupQueued)
  action groupServed = all {
    world.groups > 0,
    update(world.with("groups", world.groups - 1).with("unserved", world.unserved - 1), GroupServed),
  }
  action read(id: int, readable: bool): bool = all {
    runAt(world, id).live, runAt(world, id).sweeps, not(runAt(world, id).skips), not(runAt(world, id).read),
    update(reads(world, id, readable), Read({ id: id, readable: readable })),
  }
  action write(id: int): bool = all {
    runAt(world, id).live, runAt(world, id).writes, update(writes(world, id), Wrote({ id: id })),
  }
  action confirm(id: int): bool = all {
    runAt(world, id).live, runAt(world, id).unconfirmed, update(confirms(world, id), Confirmed({ id: id })),
  }
  action end(id: int): bool = all {
    runAt(world, id).live, runAt(world, id).read, not(runAt(world, id).writes), not(runAt(world, id).unconfirmed),
    update(ends(world, id), Ended({ id: id })),
  }
  // Setup, the build, a read or a write fails, or the runner stops, and no later run is certain.
  // A sweep that ends as a success without the merge queue heads counts as failed too.
  action failed(id: int): bool = all {
    runAt(world, id).live, not(runAt(world, id).skips), update(fails(world, id), Failed({ id: id })),
  }
  // Only the controls have an active run that sweeps nothing.
  action skip = all {
    world.active.live, world.active.skips or not(world.active.sweeps),
    update(leaves(passed(world, 1), 1).with("unserved", if (world.active.sweeps) world.unserved else world.unserved - 1), Skipped),
  }
  action step = {
    nondet green = Bool.oneOf()
    nondet flag = Bool.oneOf()
    nondet slot = Set(1, 2).oneOf()
    nondet id = ids.oneOf()
    any {
      completed(green, flag), delayed(green), joined, pushed(green, slot), groupQueued, groupServed,
      read(id, flag), write(id), confirm(id), end(id), failed(id), skip,
    }
  }

  pure def unread(r: Run): bool = r.live and not(r.read)
  pure def unfinished(r: Run): bool = r.live and (not(r.read) or r.writes or r.unconfirmed)
  val quiet = not(world.active.live) and not(world.waiting.live) and not(world.late.live)
    and world.pushes.keys().forall(k => not(world.pushes.get(k).live)) and world.groups == 0

  // Replaced runs are never the last: some sweep reads the newest event, unless the last run fails.
  val lastEventIsRead = (quiet and not(world.lost)) implies world.readUpTo == world.latest.version
  // The same from the start of the run, because a real read takes time: the evidence of an event is sure to be
  // seen only by a run that started after it. Such a run starts for the newest event, and it reads or fails.
  val newestEventStartsRun = quiet implies (world.readFrom >= world.announced or world.failedFrom >= world.announced)
  // Without a push trigger no push run exists, so the next invariant always applies to CI Success.
  val pushRunNeedsTrigger = world.pushed implies world.pushable
  // Without a push run, a run that makes up for a failure started after the newest event too.
  val newestEventIsReadFromStart = (quiet and not(world.lost) and not(world.pushed)) implies world.readFrom >= world.announced
  // Once no run is left, the status comes from the newest evidence, unless the last run failed.
  val settles = (quiet and not(world.lost)) implies world.shown.version == world.latest.version
  // A run that read earlier can write over a newer status, because a push run overlaps the shared group.
  // Such a status stays only while its writer has still to read again.
  val oldReadIsCorrected =
    world.shown.version < world.newest implies (world.lost or (world.writer != 0 and unfinished(runAt(world, world.writer))))
  // Without a push run no two sweeps overlap, so no status goes back to older evidence, not even for a while.
  val sharedRunsNeverRegress = world.pushed or world.shown.version == world.newest
  val neverFalseGreen = not(world.falseGreen)
  // Shared runs do not pile up: one active run and at most one waiting run.
  val neverCrowds = world.crowd == 0
  // No push or merge_group run is replaced, and each merge group head gets the status of its own run.
  val ownRunsStay = world.displaced == 0 and world.unserved == world.groups
  // A run that has started is never cancelled, so steady events cannot starve the status.
  val neverStarves = world.cutShort == 0
  // A waiting run always stands behind an active one, so it starts when that one ends.
  val nextStarts = world.waiting.live implies world.active.live
  // However often events replace the waiting run, at most one shared run ends before a run reads an
  // event. That one had already read when the event happened.
  val boundedWait = world.passes <= 1
  val safe = lastEventIsRead and newestEventStartsRun and pushRunNeedsTrigger
    and newestEventIsReadFromStart and settles and oldReadIsCorrected and sharedRunsNeverRegress and neverFalseGreen
    and neverCrowds and ownRunsStay and neverStarves and nextStarts and boundedWait

  // The stronger property that every step preserves.
  pure def sane(w: World, r: Run): bool = all {
    not(r.skips), r.sweeps, r.seen.version <= w.latest.version, r.born.version <= w.latest.version, r.start <= w.latest.version,
    r.read implies r.start <= w.readFrom,
    (r.writes or r.unconfirmed) implies r.read, not(r.writes and r.unconfirmed),
    r.live or r == noRun,
    // A run that has read and has nothing to do was up to date when it last read.
    r.read implies r.seen.version <= w.readUpTo,
    r.seen.version == w.latest.version implies (not(r.read) or r.seen == w.latest),
  }
  // A run that waits has done nothing yet.
  pure def fresh(r: Run): bool = r == noRun.with("live", r.live).with("born", r.born)
  // Some run will still read, or will write what it read, or the shown status is the newest.
  pure def onItsWay(w: World): bool = or {
    w.shown.version == w.latest.version, w.waiting.live, w.late.live,
    ids.exists(id => {
      val r = runAt(w, id)
      r.live and (not(r.read) or r.writes or (r.unconfirmed and w.writer == id))
    }),
  }
  pure def willBeRead(w: World): bool = or {
    w.readUpTo == w.latest.version, w.waiting.live, w.late.live, ids.exists(id => unread(runAt(w, id))),
  }
  pure def corrects(w: World): bool =
    w.shown.version >= w.newest or (w.writer != 0 and unfinished(runAt(w, w.writer)))
  pure def hasWitness(w: World): bool = all {
    w.faults == reviewed, w.pushes.keys() == Set(1, 2),
    w.waiting.live implies w.active.live,
    ids.forall(id => sane(w, runAt(w, id))), sane(w, w.waiting), sane(w, w.late), fresh(w.waiting), fresh(w.late),
    not(w.active.own), ids.forall(id => runAt(w, id).mends implies runAt(w, id).read),
    w.shown.version <= w.newest, w.newest <= w.latest.version, w.readUpTo <= w.latest.version,
    w.newest <= w.readUpTo,
    w.pushed implies w.pushable,
    w.pushed or all {
      not(w.pushes.get(1).live), not(w.pushes.get(2).live), w.shown.version == w.newest,
      w.active.read implies w.newest <= w.active.seen.version,
    },
    w.announced <= w.latest.version, w.readFrom <= w.latest.version, w.failedFrom <= w.latest.version,
    // The run of the newest event is still to start, or started and is still to read, or has read or failed.
    or {
      w.readFrom >= w.announced, w.failedFrom >= w.announced, w.waiting.live, w.late.live,
      ids.exists(id => unread(runAt(w, id)) and runAt(w, id).start >= w.announced),
    },
    w.pushed or w.waiting.live or w.late.live
      or (if (w.active.live) w.active.start >= w.announced else (w.lost or w.readFrom >= w.announced)),
    0 <= w.writer, w.writer <= 3,
    w.writer != 0 implies {
      val r = runAt(w, w.writer)
      r.live and r.read and (not(r.writes) implies w.shown.version == r.seen.version)
    },
    w.lost or (onItsWay(w) and willBeRead(w) and corrects(w)),
    // What a run that makes up for a failure leaves behind when it ends.
    ids.forall(id => {
      val r = runAt(w, id)
      (r.live and r.mends) implies all {
        onItsWay(w), willBeRead(w) or r.writes or r.unconfirmed, corrects(w) or r.writes,
      }
    }),
    0 <= w.owed, w.owed <= w.latest.version, w.passes.in(Set(0, 1)), w.owed == 0 implies w.passes == 0,
    (w.active.live and w.active.read) implies w.passes == 0,
    w.groups >= 0, w.unserved == w.groups, w.crowd == 0, w.displaced == 0, w.cutShort == 0, not(w.falseGreen),
  }
  val witness = hasWitness(world)

  // Evidence can change without a run of its own, such as a review thread resolved on GitHub. Only the
  // walks take this action: with no later run nothing reads it, so `settles` cannot hold.
  action evidenceMoves(green: bool): bool =
    update(world.with("latest", { version: world.latest.version + 1, green: green }), Moved({ green: green }))
  action sweep(id: int): bool = read(id, true).then(write(id)).then(confirm(id)).then(end(id))

  // The replayed walk: a burst while one run is active; a push run that read earlier writes last and
  // corrects itself; a merge group between them; unreadable evidence; a failed run and the run that
  // catches up; and the run of an older event that joins late and replaces the run of a newer one.
  run coalescedBurstTest = init
    .then(completed(false, false)).then(read(1, true))
    .then(completed(true, false)).then(completed(false, false)).then(completed(true, true))
    .then(write(1)).then(confirm(1)).then(write(1)).then(confirm(1)).then(end(1))
    .expect(safe and world.shown == { version: 4, green: true } and unread(world.active) and not(world.waiting.live))
    .then(completed(false, false)).then(read(1, true)).then(write(1)).then(pushed(true, 1)).then(read(2, true))
    .then(groupQueued).then(completed(false, false)).then(confirm(1)).then(write(1))
    .expect(safe and world.shown == { version: 7, green: false })
    .then(write(2)).expect(safe and world.shown == { version: 6, green: true } and world.newest == 7)
    .then(groupServed).then(confirm(2)).then(write(2)).then(confirm(2)).then(end(2)).then(confirm(1)).then(end(1))
    .expect(safe and world.shown == { version: 7, green: false })
    .then(read(1, true)).then(end(1)).expect(quiet and safe)
    .then(completed(true, false)).then(read(1, false)).then(write(1)).then(confirm(1)).then(end(1))
    .expect(world.shown == { version: 8, green: false })
    .then(completed(true, false)).then(failed(1)).expect(quiet and world.lost and world.shown.version == 8)
    .then(completed(true, false)).then(sweep(1)).expect(quiet and safe and world.shown == { version: 10, green: true })
    .then(completed(false, false)).then(read(1, true)).then(delayed(false)).then(completed(true, false)).then(joined)
    .expect(world.waiting.born.version == 12 and world.latest.version == 13)
    .then(write(1)).then(confirm(1)).then(write(1)).then(confirm(1)).then(end(1)).then(read(1, true)).then(end(1))
    .expect(quiet and safe and world.shown == { version: 13, green: true })

  // The replayed walk of CI Success, which has no push run and no merge_group run: a burst while one run
  // is active, evidence that moves before the waiting run reads, then unreadable evidence, a failed run
  // and the run that catches up. Last, the run of an older event joins late and replaces that of a newer one.
  run ciSuccessBurstTest = initCiSuccess
    .then(completed(false, false)).then(read(1, true))
    .then(completed(true, false)).then(completed(false, false)).then(completed(true, true))
    .then(write(1)).expect(safe and world.shown == { version: 1, green: false })
    .then(confirm(1)).then(write(1)).then(confirm(1)).then(end(1))
    .expect(safe and world.shown == { version: 4, green: true } and unread(world.active) and not(world.waiting.live))
    .then(evidenceMoves(false)).then(sweep(1)).expect(quiet and world.shown == { version: 5, green: false })
    .then(completed(true, false)).then(sweep(1)).expect(quiet and safe and world.shown == { version: 6, green: true })
    .then(completed(true, false)).then(read(1, false)).then(write(1)).then(confirm(1)).then(end(1))
    .expect(world.shown == { version: 7, green: false })
    .then(completed(true, false)).then(failed(1)).expect(quiet and world.lost and world.shown.version == 7)
    .then(completed(true, false)).then(sweep(1)).expect(quiet and safe and world.shown == { version: 9, green: true })
    .then(completed(false, false)).then(read(1, true)).then(delayed(false)).then(completed(true, false)).then(joined)
    .expect(world.waiting.born.version == 11 and world.latest.version == 12)
    .then(write(1)).then(confirm(1)).then(write(1)).then(confirm(1)).then(end(1)).then(read(1, true)).then(end(1))
    .expect(quiet and safe and not(world.pushed) and world.shown == { version: 12, green: true })

  // The walk of the head comment: PR Readiness does not promise newestEventIsReadFromStart. The status is still the newest.
  run olderRunMakesUpForPushRunTest = init
    .then(completed(true, false)).then(pushed(false, 1)).then(read(1, true)).then(failed(2))
    .then(write(1)).then(confirm(1)).then(end(1))
    .expect(quiet and safe and lastEventIsRead and newestEventStartsRun)
    .expect(world.shown == world.latest and world.shown == { version: 2, green: false })
    .expect(not(world.lost) and world.readFrom < world.announced)
  run ciSuccessHasNoPushRunTest = initCiSuccess.then(pushed(true, 1)).fail()

  // One control per fault, each naming the property it breaks.
  run runGroupsCrowdTest = initWith(reviewed.with("runGroups", true))
    .then(completed(true, false)).then(completed(true, false)).then(completed(true, false))
    .expect(not(neverCrowds) and world.crowd == 2)
  // Runs with a group of their own overlap: the older read is written last. The second read corrects it.
  run runGroupsRegressTest = initFor(reviewed.with("runGroups", true), false)
    .then(completed(true, false)).then(read(1, true)).then(completed(false, false)).then(sweep(2))
    .expect(world.shown == { version: 2, green: false })
    .then(write(1)).expect(not(sharedRunsNeverRegress) and not(neverCrowds) and world.shown == { version: 1, green: true })
    .then(confirm(1)).then(write(1)).then(confirm(1)).then(end(1))
    .expect(quiet and settles and world.shown == { version: 2, green: false })
  run sharedPushIsReplacedTest = initWith(reviewed.with("sharesOwn", true))
    .then(completed(true, false)).then(pushed(false, 1)).then(completed(true, false))
    .expect(not(ownRunsStay) and world.displaced == 1)
  // A merge_group run in the shared group replaces a sweep and reads no open pull request.
  run sharedGroupReplacesSweepTest = initWith(reviewed.with("sharesOwn", true))
    .then(completed(true, false)).then(read(1, true)).then(write(1)).then(confirm(1))
    .then(completed(false, false)).then(groupQueued).then(end(1)).then(skip)
    .expect(quiet and not(world.lost) and not(lastEventIsRead) and not(settles) and world.shown.green)
  run sharedGroupIsReplacedTest = initWith(reviewed.with("sharesOwn", true))
    .then(completed(true, false)).then(groupQueued).then(completed(true, false)).then(sweep(1)).then(read(1, true)).then(end(1))
    .expect(quiet and not(ownRunsStay) and world.unserved == 1)
  run cancelledActiveStarvesTest = initWith(reviewed.with("cancelsActive", true))
    .then(completed(true, false)).then(read(1, true)).then(completed(true, false)).then(read(1, true))
    .then(completed(true, false)).expect(not(neverStarves) and world.shown.version == 0)
  run skippedRunDisplacesTest = initWith(reviewed.with("skipsJobs", true))
    .then(completed(true, false)).then(read(1, true)).then(write(1)).then(confirm(1)).then(completed(false, false))
    .then(completed(false, true)).then(end(1)).then(skip)
    .expect(quiet and not(world.lost) and not(lastEventIsRead) and not(settles) and world.shown.green)
  // The active run happens to read the newest event, but it started before that event, and the run that
  // starts after it reads nothing.
  run skippedRunStartsLastTest = initWith(reviewed.with("skipsJobs", true))
    .then(completed(true, false)).then(completed(false, true)).then(sweep(1)).then(skip)
    .expect(quiet and lastEventIsRead and settles and not(newestEventStartsRun) and not(newestEventIsReadFromStart))
  // Only newestEventStartsRun fails: the run of the newest event reads nothing, and an earlier failure excuses the other.
  run skippedRunAfterFailureTest = initFor(reviewed.with("skipsJobs", true), false)
    .then(completed(true, false)).then(completed(false, true)).then(failed(1)).then(skip)
    .expect(quiet and world.lost and not(newestEventStartsRun) and newestEventIsReadFromStart)
  // Only newestEventIsReadFromStart fails: runs overlap, the run of the newest event fails, and an older one makes up for it.
  run olderRunMakesUpTest = initFor(reviewed.with("runGroups", true), false)
    .then(completed(true, false)).then(completed(false, false)).then(read(1, true)).then(failed(2))
    .then(write(1)).then(confirm(1)).then(end(1))
    .expect(quiet and not(world.lost) and newestEventStartsRun and not(newestEventIsReadFromStart))
  // Skipping runs that keep replacing the waiting one hold back the status for ever.
  run skippedRunsHoldBackTest = initWith(reviewed.with("skipsJobs", true))
    .then(completed(false, false)).then(read(1, true)).then(write(1)).then(confirm(1)).then(completed(true, false))
    .then(completed(true, true)).then(end(1)).expect(boundedWait)
    .then(completed(true, true)).then(skip).expect(not(boundedWait) and world.owed == 2)
  // The assumption that GitHub starts the waiting run is needed.
  run stalledWaitingRunTest = initWith(reviewed.with("stallsWaiting", true))
    .then(completed(true, false)).then(read(1, true)).then(write(1)).then(confirm(1)).then(completed(false, false)).then(end(1))
    .expect(not(nextStarts) and world.shown.green and not(world.latest.green))
  // Without the second read, a push run that read earlier leaves an old green status.
  run unconfirmedWriteStaysTest = initWith(reviewed.with("skipsConfirm", true))
    .then(pushed(true, 1)).then(read(2, true)).then(completed(false, false)).then(read(1, true)).then(write(1)).then(end(1))
    .then(write(2)).then(end(2))
    .expect(quiet and not(world.lost) and not(settles) and not(oldReadIsCorrected) and world.shown.green)
  run payloadIsStaleTest = initWith(reviewed.with("readsPayload", true))
    .then(completed(true, false)).then(evidenceMoves(false)).then(sweep(1))
    .expect(quiet and not(settles) and world.shown.green)
  // The payload of an older event that joins late turns a newer failure green again.
  run payloadRegressesTest = initWith(reviewed.with("readsPayload", true))
    .then(delayed(true)).then(completed(false, false)).then(sweep(1)).expect(sharedRunsNeverRegress)
    .then(joined).then(read(1, true)).then(write(1))
    .expect(not(sharedRunsNeverRegress) and world.shown.green and not(world.latest.green))
  run unreadableTurnsGreenTest = initWith(reviewed.with("trustsUnreadable", true))
    .then(completed(true, false)).then(read(1, false)).then(write(1)).expect(not(neverFalseGreen))
}

// Checking one step from every state that has the witness proves it for runs of any length.
module publisher_queue_induction {
  import publisher_queue as queue

  action init = any {
    queue::init,
    {
      nondet latest = Int.oneOf()
      nondet latestGreen = Bool.oneOf()
      nondet shown = Int.oneOf()
      nondet shownGreen = Bool.oneOf()
      nondet activeLive = Bool.oneOf()
      nondet activeBorn = Int.oneOf()
      nondet activeBornGreen = Bool.oneOf()
      nondet activeRead = Bool.oneOf()
      nondet activeSeen = Int.oneOf()
      nondet activeSeenGreen = Bool.oneOf()
      nondet activeReadable = Bool.oneOf()
      nondet activeWrites = Bool.oneOf()
      nondet activeUnconfirmed = Bool.oneOf()
      nondet activeMends = Bool.oneOf()
      nondet firstLive = Bool.oneOf()
      nondet firstOwn = Bool.oneOf()
      nondet firstBorn = Int.oneOf()
      nondet firstBornGreen = Bool.oneOf()
      nondet firstRead = Bool.oneOf()
      nondet firstSeen = Int.oneOf()
      nondet firstSeenGreen = Bool.oneOf()
      nondet firstReadable = Bool.oneOf()
      nondet firstWrites = Bool.oneOf()
      nondet firstUnconfirmed = Bool.oneOf()
      nondet firstMends = Bool.oneOf()
      nondet secondLive = Bool.oneOf()
      nondet secondOwn = Bool.oneOf()
      nondet secondBorn = Int.oneOf()
      nondet secondBornGreen = Bool.oneOf()
      nondet secondRead = Bool.oneOf()
      nondet secondSeen = Int.oneOf()
      nondet secondSeenGreen = Bool.oneOf()
      nondet secondReadable = Bool.oneOf()
      nondet secondWrites = Bool.oneOf()
      nondet secondUnconfirmed = Bool.oneOf()
      nondet secondMends = Bool.oneOf()
      nondet waitingLive = Bool.oneOf()
      nondet waitingBorn = Int.oneOf()
      nondet waitingBornGreen = Bool.oneOf()
      nondet lateLive = Bool.oneOf()
      nondet lateBorn = Int.oneOf()
      nondet lateBornGreen = Bool.oneOf()
      nondet groups = Int.oneOf()
      nondet activeStart = Int.oneOf()
      nondet firstStart = Int.oneOf()
      nondet secondStart = Int.oneOf()
      nondet announced = Int.oneOf()
      nondet readFrom = Int.oneOf()
      nondet failedFrom = Int.oneOf()
      nondet readUpTo = Int.oneOf()
      nondet newest = Int.oneOf()
      nondet writer = Int.oneOf()
      nondet owed = Int.oneOf()
      nondet passes = Int.oneOf()
      nondet lost = Bool.oneOf()
      nondet pushed = Bool.oneOf()
      nondet pushable = Bool.oneOf()
      val candidate = queue::initially(queue::reviewed, pushable)
        .with("latest", { version: latest, green: latestGreen }).with("shown", { version: shown, green: shownGreen })
        .with("active", { live: activeLive, own: false, sweeps: true, skips: false,
          born: { version: activeBorn, green: activeBornGreen }, start: activeStart, read: activeRead, seen: { version: activeSeen, green: activeSeenGreen },
          readable: activeReadable, writes: activeWrites, unconfirmed: activeUnconfirmed, mends: activeMends })
        .with("pushes", Map(1 -> { live: firstLive, own: firstOwn, sweeps: true, skips: false,
          born: { version: firstBorn, green: firstBornGreen }, start: firstStart, read: firstRead, seen: { version: firstSeen, green: firstSeenGreen },
          readable: firstReadable, writes: firstWrites, unconfirmed: firstUnconfirmed, mends: firstMends },
          2 -> { live: secondLive, own: secondOwn, sweeps: true, skips: false,
          born: { version: secondBorn, green: secondBornGreen }, start: secondStart, read: secondRead, seen: { version: secondSeen, green: secondSeenGreen },
          readable: secondReadable, writes: secondWrites, unconfirmed: secondUnconfirmed, mends: secondMends }))
        .with("waiting", queue::noRun.with("live", waitingLive).with("born", { version: waitingBorn, green: waitingBornGreen }))
        .with("late", queue::noRun.with("live", lateLive).with("born", { version: lateBorn, green: lateBornGreen }))
        .with("groups", groups).with("unserved", groups).with("readUpTo", readUpTo).with("newest", newest)
        .with("writer", writer).with("owed", owed).with("passes", passes).with("lost", lost).with("pushed", pushed)
        .with("announced", announced).with("readFrom", readFrom).with("failedFrom", failedFrom)
      all { queue::hasWitness(candidate), queue::update(candidate, queue::Start) }
    },
  }
  action step = queue::step
  val alwaysSafe = queue::witness and queue::safe
}
