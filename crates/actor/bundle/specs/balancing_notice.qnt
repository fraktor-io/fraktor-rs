// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// Copyright (c) 2026 fraktor-rs contributors
//
// The notice that a watched actor has stopped, on the queue of a balancing
// team, and what the end of the system waits for (#70).
//
// Pekko v2.0.0, under actor/src/main/scala/org/apache/pekko/:
//   targetStops    : `watchedActorTerminated` tells itself the `Terminated` and
//                    records it (actor/dungeon/DeathWatch.scala:100-120). The tell
//                    goes through `BalancingDispatcher.dispatch` onto the shared
//                    queue (dispatch/BalancingDispatcher.scala:106-109).
//   watcherTakes   : `receivedTerminated` finds the record and calls `receive`
//                    (DeathWatch.scala:82-95)
//   otherTakes     : `receivedTerminated` of a member without a record drops the
//                    notice, so the watcher never sees it. As in Pekko.
//   watcherStashes, unstashes : `StashSupport.enqueueFirst` records the notice
//                    again (actor/Stash.scala:226-238)
//
// `counted` is fraktor's own. Its end waits until the notices it counts have
// been taken. Pekko waits for none.
//
// Rust-specific transitions:
//   (1) in flight : a notice on the queue when the system ends. It is counted
//       only where nobody but its watcher can take it.
//   (2) a drop that never runs : none.
//   (3) callback reentrancy : none. A step is a whole run.
//
// Broken modes (negative controls):
//   countsShared  : a notice on a shared queue is counted, so one that another
//                   member took holds the end back
//   countsUnstash : the same for a notice that `unstashAll` returns
//   neverCounts   : a notice on the watcher's own queue is not counted
module balancing_notice {
  pure val NUMBERS = 3

  type State = {
    mode: str,
    // Whether the watcher shares its queue with another member.
    shared: bool,
    queue: List[str], sent: int,
    watching: bool, stopped: bool,
    // The record of the watcher that lets it receive the notice.
    recorded: bool, counted: int,
    stashed: bool, received: int, dropped: int,
  }
  var s: State

  pure def start(mode: str, shared: bool): State = {
    mode: mode, shared: shared, queue: [], sent: 0, watching: false, stopped: false,
    recorded: false, counted: 0, stashed: false, received: 0, dropped: 0,
  }

  pure def isQueued(t: State): bool = t.queue.select(x => x == "notice").length() > 0
  // Records a notice that has just been put on the queue.
  pure def record(t: State, brokenMode: str): State = {
    val counts = if (t.shared) t.mode == brokenMode else t.mode != "neverCounts"
    { ...t, recorded: true, counted: if (counts) 1 else 0 }
  }
  // The watcher takes the whole queue. Its record and count go with the notice.
  pure def taken(t: State): State =
    if (isQueued(t)) { ...t, queue: [], recorded: false, counted: 0 } else { ...t, queue: [] }

  action init = {
    nondet shared = oneOf(Set(true, false))
    s' = start("none", shared)
  }
  action startIn(mode: str, shared: bool): bool = s' = start(mode, shared)

  action watches = all { not(s.watching), not(s.stopped), s' = { ...s, watching: true } }
  action sends = all { s.sent < NUMBERS, s' = { ...s, sent: s.sent + 1, queue: s.queue.append("number") } }
  action targetStops = all {
    not(s.stopped),
    s' = {
      val gone = { ...s, stopped: true, watching: false }
      if (s.watching) record({ ...gone, queue: s.queue.append("notice") }, "countsShared") else gone
    },
  }
  action watcherTakes = all {
    s.queue != [],
    s' = { ...taken(s), received: s.received + (if (isQueued(s)) 1 else 0) },
  }
  action watcherStashes = all { isQueued(s), s' = { ...taken(s), stashed: true } }
  action unstashes = all {
    s.stashed,
    s' = record({ ...s, stashed: false, queue: ["notice"].concat(s.queue) }, "countsUnstash"),
  }
  action otherTakes = all {
    s.shared, s.queue != [],
    s' = { ...s, queue: [], dropped: s.dropped + (if (isQueued(s)) 1 else 0) },
  }
  // Nothing is left to do.
  action rests = all { s.stopped, s.queue == [], not(s.stashed), s.sent == NUMBERS, s' = s }

  action step = any { watches, sends, targetStops, watcherTakes, watcherStashes, unstashes, otherTakes, rests }

  // --- what must hold ---
  // The end waits for exactly the notices that nobody but their watcher takes.
  val theEndWaitsForWhatComes = s.counted == (if (not(s.shared) and isQueued(s)) 1 else 0)
  // The notice is in one place at most, and only another member loses it.
  val oneNotice =
    s.received + s.dropped + (if (isQueued(s)) 1 else 0) + (if (s.stashed) 1 else 0) <= 1
  val ownQueueLosesNone = not(s.shared) implies s.dropped == 0
  val theWatcherKnowsItsNotice = isQueued(s) implies s.recorded
  val invariant = and { theEndWaitsForWhatComes, oneNotice, ownQueueLosesNone, theWatcherKnowsItsNotice }

  // --- the starts of the replay ---
  action startCountsShared = startIn("countsShared", true)
  action startCountsUnstash = startIn("countsUnstash", true)
  action startNeverCounts = startIn("neverCounts", false)

  // --- named runs ---
  run anotherMemberLosesTheNoticeTest =
    startIn("none", true).then(watches).then(sends).then(targetStops).then(otherTakes)
      .expect(s.dropped == 1 and s.received == 0 and s.recorded and s.counted == 0 and invariant)
  run theWatcherTakesItsNoticeFromTheTeamTest =
    startIn("none", true).then(watches).then(targetStops).then(watcherTakes)
      .expect(s.received == 1 and not(s.recorded) and invariant)
  run anotherMemberLosesAReturnedNoticeTest =
    startIn("none", true).then(watches).then(targetStops).then(watcherStashes).then(unstashes).then(otherTakes)
      .expect(s.dropped == 1 and s.counted == 0 and invariant)
  run theEndWaitsForItsOwnQueueTest =
    startIn("none", false).then(watches).then(targetStops).expect(s.counted == 1 and invariant)
      .then(watcherStashes).expect(s.counted == 0 and invariant)
      .then(unstashes).expect(s.counted == 1 and invariant)
      .then(watcherTakes).expect(s.received == 1 and s.counted == 0 and invariant)
  run countsSharedTest =
    startCountsShared.then(watches).then(targetStops).then(otherTakes)
      .expect(s.queue == [] and s.counted == 1 and not(theEndWaitsForWhatComes))
  run countsUnstashTest =
    startCountsUnstash.then(watches).then(targetStops).then(watcherStashes).then(unstashes).then(otherTakes)
      .expect(s.queue == [] and s.counted == 1 and not(theEndWaitsForWhatComes))
  run neverCountsTest =
    startNeverCounts.then(watches).then(targetStops).expect(isQueued(s) and not(theEndWaitsForWhatComes))
}
