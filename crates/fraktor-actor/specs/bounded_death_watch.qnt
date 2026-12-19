// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// One watcher, one watchee, and one ordinary mailbox slot. At push timeout
// zero, a full slot refuses Terminated (Pekko v2.0.0 dispatch/Mailbox.scala:581-595).
// The first value survives refusal, until receipt or Unwatch
// (actor/dungeon/DeathWatch.scala:68-120). Watch on the stopped reference
// replies with a new system notification (actor/ActorRef.scala:665-670).
// A CallingThread turn finishes before it delivers the queued notice
// (testkit/CallingThreadDispatcher.scala:258-315).
module bounded_death_watch {
  type Mailbox = Empty | Filler | Notice
  type Saved = Missing | FirstValue(str)
  type State = {
    input: str,
    watching: bool,
    stopped: bool,
    unwatched: bool,
    mailbox: Mailbox,
    saved: Saved,
    queuedNotices: int,
    refused: int,
    received: List[str],
  }

  var state: State

  pure def saveFirst(saved: Saved, requested: str): Saved =
    if (saved == Missing) FirstValue(requested) else saved

  pure def noticeMessages(saved: Saved): List[str] = match saved {
    | FirstValue(value) => [value]
    | Missing => []
  }

  pure def containsMessage(received: List[str], value: str): bool =
    received.select(message => message == value).length() > 0

  action init = state' = {
    input: "ready", watching: false, stopped: false, unwatched: false, mailbox: Empty,
    saved: Missing, queuedNotices: 0, refused: 0, received: [],
  }

  action watchOld = all {
    not(state.stopped),
    not(state.watching),
    state' = { ...state, input: "watch_old", watching: true },
  }

  action refuse = all {
    state.watching,
    state.mailbox == Empty,
    state' = {
      ...state, input: "refuse", watching: false, stopped: true,
      mailbox: Filler, saved: FirstValue("old"), refused: 1,
    },
  }

  action drainFiller = all {
    state.mailbox == Filler,
    state' = { ...state, input: "drain_filler", mailbox: Empty, received: ["filler"] },
  }

  def canRewatch: bool = state.stopped and state.mailbox == Empty and state.received == ["filler"]

  action unwatch = all {
    canRewatch,
    state.saved != Missing,
    state' = { ...state, input: "unwatch", saved: Missing, unwatched: true },
  }

  action queueNotice = all {
    canRewatch,
    state' = {
      ...state, input: "queue_notice", mailbox: Notice,
      saved: saveFirst(state.saved, "new"), queuedNotices: 1,
    },
  }

  action consumeNotice = all {
    state.mailbox == Notice,
    state' = {
      ...state, input: "consume_notice", mailbox: Empty, saved: Missing,
      queuedNotices: 0, received: state.received.concat(noticeMessages(state.saved)),
    },
  }

  action callingThread = all {
    canRewatch,
    state' = {
      ...state, input: "calling_thread", saved: Missing,
      received: state.received.append("direct").concat(noticeMessages(saveFirst(state.saved, "new"))),
    },
  }

  // A stopped watchee whose notice has been received stays as it is.
  action idle = all {
    state.stopped,
    state.mailbox == Empty,
    not(canRewatch),
    state' = { ...state, input: "idle" },
  }

  // Negative-control bug actions (#1897).
  action queueNoticeBugOverwritesOld = all {
    canRewatch,
    state' = {
      ...state, input: "queue_notice", mailbox: Notice,
      saved: FirstValue("new"), queuedNotices: 1,
    },
  }

  action unwatchBugKeepsOld = all {
    canRewatch,
    state.saved != Missing,
    state' = { ...state, input: "unwatch", unwatched: true },
  }

  action refuseBugUnreported = all {
    state.watching,
    state.mailbox == Empty,
    state' = {
      ...state, input: "refuse", watching: false, stopped: true,
      mailbox: Filler, saved: FirstValue("old"), refused: 0,
    },
  }

  action callingThreadBugNoticeBeforeDirect = all {
    canRewatch,
    state' = {
      ...state, input: "calling_thread", saved: Missing,
      received: state.received.concat(noticeMessages(saveFirst(state.saved, "new"))).append("direct"),
    },
  }

  action step = any { watchOld, refuse, drainFiller, unwatch, queueNotice, consumeNotice, callingThread, idle }

  val refusalRecorded = state.stopped implies state.refused == 1
  val retainsOldUnlessUnwatched = not(state.unwatched) implies all {
    state.mailbox == Notice implies state.saved == FirstValue("old"),
    not(containsMessage(state.received, "new")),
  }
  val unwatchClearsOld = state.unwatched implies all {
    state.saved != FirstValue("old"),
    not(containsMessage(state.received, "old")),
  }
  val callingThreadOrderAndValue = containsMessage(state.received, "direct") implies
    (if (state.unwatched) state.received == ["filler", "direct", "new"] else state.received == ["filler", "direct", "old"])

  val invariant = all {
    state.queuedNotices == (if (state.mailbox == Notice) 1 else 0),
    state.mailbox == Notice implies state.saved != Missing,
    refusalRecorded,
    retainsOldUnlessUnwatched,
    unwatchClearsOld,
    callingThreadOrderAndValue,
  }

  val sawRefusal = state.refused == 1
  val sawAdmission = state.mailbox == Notice
  val sawDelivery = containsMessage(state.received, "old") or containsMessage(state.received, "new")
  val sawCallingThread = containsMessage(state.received, "direct")

  run retainsOldValueTest = init.then(watchOld).then(refuse).then(drainFiller).then(queueNotice)
    .then(consumeNotice).expect(invariant and state.received == ["filler", "old"])

  run unwatchClearsOldValueTest = init.then(watchOld).then(refuse).then(drainFiller)
    .then(unwatch).then(queueNotice).then(consumeNotice)
    .expect(invariant and state.received == ["filler", "new"])

  run callingThreadDeliversTest = init.then(watchOld).then(refuse).then(drainFiller)
    .then(callingThread).expect(invariant and state.received == ["filler", "direct", "old"])

  run bugOverwriteOldValueTest = init.then(watchOld).then(refuse).then(drainFiller)
    .then(queueNoticeBugOverwritesOld).expect(not(retainsOldUnlessUnwatched) and not(invariant))

  run bugUnwatchKeepsOldTest = init.then(watchOld).then(refuse).then(drainFiller)
    .then(unwatchBugKeepsOld).expect(not(unwatchClearsOld) and not(invariant))

  run bugRefusalUnreportedTest = init.then(watchOld).then(refuseBugUnreported)
    .expect(not(refusalRecorded) and not(invariant))

  run bugNoticeBeforeDirectTest = init.then(watchOld).then(refuse).then(drainFiller)
    .then(callingThreadBugNoticeBeforeDirect).expect(not(callingThreadOrderAndValue) and not(invariant))
}
