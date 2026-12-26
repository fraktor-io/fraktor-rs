// spec-kind: interface
// Pekko v2.0.0: Mailbox.systemEnqueue hands a system message for a closed
// mailbox to the dead letter mailbox (Mailbox.scala:500-505), which sends
// DeadLetter(msg, receiver, receiver) to deadLetters (Mailboxes.scala:61-63).
// DeadLetterActorRef answers a Watch with DeathWatchNotification(watchee,
// false, false) to the watcher (ActorRef.scala:711, 717-722), ignores an
// Unwatch silently (EmptyLocalActorRef.specialHandle, ActorRef.scala:667),
// publishes a DeadLetterSuppression such as Terminate as
// SuppressedDeadLetter(msg, receiver, deadLetters) (ActorRef.scala:688-696),
// and publishes a non-suppressed system message such as Resume or Recreate
// as a plain DeadLetter(msg, receiver, receiver) (ActorRef.scala:711,
// SystemMessage.scala). Children.stop sends Terminate to the child's ref
// even after the child has closed (Children.scala:132-145,
// Dispatch.scala:168-169).
// One parent and one child. The parent stops the child, then sends closed-
// mailbox system messages (Watch, Unwatch, Terminate, Resume, Recreate);
// each action is observed once the system is idle.
module closed_mailbox_routing {
  type Mode = Normal | DropClosedSend | DropResentStop
  type Who = Child | DeadLetters
  type ClosedLetterKind = SentTerminate | SentResume | SentRecreate
  type Letter = { kind: str, suppressed: bool, sender: Who, recipient: Who }
  type Observation = { notices: List[bool], letters: List[Letter], stopped: bool }
  type State = {
    mode: Mode,
    watching: bool,
    watches: int,
    unwatches: int,
    sentLetters: List[ClosedLetterKind],
    observed: Observation,
  }
  var s: State

  action initWith(mode: Mode): bool = s' = {
    mode: mode, watching: false, watches: 0, unwatches: 0,
    sentLetters: List(),
    observed: { notices: List(), letters: List(), stopped: false },
  }

  action init = initWith(Normal)
  action initDropClosedSend = initWith(DropClosedSend)
  action initDropResentStop = initWith(DropResentStop)

  action stopChild = all {
    not(s.observed.stopped),
    s' = { ...s, observed: { ...s.observed, stopped: true } },
  }

  pure def watch(st: State): State = {
    val sent = { ...st, watches: st.watches + 1 }
    if (st.mode == DropClosedSend) { ...sent, watching: true }
    else { ...sent, observed: { ...st.observed, notices: st.observed.notices.append(false) } }
  }

  action watchClosed = all {
    s.observed.stopped, not(s.watching),
    s' = watch(s),
  }

  action unwatchClosed = all {
    s.observed.stopped,
    s' = { ...s, unwatches: s.unwatches + 1 },
  }

  pure val suppressedTerminate: Letter =
    { kind: "Terminate()", suppressed: true, sender: Child, recipient: DeadLetters }

  pure val plainResume: Letter =
    { kind: "Resume", suppressed: false, sender: Child, recipient: Child }

  pure val plainRecreate: Letter =
    { kind: "Recreate", suppressed: false, sender: Child, recipient: Child }

  pure def expectedLetter(kind: ClosedLetterKind): Letter = match kind {
    | SentTerminate => suppressedTerminate
    | SentResume => plainResume
    | SentRecreate => plainRecreate
  }

  pure def resendStop(st: State): State = {
    val sent = { ...st, sentLetters: st.sentLetters.append(SentTerminate) }
    if (st.mode == DropResentStop) sent
    else { ...sent, observed: { ...st.observed, letters: st.observed.letters.append(suppressedTerminate) } }
  }

  action stopClosed = all {
    s.observed.stopped,
    s' = resendStop(s),
  }

  action resumeClosed = all {
    s.observed.stopped,
    s' = {
      ...s,
      sentLetters: s.sentLetters.append(SentResume),
      observed: { ...s.observed, letters: s.observed.letters.append(plainResume) },
    },
  }

  action recreateClosed = all {
    s.observed.stopped,
    s' = {
      ...s,
      sentLetters: s.sentLetters.append(SentRecreate),
      observed: { ...s.observed, letters: s.observed.letters.append(plainRecreate) },
    },
  }

  action step = any {
    stopChild, watchClosed, unwatchClosed, stopClosed, resumeClosed, recreateClosed,
  }

  pure def each(items: List[a], value: a, times: int): bool =
    items.length() == times and items.indices().forall(i => items[i] == value)

  val closedWatchAnswered = not(s.watching) and each(s.observed.notices, false, s.watches)
  val lettersMatchSent =
    s.observed.letters.length() == s.sentLetters.length()
      and s.sentLetters.indices().forall(i => s.observed.letters[i] == expectedLetter(s.sentLetters[i]))
  val invariant = closedWatchAnswered and lettersMatchSent

  val stopTaken = s.observed.stopped
  val watchTaken = s.watches > 0
  val unwatchTaken = s.unwatches > 0
  val resentStopTaken = s.sentLetters.indices().exists(i => s.sentLetters[i] == SentTerminate)
  val plainResumeTaken = s.sentLetters.indices().exists(i => s.sentLetters[i] == SentResume)
  val plainRecreateTaken = s.sentLetters.indices().exists(i => s.sentLetters[i] == SentRecreate)

  // Negative-control broken transitions (never wired into `step`).
  action watchClosedBugDrop = all {
    s.observed.stopped, not(s.watching),
    s' = { ...s, watches: s.watches + 1 },
  }

  action watchClosedBugDeadLetter = all {
    s.observed.stopped, not(s.watching),
    s' = {
      ...s,
      watches: s.watches + 1,
      observed: {
        ...s.observed,
        letters: s.observed.letters.append(
          { kind: "Watch", suppressed: false, sender: Child, recipient: Child }
        ),
      },
    },
  }

  action resumeClosedBugDrop = all {
    s.observed.stopped,
    s' = { ...s, sentLetters: s.sentLetters.append(SentResume) },
  }

  action resumeClosedBugSuppressed = all {
    s.observed.stopped,
    s' = {
      ...s,
      sentLetters: s.sentLetters.append(SentResume),
      observed: {
        ...s.observed,
        letters: s.observed.letters.append(
          { kind: "Resume", suppressed: true, sender: Child, recipient: DeadLetters }
        ),
      },
    },
  }

  action recreateClosedBugDrop = all {
    s.observed.stopped,
    s' = { ...s, sentLetters: s.sentLetters.append(SentRecreate) },
  }

  action recreateClosedBugWrongRecipient = all {
    s.observed.stopped,
    s' = {
      ...s,
      sentLetters: s.sentLetters.append(SentRecreate),
      observed: {
        ...s.observed,
        letters: s.observed.letters.append(
          { kind: "Recreate", suppressed: false, sender: Child, recipient: DeadLetters }
        ),
      },
    },
  }

  action unwatchClosedBugDeadLetter = all {
    s.observed.stopped,
    s' = {
      ...s,
      unwatches: s.unwatches + 1,
      observed: {
        ...s.observed,
        letters: s.observed.letters.append(
          { kind: "Unwatch", suppressed: false, sender: Child, recipient: Child }
        ),
      },
    },
  }

  action unwatchClosedBugNotice = all {
    s.observed.stopped,
    s' = {
      ...s,
      unwatches: s.unwatches + 1,
      observed: { ...s.observed, notices: s.observed.notices.append(false) },
    },
  }

  action stopClosedBugPlainDeadLetter = all {
    s.observed.stopped,
    s' = {
      ...s,
      sentLetters: s.sentLetters.append(SentTerminate),
      observed: {
        ...s.observed,
        letters: s.observed.letters.append(
          { kind: "Terminate()", suppressed: false, sender: Child, recipient: Child }
        ),
      },
    },
  }

  run closedChildTest =
    init.then(stopChild).then(watchClosed).then(stopClosed).then(stopClosed)
      .expect(invariant and s.observed.notices == List(false) and s.observed.letters.length() == 2)

  run closedNonSuppressedAndUnwatchTest =
    init.then(stopChild).then(resumeClosed).then(unwatchClosed).then(recreateClosed).then(stopClosed)
      .expect(
        invariant
          and s.observed.notices == List()
          and s.observed.letters == List(plainResume, plainRecreate, suppressedTerminate)
          and s.unwatches == 1
      )

  run droppedClosedWatchTest =
    initDropClosedSend.then(stopChild).then(watchClosed)
      .expect(not(closedWatchAnswered) and not(invariant) and s.observed.notices == List())

  run droppedResentStopTest =
    initDropResentStop.then(stopChild).then(stopClosed)
      .expect(not(lettersMatchSent) and not(invariant) and s.observed.letters == List())

  run watchClosedDropBreaksInvariantTest =
    init.then(stopChild).then(watchClosedBugDrop)
      .expect(not(closedWatchAnswered) and not(invariant) and s.observed.notices == List())

  run watchClosedDeadLetterBreaksInvariantTest =
    init.then(stopChild).then(watchClosedBugDeadLetter)
      .expect(not(closedWatchAnswered) and not(lettersMatchSent) and not(invariant))

  run resumeClosedDropBreaksInvariantTest =
    init.then(stopChild).then(resumeClosedBugDrop)
      .expect(not(lettersMatchSent) and not(invariant))

  run resumeClosedSuppressedBreaksInvariantTest =
    init.then(stopChild).then(resumeClosedBugSuppressed)
      .expect(not(lettersMatchSent) and not(invariant))

  run recreateClosedDropBreaksInvariantTest =
    init.then(stopChild).then(recreateClosedBugDrop)
      .expect(not(lettersMatchSent) and not(invariant))

  run recreateClosedWrongRecipientBreaksInvariantTest =
    init.then(stopChild).then(recreateClosedBugWrongRecipient)
      .expect(not(lettersMatchSent) and not(invariant))

  run unwatchClosedDeadLetterBreaksInvariantTest =
    init.then(stopChild).then(unwatchClosedBugDeadLetter)
      .expect(not(lettersMatchSent) and not(invariant))

  run unwatchClosedNoticeBreaksInvariantTest =
    init.then(stopChild).then(unwatchClosedBugNotice)
      .expect(not(closedWatchAnswered) and not(invariant))

  run stopClosedPlainDeadLetterBreaksInvariantTest =
    init.then(stopChild).then(stopClosedBugPlainDeadLetter)
      .expect(not(lettersMatchSent) and not(invariant))
}
