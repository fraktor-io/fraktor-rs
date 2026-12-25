// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface

// #714: the value a failure raised, as the deciders and the restart hooks
// see it. Pekko v2.0.0 hands the same Throwable along the whole path:
// - handleInvokeFailure sends Failed(self, t, uid) to the parent
//   (dungeon/FaultHandling.scala:215-233).
// - The parent's strategy calls decider.applyOrElse(cause, ...) with that
//   value (actor/FaultHandling.scala:365-389). Escalate rethrows f.cause, so
//   the grandparent's decider sees the same value; a decider that throws
//   escalates its own value instead (dungeon/FaultHandling.scala:305-316).
// - Restart sends Recreate(cause). faultRecreate runs
//   preRestart(cause, message) on the old instance, finishRecreate runs
//   postRestart(cause) on the new one and restarts each surviving child
//   with the same cause (dungeon/FaultHandling.scala:91-118, :278-302).
// - A failure inside preRestart is caught and logged as
//   PreRestartException(self, e, cause, optionalMessage); it is best-effort
//   and finishRecreate(cause) still runs (dungeon/FaultHandling.scala:102-114).
// - Resume sends Resume(cause). faultResume resumes processing without
//   calling preRestart, postRestart, or postStop
//   (actor/FaultHandling.scala:373-376, dungeon/FaultHandling.scala:136-153).
// - A failure inside finishRecreate fails the actor with
//   PostRestartException(self, e, cause): the new value, wrapping the
//   cause of the restart as originalCause (dungeon/FaultHandling.scala:297-301).
//
// The projection has a grandparent g, a parent p whose preRestart keeps
// its children, and a child c. A cause is the kind of the value, the
// value's number, and the number of the original cause a PreRestart or
// PostRestart failure wraps (0 when it wraps none). A seen value of 0 means
// the hook could not read the value.
//
// Broken modes, each the shape of a port that does not pass the value:
//   KindOnly                     : a decider reads only the kind of the failure.
//   PostRestartWithoutCause      : postRestart receives no cause.
//   DropsOriginal                : a PostRestart failure loses its original cause.
//   ClearsSenderBeforePreRestart : clears currentMessage/sender before preRestart (#1542, Ticket669Spec).
//   ClearsSenderBeforePostStop   : clears currentMessage/sender before postStop (#1542, Ticket669Spec).
module failure_cause {
  type Who = G | P | C
  type Kind = Thrown | PreRestart | PostRestart
  type Cause = { kind: Kind, value: int, original: int }
  type Report = { from: Who, cause: Cause }
  type Command = Recreate(Cause) | Resume(Cause) | Terminate
  type Pending = Idle | PendingReport(Report) | PendingP(Command) | PendingC(Command)
  type Answer = AResume | ARestart | AStop | AEscalate | AThrow
  type Mode = Fixed | KindOnly | PostRestartWithoutCause | DropsOriginal
    | ClearsSenderBeforePreRestart | ClearsSenderBeforePostStop

  type Seen = {
    pDecider: List[Cause], gDecider: List[Cause],
    pPre: List[Cause], pPost: List[Cause], cPre: List[Cause], cPost: List[Cause],
    cPreReplies: List[int], cPostStopReplies: List[int],
  }
  type World = {
    mode: Mode, pending: Pending,
    pAlive: bool, cAlive: bool, cFailedFatally: bool, cNeedsRecovery: bool, cFailurePending: bool,
    nextValue: int, cFailingSender: int, lastPreCause: int, preRestartLogValid: bool,
    recreatesIssued: int, cPreSkipped: int, preHookCount: int, postHookCount: int,
    decidedCauses: Set[Cause], hookCauses: Set[Cause],
    postRestartOriginals: Set[int], cRestartedValues: Set[int],
    cPreErrors: List[Cause], replySenders: Set[int],
    seen: Seen,
  }
  var w: World

  pure def initial(mode: Mode): World = {
    mode: mode, pending: Idle, pAlive: true, cAlive: true,
    cFailedFatally: false, cNeedsRecovery: false, cFailurePending: false,
    nextValue: 1, cFailingSender: 0, lastPreCause: 0, preRestartLogValid: true,
    recreatesIssued: 0, cPreSkipped: 0, preHookCount: 0, postHookCount: 0,
    decidedCauses: Set(), hookCauses: Set(),
    postRestartOriginals: Set(), cRestartedValues: Set(),
    cPreErrors: [], replySenders: Set(),
    seen: {
      pDecider: [], gDecider: [], pPre: [], pPost: [], cPre: [], cPost: [],
      cPreReplies: [], cPostStopReplies: [],
    },
  }

  action initWith(mode: Mode): bool = w' = initial(mode)
  action init = initWith(Fixed)

  pure def thrown(value: int): Cause = { kind: Thrown, value: value, original: 0 }

  pure def asDecided(mode: Mode, cause: Cause): Cause =
    if (mode == KindOnly) { kind: cause.kind, value: 0, original: 0 } else cause

  pure def asPostRestarted(mode: Mode, cause: Cause): Cause =
    if (mode == PostRestartWithoutCause) { kind: Thrown, value: 0, original: 0 } else cause

  pure def raise(x: World, from: Who, cause: Cause): World =
    { ...x, pending: PendingReport({ from: from, cause: cause }) }

  // c fails while handling a message from sender `w.nextValue`, throwing a fresh value.
  // Pekko dungeon/FaultHandling.scala:101-104, :254 preserves currentMessage (sender)
  // across preRestart and postStop (Ticket669Spec.scala:25-77).
  action childThrows = all {
    w.cAlive, not(w.cNeedsRecovery), not(w.cFailurePending), w.pending == Idle, w.nextValue <= 3,
    w' = { ...raise(w, C, thrown(w.nextValue)), nextValue: w.nextValue + 1,
      cFailingSender: w.nextValue, cNeedsRecovery: w.cFailedFatally, cFailurePending: true },
  }

  // p's decider answers for c's failure.
  // Pekko actor/FaultHandling.scala:373-388 always sends Resume(cause) on AResume;
  // if c failed fatally (PostRestart), c's faultResume converts Resume into Restart
  // (dungeon/FaultHandling.scala:137-144).
  action decideAtP(answer: Answer): bool =
    match w.pending {
      | PendingReport(r) => all {
          r.from == C,
          val cause = r.cause
          val d = asDecided(w.mode, cause)
          val nextPostOriginals =
            if (d.kind == PostRestart) w.postRestartOriginals.union(Set(d.original))
            else w.postRestartOriginals
          val x = { ...w, pending: Idle,
            decidedCauses: w.decidedCauses.union(Set(d)),
            postRestartOriginals: nextPostOriginals,
            seen: { ...w.seen, pDecider: w.seen.pDecider.append(d) } }
          w' = match answer {
            | AResume => { ...x, pending: PendingC(Resume(cause)) }
            | ARestart => { ...x, pending: PendingC(Recreate(cause)),
                recreatesIssued: x.recreatesIssued + 1 }
            | AStop => { ...x, pending: PendingC(Terminate) }
            | AEscalate => raise(x, P, cause)
            | AThrow => { ...raise(x, P, thrown(x.nextValue)), nextValue: x.nextValue + 1 }
          },
        }
      | _ => all { false, w' = w }
    }

  // g's decider answers for p's failure.
  action decideAtG(answer: Answer): bool =
    match w.pending {
      | PendingReport(r) => all {
          r.from == P,
          answer == AResume or answer == ARestart or answer == AStop,
          val cause = r.cause
          val d = asDecided(w.mode, cause)
          val x = { ...w, pending: Idle,
            decidedCauses: w.decidedCauses.union(Set(d)),
            seen: { ...w.seen, gDecider: w.seen.gDecider.append(d) } }
          w' = match answer {
            | AResume => { ...x, pending: PendingP(Resume(cause)) }
            | ARestart => { ...x, pending: PendingP(Recreate(cause)),
                recreatesIssued: x.recreatesIssued + 1 }
            | _ => { ...x, pending: PendingP(Terminate) }
          },
        }
      | _ => all { false, w' = w }
    }

  // p restarts: its hooks see the cause, and c, which p's preRestart keeps,
  // restarts with the same cause.
  action restartParent = all {
    w.pAlive,
    match w.pending {
      | PendingP(cmd) =>
        match cmd {
          | Recreate(cause) => {
            val postCause = asPostRestarted(w.mode, cause)
            w' = { ...w,
              pending: if (w.cAlive) PendingC(Recreate(cause)) else Idle,
              recreatesIssued: if (w.cAlive) w.recreatesIssued + 1 else w.recreatesIssued,
              preHookCount: w.preHookCount + 1, postHookCount: w.postHookCount + 1,
              hookCauses: w.hookCauses.union(Set(cause, postCause)),
              seen: { ...w.seen, pPre: w.seen.pPre.append(cause),
                pPost: w.seen.pPost.append(postCause) } }
          }
          | _ => all { false, w' = w }
        }
      | _ => all { false, w' = w }
    },
  }

  // p resumes without invoking preRestart, postRestart, or postStop
  // (Pekko dungeon/FaultHandling.scala:136-153); resumeChildren (Children.scala:216-222)
  // forwards Resume(cause) to c so a fatally failed child converts Resume into Restart.
  action resumeParent = all {
    w.pAlive,
    match w.pending {
      | PendingP(cmd) =>
        match cmd {
          | Resume(cause) => w' = { ...w, pending: if (w.cAlive) PendingC(Resume(cause)) else Idle }
          | _ => all { false, w' = w }
        }
      | _ => all { false, w' = w }
    },
  }

  // c restarts; `preOk` says whether its preRestart returns and `postOk` says
  // whether its postRestart returns.
  // Pekko dungeon/FaultHandling.scala:102-114: a failure in preRestart is caught
  // and logged as PreRestartException(self, e, cause, optionalMessage), and
  // finishRecreate(cause) still runs postRestart(cause).
  // Pekko dungeon/FaultHandling.scala:83-86, 104, 137-144: once c enters FailedFatally
  // (after a PostRestart failure), clearFailed never clears FailedFatally; every later
  // Restart skips preRestart and every later Resume(cause) converts into Restart.
  action restartChildWith(preOk: bool, postOk: bool): bool = all {
    w.cAlive,
    match w.pending {
      | PendingC(cmd) =>
        match cmd {
          | Recreate(cause) => {
            val postCause = asPostRestarted(w.mode, cause)
            val preReply = if (w.mode == ClearsSenderBeforePreRestart) 0 else w.cFailingSender
            val sendsPreReply = not(w.cFailedFatally) and w.cFailingSender > 0
            val preReplies = if (sendsPreReply) w.seen.cPreReplies.append(preReply) else w.seen.cPreReplies
            val nextReplySenders = if (sendsPreReply) w.replySenders.union(Set(preReply)) else w.replySenders
            val preErr = { kind: PreRestart, value: w.nextValue, original: cause.value }
            val logsPreErr = not(w.cFailedFatally) and not(preOk)
            val preErrors = if (logsPreErr) w.cPreErrors.append(preErr) else w.cPreErrors
            val nextPreLogValid =
              if (logsPreErr)
                w.preRestartLogValid and preErr.kind == PreRestart and preErr.value > 0 and preErr.original == cause.value
              else w.preRestartLogValid
            val afterPreNext = if (logsPreErr) w.nextValue + 1 else w.nextValue
            val nextCPre = if (w.cFailedFatally) w.seen.cPre else w.seen.cPre.append(cause)
            val nextPreHookCount = if (w.cFailedFatally) w.preHookCount else w.preHookCount + 1
            val nextPreSkipped = if (w.cFailedFatally) w.cPreSkipped + 1 else w.cPreSkipped
            val nextLastPreCause = if (w.cFailedFatally) w.lastPreCause else cause.value
            val nextHookCauses =
              if (w.cFailedFatally) w.hookCauses.union(Set(postCause))
              else w.hookCauses.union(Set(cause, postCause))
            val x = { ...w, pending: Idle, cFailingSender: 0,
              cFailedFatally: w.cFailedFatally or not(postOk), cNeedsRecovery: not(postOk),
              cFailurePending: not(postOk),
              nextValue: afterPreNext, lastPreCause: nextLastPreCause, preRestartLogValid: nextPreLogValid,
              cPreSkipped: nextPreSkipped,
              preHookCount: nextPreHookCount, postHookCount: w.postHookCount + 1,
              hookCauses: nextHookCauses,
              cRestartedValues: w.cRestartedValues.union(Set(postCause.value)),
              cPreErrors: preErrors,
              replySenders: nextReplySenders,
              seen: { ...w.seen, cPre: nextCPre,
                cPost: w.seen.cPost.append(postCause),
                cPreReplies: preReplies } }
            val original = if (w.mode == DropsOriginal) 0 else cause.value
            w' = if (postOk) x
              else { ...raise(x, C, { kind: PostRestart, value: x.nextValue, original: original }),
                nextValue: x.nextValue + 1 }
          }
          | Resume(cause) => all {
              w.cFailedFatally,
              val postCause = asPostRestarted(w.mode, cause)
              val x = { ...w, pending: Idle, cFailingSender: 0,
                cFailedFatally: true, cNeedsRecovery: not(postOk), cFailurePending: not(postOk),
                recreatesIssued: w.recreatesIssued + 1, cPreSkipped: w.cPreSkipped + 1,
                postHookCount: w.postHookCount + 1,
                hookCauses: w.hookCauses.union(Set(postCause)),
                cRestartedValues: w.cRestartedValues.union(Set(postCause.value)),
                seen: { ...w.seen, cPost: w.seen.cPost.append(postCause) } }
              val original = if (w.mode == DropsOriginal) 0 else cause.value
              w' = if (postOk) x
                else { ...raise(x, C, { kind: PostRestart, value: x.nextValue, original: original }),
                  nextValue: x.nextValue + 1 },
            }
          | Terminate => all { false, w' = w }
        }
      | _ => all { false, w' = w }
    },
  }

  // c restarts with a returning preRestart; `ok` says whether its postRestart returns.
  action restartChild(ok: bool): bool = restartChildWith(true, ok)

  // c resumes without invoking preRestart, postRestart, or postStop when not failed fatally
  // (Pekko dungeon/FaultHandling.scala:136-153).
  action resumeChild = all {
    w.cAlive, not(w.cFailedFatally),
    match w.pending {
      | PendingC(cmd) =>
        match cmd {
          | Resume(_) => w' = { ...w, pending: Idle, cFailurePending: false, cFailingSender: 0 }
          | _ => all { false, w' = w }
        }
      | _ => all { false, w' = w }
    },
  }

  action stopChild = all {
    w.cAlive, w.pending == PendingC(Terminate),
    val postReply = if (w.mode == ClearsSenderBeforePostStop) 0 else w.cFailingSender
    val sendsPostReply = w.cFailingSender > 0
    val postReplies = if (sendsPostReply) w.seen.cPostStopReplies.append(postReply) else w.seen.cPostStopReplies
    val nextReplySenders = if (sendsPostReply) w.replySenders.union(Set(postReply)) else w.replySenders
    w' = { ...w, pending: Idle, cAlive: false, cFailedFatally: false, cNeedsRecovery: false,
      cFailurePending: false, cFailingSender: 0,
      replySenders: nextReplySenders,
      seen: { ...w.seen, cPostStopReplies: postReplies } },
  }

  action stopParent = all {
    w.pAlive, w.pending == PendingP(Terminate),
    w' = { ...w, pending: Idle, pAlive: false, cAlive: false, cFailedFatally: false,
      cNeedsRecovery: false, cFailurePending: false },
  }

  // Every cause a restart hook sees is one a decider answered with.
  val hooksSeeDecidedCauses = w.hookCauses.subseteq(w.decidedCauses)
  // A PostRestart failure wraps the cause of a restart c went through.
  val postRestartWrapsADecidedCause = w.postRestartOriginals.subseteq(w.cRestartedValues)
  // Every PreRestart failure logged by c wraps the exact cause passed to that preRestart hook.
  val preRestartWrapsADecidedCause = w.preRestartLogValid
  // A failure inside preRestart is best-effort logged and never reported to a decider.
  val preRestartNeverReportedToDecider =
    w.decidedCauses.forall(cause => cause.kind != PreRestart)
  // Resume never invokes preRestart or postRestart hooks: preRestart and postRestart
  // budgets are tracked separately so skipped fatal preRestarts leave zero slack.
  val resumeCallsNoHooks =
    w.preHookCount <= w.recreatesIssued - w.cPreSkipped
      and w.postHookCount <= w.recreatesIssued
  // A fatally failed child awaiting recovery (after PostRestart failure) never settles
  // alive without being recreated or stopped (Pekko dungeon/FaultHandling.scala:137-144).
  val fatalChildNeverSettlesAlive =
    not(w.cNeedsRecovery and w.cAlive and w.pending == Idle)
  // An unhandled child failure never settles idle without the child handling Resume,
  // Restart, or Stop (Pekko dungeon/Children.scala:216-222).
  val childFailureNeverDroppedIdle =
    not(w.cFailurePending and w.cAlive and w.pending == Idle)
  // #1542 (Ticket669Spec): replies sent to sender() inside preRestart and postStop
  // reach the sender of the failing message (non-zero), never deadLetters (0).
  val hooksReplyToFailingSender = not(0.in(w.replySenders))
  val invariant =
    hooksSeeDecidedCauses and postRestartWrapsADecidedCause
      and preRestartWrapsADecidedCause and preRestartNeverReportedToDecider
      and resumeCallsNoHooks and fatalChildNeverSettlesAlive
      and childFailureNeverDroppedIdle and hooksReplyToFailingSender

  action step = any {
    childThrows,
    { nondet answer = oneOf(Set(AResume, ARestart, AStop, AEscalate, AThrow)) decideAtP(answer) },
    { nondet answer = oneOf(Set(AResume, ARestart, AStop)) decideAtG(answer) },
    restartParent, resumeParent,
    { nondet preOk = oneOf(Set(true, false))
      nondet postOk = oneOf(Set(true, false))
      restartChildWith(preOk, postOk) },
    resumeChild, stopChild, stopParent,
    all { w.pending == Idle, w' = w },
  }

  // Broken transitions used only by negative-control tests (never wired into `step`).

  // Bug: preRestart failure is logged as raw Thrown instead of PreRestartException.
  action restartChildPreRestartUnwrappedBug = all {
    w.cAlive,
    match w.pending {
      | PendingC(cmd) =>
        match cmd {
          | Recreate(cause) => {
            val err = thrown(w.nextValue)
            w' = { ...w, pending: Idle, cFailingSender: 0, cFailurePending: false,
              nextValue: w.nextValue + 1, lastPreCause: cause.value,
              preRestartLogValid: w.preRestartLogValid
                and err.kind == PreRestart and err.value > 0 and err.original == cause.value,
              preHookCount: w.preHookCount + 1, postHookCount: w.postHookCount + 1,
              hookCauses: w.hookCauses.union(Set(cause)),
              cRestartedValues: w.cRestartedValues.union(Set(cause.value)),
              cPreErrors: w.cPreErrors.append(err),
              seen: { ...w.seen, cPre: w.seen.cPre.append(cause),
                cPost: w.seen.cPost.append(cause) } }
          }
          | _ => all { false, w' = w }
        }
      | _ => all { false, w' = w }
    },
  }

  // Bug: PreRestartException drops the original restart cause (original == 0).
  action restartChildPreRestartDropsOriginalBug = all {
    w.cAlive,
    match w.pending {
      | PendingC(cmd) =>
        match cmd {
          | Recreate(cause) => {
            val err = { kind: PreRestart, value: w.nextValue, original: 0 }
            w' = { ...w, pending: Idle, cFailingSender: 0, cFailurePending: false,
              nextValue: w.nextValue + 1, lastPreCause: cause.value,
              preRestartLogValid: w.preRestartLogValid
                and err.kind == PreRestart and err.value > 0 and err.original == cause.value,
              preHookCount: w.preHookCount + 1, postHookCount: w.postHookCount + 1,
              hookCauses: w.hookCauses.union(Set(cause)),
              cRestartedValues: w.cRestartedValues.union(Set(cause.value)),
              cPreErrors: w.cPreErrors.append(err),
              seen: { ...w.seen, cPre: w.seen.cPre.append(cause),
                cPost: w.seen.cPost.append(cause) } }
          }
          | _ => all { false, w' = w }
        }
      | _ => all { false, w' = w }
    },
  }

  // Bug: PreRestartException wraps a stale earlier restart cause (lastPreCause)
  // instead of the cause passed to the current preRestart hook.
  action restartChildPreRestartStaleOriginalBug = all {
    w.cAlive,
    match w.pending {
      | PendingC(cmd) =>
        match cmd {
          | Recreate(cause) => {
            val err = { kind: PreRestart, value: w.nextValue, original: w.lastPreCause }
            w' = { ...w, pending: Idle, cFailingSender: 0, cFailurePending: false,
              nextValue: w.nextValue + 1, lastPreCause: cause.value,
              preRestartLogValid: w.preRestartLogValid
                and err.kind == PreRestart and err.value > 0 and err.original == cause.value,
              preHookCount: w.preHookCount + 1, postHookCount: w.postHookCount + 1,
              hookCauses: w.hookCauses.union(Set(cause)),
              cRestartedValues: w.cRestartedValues.union(Set(cause.value)),
              cPreErrors: w.cPreErrors.append(err),
              seen: { ...w.seen, cPre: w.seen.cPre.append(cause),
                cPost: w.seen.cPost.append(cause) } }
          }
          | _ => all { false, w' = w }
        }
      | _ => all { false, w' = w }
    },
  }

  // Bug: preRestart failure is reported to the supervisor decider instead of best-effort logging.
  action restartChildPreRestartEscalatesBug = all {
    w.cAlive,
    match w.pending {
      | PendingC(cmd) =>
        match cmd {
          | Recreate(cause) => {
            val x = { ...w, pending: Idle, cFailingSender: 0, lastPreCause: cause.value,
              preHookCount: w.preHookCount + 1, postHookCount: w.postHookCount + 1,
              hookCauses: w.hookCauses.union(Set(cause)),
              cRestartedValues: w.cRestartedValues.union(Set(cause.value)),
              seen: { ...w.seen, cPre: w.seen.cPre.append(cause), cPost: w.seen.cPost.append(cause) } }
            w' = { ...raise(x, C, { kind: PreRestart, value: x.nextValue, original: cause.value }),
              nextValue: x.nextValue + 1 }
          }
          | _ => all { false, w' = w }
        }
      | _ => all { false, w' = w }
    },
  }

  // Bug: Resume erroneously invokes preRestart on the child.
  action resumeChildCallsPreRestartBug = all {
    w.cAlive,
    match w.pending {
      | PendingC(cmd) =>
        match cmd {
          | Resume(cause) => w' = { ...w, pending: Idle, cFailingSender: 0, cFailurePending: false,
              preHookCount: w.preHookCount + 1,
              hookCauses: w.hookCauses.union(Set(cause)),
              seen: { ...w.seen, cPre: w.seen.cPre.append(cause) } }
          | _ => all { false, w' = w }
        }
      | _ => all { false, w' = w }
    },
  }

  // Bug: Resume erroneously invokes postRestart on the child.
  action resumeChildCallsPostRestartBug = all {
    w.cAlive,
    match w.pending {
      | PendingC(cmd) =>
        match cmd {
          | Resume(cause) => w' = { ...w, pending: Idle, cFailingSender: 0, cFailurePending: false,
              postHookCount: w.postHookCount + 1,
              hookCauses: w.hookCauses.union(Set(cause)),
              cRestartedValues: w.cRestartedValues.union(Set(cause.value)),
              seen: { ...w.seen, cPost: w.seen.cPost.append(cause) } }
          | _ => all { false, w' = w }
        }
      | _ => all { false, w' = w }
    },
  }

  // Bug: Resume at grandparent erroneously invokes parent restart hooks.
  action resumeParentCallsHooksBug = all {
    w.pAlive,
    match w.pending {
      | PendingP(cmd) =>
        match cmd {
          | Resume(cause) => w' = { ...w, pending: Idle,
              preHookCount: w.preHookCount + 1, postHookCount: w.postHookCount + 1,
              hookCauses: w.hookCauses.union(Set(cause)),
              seen: { ...w.seen, pPre: w.seen.pPre.append(cause), pPost: w.seen.pPost.append(cause) } }
          | _ => all { false, w' = w }
        }
      | _ => all { false, w' = w }
    },
  }

  // Bug: resumeParent drops child resume instead of forwarding Resume(cause) to c,
  // leaving a fatally failed child settled alive without Recreate.
  action resumeParentSkipsChildResumeBug = all {
    w.pAlive,
    match w.pending {
      | PendingP(cmd) =>
        match cmd {
          | Resume(_) => w' = { ...w, pending: Idle, cFailingSender: 0 }
          | _ => all { false, w' = w }
        }
      | _ => all { false, w' = w }
    },
  }

  // Bug: a fatally failed child resumes in-place instead of converting Resume into Restart.
  action resumeFatalChildInPlaceBug = all {
    w.cAlive, w.cFailedFatally,
    match w.pending {
      | PendingC(cmd) =>
        match cmd {
          | Resume(_) => w' = { ...w, pending: Idle, cFailingSender: 0 }
          | _ => all { false, w' = w }
        }
      | _ => all { false, w' = w }
    },
  }

  run restartHandsTheThrownValueToTheHooksTest =
    init.then(childThrows).then(decideAtP(ARestart)).then(restartChild(true))
      .expect(invariant and w.seen.pDecider == [thrown(1)] and w.seen.cPre == [thrown(1)]
        and w.seen.cPost == [thrown(1)] and w.pending == Idle)

  run aFailedPostRestartWrapsTheRestartCauseTest =
    init.then(childThrows).then(decideAtP(ARestart)).then(restartChild(false))
      .then(decideAtP(AStop)).then(stopChild)
      .expect(invariant and w.seen.pDecider == [thrown(1), { kind: PostRestart, value: 2, original: 1 }]
        and w.seen.cPost == [thrown(1)] and not(w.cAlive))

  run escalateHandsTheSameValueUpAndToTheSurvivorTest =
    init.then(childThrows).then(decideAtP(AEscalate)).then(decideAtG(ARestart))
      .then(restartParent).then(restartChild(true))
      .expect(invariant and w.seen.pDecider == [thrown(1)] and w.seen.gDecider == [thrown(1)]
        and w.seen.pPre == [thrown(1)] and w.seen.pPost == [thrown(1)]
        and w.seen.cPre == [thrown(1)] and w.seen.cPost == [thrown(1)])

  run aThrowingDeciderEscalatesItsOwnValueTest =
    init.then(childThrows).then(decideAtP(AThrow)).then(decideAtG(ARestart))
      .then(restartParent).then(restartChild(true))
      .expect(invariant and w.seen.pDecider == [thrown(1)] and w.seen.gDecider == [thrown(2)]
        and w.seen.pPost == [thrown(2)] and w.seen.cPre == [thrown(2)] and w.seen.cPost == [thrown(2)])

  run aFailedPreRestartWrapsTheRestartCauseAndContinuesTest =
    init.then(childThrows).then(decideAtP(ARestart)).then(restartChildWith(false, true))
      .expect(invariant and w.seen.pDecider == [thrown(1)] and w.seen.cPre == [thrown(1)]
        and w.seen.cPost == [thrown(1)]
        and w.cPreErrors == [{ kind: PreRestart, value: 2, original: 1 }]
        and w.cAlive and w.pending == Idle)

  run aFailedPreRestartAndPostRestartBothWrapOriginalTest =
    init.then(childThrows).then(decideAtP(ARestart)).then(restartChildWith(false, false))
      .then(decideAtP(AStop)).then(stopChild)
      .expect(invariant and w.cPreErrors == [{ kind: PreRestart, value: 2, original: 1 }]
        and w.seen.pDecider == [thrown(1), { kind: PostRestart, value: 3, original: 1 }]
        and not(w.cAlive))

  run resumeChildCallsNoHooksAndKeepsChildAliveTest =
    init.then(childThrows).then(decideAtP(AResume)).then(resumeChild)
      .expect(invariant and w.seen.pDecider == [thrown(1)] and w.seen.cPre == []
        and w.seen.cPost == [] and w.seen.cPreReplies == [] and w.seen.cPostStopReplies == []
        and w.cAlive and w.cFailingSender == 0)

  run escalateThenResumeParentCallsNoHooksTest =
    init.then(childThrows).then(decideAtP(AEscalate)).then(decideAtG(AResume))
      .then(resumeParent).then(resumeChild)
      .expect(invariant and w.seen.pDecider == [thrown(1)] and w.seen.gDecider == [thrown(1)]
        and w.seen.pPre == [] and w.seen.pPost == [] and w.seen.cPre == [] and w.seen.cPost == []
        and w.pAlive and w.cAlive and w.cFailingSender == 0)

  run directPostRestartResumeConvertsToRestartTest =
    init.then(childThrows).then(decideAtP(ARestart)).then(restartChild(false))
      .then(decideAtP(AResume)).then(restartChild(true))
      .expect(invariant and w.seen.cPre == [thrown(1)]
        and w.seen.cPost == [thrown(1), { kind: PostRestart, value: 2, original: 1 }]
        and w.cFailedFatally and not(w.cNeedsRecovery) and w.cAlive)

  run escalatedPostRestartResumeFromGrandparentRestartsChildTest =
    init.then(childThrows).then(decideAtP(ARestart)).then(restartChild(false))
      .then(decideAtP(AEscalate)).then(decideAtG(AResume))
      .then(resumeParent).then(restartChild(true))
      .expect(invariant and w.seen.pPre == [] and w.seen.pPost == []
        and w.seen.cPre == [thrown(1)]
        and w.seen.cPost == [thrown(1), { kind: PostRestart, value: 2, original: 1 }]
        and w.cFailedFatally and not(w.cNeedsRecovery) and w.pAlive and w.cAlive)

  run fatalStatePersistsAfterRecoveryAndConvertsLaterResumeToRestartTest =
    init.then(childThrows).then(decideAtP(ARestart)).then(restartChild(false))
      .then(decideAtP(AResume)).then(restartChild(true))
      .then(childThrows).then(decideAtP(AResume)).then(restartChild(true))
      .expect(invariant and w.seen.cPre == [thrown(1)]
        and w.seen.cPost == [thrown(1), { kind: PostRestart, value: 2, original: 1 }, thrown(3)]
        and w.cFailedFatally and not(w.cNeedsRecovery) and w.cAlive)

  run aDeciderReadingOnlyTheKindIsDetectedTest =
    initWith(KindOnly).then(childThrows).then(decideAtP(ARestart)).then(restartChild(true))
      .expect(not(hooksSeeDecidedCauses) and not(invariant)
        and w.seen.pDecider == [{ kind: Thrown, value: 0, original: 0 }])

  run aPostRestartWithoutTheCauseIsDetectedTest =
    initWith(PostRestartWithoutCause).then(childThrows).then(decideAtP(ARestart)).then(restartChild(true))
      .expect(not(hooksSeeDecidedCauses) and not(invariant)
        and w.seen.cPost == [{ kind: Thrown, value: 0, original: 0 }])

  run aPostRestartFailureWithoutItsOriginalIsDetectedTest =
    initWith(DropsOriginal).then(childThrows).then(decideAtP(ARestart)).then(restartChild(false))
      .then(decideAtP(AStop))
      .expect(not(postRestartWrapsADecidedCause) and not(invariant))

  // #1542 (Ticket669Spec.scala:25-77): sender() is preserved during preRestart and postStop.
  run preRestartRepliesToFailingSenderTest =
    init.then(childThrows).then(decideAtP(ARestart)).then(restartChild(true))
      .expect(invariant and w.seen.cPreReplies == [1] and w.cFailingSender == 0)

  run postStopRepliesToFailingSenderTest =
    init.then(childThrows).then(decideAtP(AStop)).then(stopChild)
      .expect(invariant and w.seen.cPostStopReplies == [1] and not(w.cAlive) and w.cFailingSender == 0)

  run clearedSenderBeforePreRestartIsDetectedTest =
    initWith(ClearsSenderBeforePreRestart).then(childThrows).then(decideAtP(ARestart)).then(restartChild(true))
      .expect(not(hooksReplyToFailingSender) and not(invariant) and w.seen.cPreReplies == [0])

  run clearedSenderBeforePostStopIsDetectedTest =
    initWith(ClearsSenderBeforePostStop).then(childThrows).then(decideAtP(AStop)).then(stopChild)
      .expect(not(hooksReplyToFailingSender) and not(invariant) and w.seen.cPostStopReplies == [0])

  run unwrappedPreRestartFailureIsDetectedTest =
    init.then(childThrows).then(decideAtP(ARestart)).then(restartChildPreRestartUnwrappedBug)
      .expect(not(preRestartWrapsADecidedCause) and not(invariant))

  run preRestartFailureWithoutOriginalIsDetectedTest =
    init.then(childThrows).then(decideAtP(ARestart)).then(restartChildPreRestartDropsOriginalBug)
      .expect(not(preRestartWrapsADecidedCause) and not(invariant))

  run preRestartFailureReportedToDeciderIsDetectedTest =
    init.then(childThrows).then(decideAtP(ARestart)).then(restartChildPreRestartEscalatesBug)
      .then(decideAtP(AStop))
      .expect(not(preRestartNeverReportedToDecider) and not(invariant))

  run resumeChildCallingPreRestartIsDetectedTest =
    init.then(childThrows).then(decideAtP(AResume)).then(resumeChildCallsPreRestartBug)
      .expect(not(resumeCallsNoHooks) and not(invariant))

  run resumeChildCallingPostRestartIsDetectedTest =
    init.then(childThrows).then(decideAtP(AResume)).then(resumeChildCallsPostRestartBug)
      .expect(not(resumeCallsNoHooks) and not(invariant))

  run resumeParentCallingHooksIsDetectedTest =
    init.then(childThrows).then(decideAtP(AEscalate)).then(decideAtG(AResume)).then(resumeParentCallsHooksBug)
      .expect(not(resumeCallsNoHooks) and not(invariant))

  run escalatedPostRestartResumeSkippingChildRestartIsDetectedTest =
    init.then(childThrows).then(decideAtP(ARestart)).then(restartChild(false))
      .then(decideAtP(AEscalate)).then(decideAtG(AResume))
      .then(resumeParentSkipsChildResumeBug)
      .expect(not(fatalChildNeverSettlesAlive) and not(invariant))

  run escalatedPostRestartResumeInPlaceOnFatalChildIsDetectedTest =
    init.then(childThrows).then(decideAtP(ARestart)).then(restartChild(false))
      .then(decideAtP(AEscalate)).then(decideAtG(AResume))
      .then(resumeParent).then(resumeFatalChildInPlaceBug)
      .expect(not(fatalChildNeverSettlesAlive) and not(invariant))

  run resumeCallingPreRestartAfterFatalRecoveryIsDetectedTest =
    init.then(childThrows).then(decideAtP(ARestart)).then(restartChild(false))
      .then(decideAtP(AResume)).then(restartChild(true))
      .then(childThrows).then(decideAtP(AResume)).then(resumeChildCallsPreRestartBug)
      .expect(not(resumeCallsNoHooks) and not(invariant))

  run directResumeInPlaceAfterFatalRecoveryIsDetectedTest =
    init.then(childThrows).then(decideAtP(ARestart)).then(restartChild(false))
      .then(decideAtP(AResume)).then(restartChild(true))
      .then(childThrows).then(decideAtP(AResume)).then(resumeFatalChildInPlaceBug)
      .expect(not(fatalChildNeverSettlesAlive) and not(invariant))

  run grandparentResumeInPlaceAfterFatalRecoveryIsDetectedTest =
    init.then(childThrows).then(decideAtP(ARestart)).then(restartChild(false))
      .then(decideAtP(AResume)).then(restartChild(true))
      .then(childThrows).then(decideAtP(AEscalate)).then(decideAtG(AResume))
      .then(resumeParent).then(resumeFatalChildInPlaceBug)
      .expect(not(fatalChildNeverSettlesAlive) and not(invariant))

  run secondPreRestartFailureWrapsCurrentRestartCauseTest =
    init.then(childThrows).then(decideAtP(ARestart)).then(restartChildWith(false, true))
      .then(childThrows).then(decideAtP(ARestart)).then(restartChildWith(false, true))
      .expect(invariant and w.cPreErrors == [
        { kind: PreRestart, value: 2, original: 1 },
        { kind: PreRestart, value: 4, original: 3 },
      ])

  run secondPreRestartFailureWrappingStaleOriginalIsDetectedTest =
    init.then(childThrows).then(decideAtP(ARestart)).then(restartChildWith(false, true))
      .then(childThrows).then(decideAtP(ARestart)).then(restartChildPreRestartStaleOriginalBug)
      .expect(not(preRestartWrapsADecidedCause) and not(invariant) and w.cPreErrors == [
        { kind: PreRestart, value: 2, original: 1 },
        { kind: PreRestart, value: 4, original: 1 },
      ])

  run nonFatalResumeSkippingChildForwardingIsDetectedTest =
    init.then(childThrows).then(decideAtP(AEscalate)).then(decideAtG(AResume))
      .then(resumeParentSkipsChildResumeBug)
      .expect(not(childFailureNeverDroppedIdle) and not(invariant))
}
