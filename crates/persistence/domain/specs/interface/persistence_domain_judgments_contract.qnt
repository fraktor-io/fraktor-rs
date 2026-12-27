// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// Snapshot selection, recovery, retention, sequence numbers, durable state
// revisions and at-least-once delivery. Each transition records the inputs
// and outcome of one judgment. Only the delivery window carries over between
// calls. Every tick probes a fresh window with three pending deliveries.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: persistence/src/main/scala/org/apache/pekko/persistence/SnapshotProtocol.scala:183-191, persistence/src/main/scala/org/apache/pekko/persistence/snapshot/SnapshotStore.scala:55, persistence/src/main/scala/org/apache/pekko/persistence/PersistentActor.scala:103-112, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/RetentionCriteriaImpl.scala:33-45, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:925-943, persistence/src/main/scala/org/apache/pekko/persistence/state/scaladsl/DurableStateUpdateStore.scala:50-63, persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:357-360, persistence/src/main/scala/org/apache/pekko/persistence/AtLeastOnceDelivery.scala:263-336
// spec: persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedBehaviorRetentionSpec.scala:309-362, persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedSequenceNumberSpec.scala:90-175, persistence/src/test/scala/org/apache/pekko/persistence/AtLeastOnceDeliverySpec.scala:428-455, persistence-tck/src/main/scala/org/apache/pekko/persistence/snapshot/SnapshotStoreSpec.scala:94-125
// Differences: none.
module persistence_domain_judgments_contract {
  // fraktor-added: first selectable sequence number.
  pure val SNAP_MIN_SEQ = 5

  // fraktor-added: last selectable sequence number.
  pure val SNAP_MAX_SEQ = 10

  // fraktor-added: earliest selectable timestamp.
  pure val SNAP_MIN_TS = 100

  // fraktor-added: latest selectable timestamp.
  pure val SNAP_MAX_TS = 200

  // fraktor-added: replay limit below the latest snapshot bound.
  pure val CUSTOM_REPLAY_BOUND = 3

  // fraktor-added: events per retained batch.
  pure val RETENTION_EVENTS = 3

  // fraktor-added: number of retained batches.
  pure val RETENTION_KEEP = 2

  // fraktor-added: small finite model bound representing u64::MAX for SequenceNr and LATEST.
  pure val SEQ_MAX = 10

  // fraktor-added: fixed revision for independent write proposals.
  pure val STORED_REV = 4

  // fraktor-added: two slots keep a delivery pending after the first confirmation.
  pure val DEL_CAP = 2

  // fraktor-added: interval separating the overdue and early tick cases.
  pure val DEL_INTERVAL = 5

  // fraktor-added: a third eligible message exceeds this burst.
  pure val DEL_BURST = 2

  // fraktor-added: optional integer result of pure persistence judgments.
  type MaybeInt = NoneInt | SomeInt(int)

  // fraktor-added: validation outcome for retention configuration and revision checks.
  type Decision = Unchecked | Accepted | Rejected

  // fraktor-added: outcome of confirming a delivery id against the unconfirmed window.
  type ConfirmOutcome = ConfirmUnchecked | ConfirmApplied | ConfirmIgnored

  // fraktor-added: observable state across all pure persistence domain judgments.
  type State = {
    snapChecked: bool,
    snapSeq: int,
    snapTs: int,
    snapMatched: bool,
    recoveryChecked: bool,
    recoveryToSeq: int,
    recoverySnapMaxSeq: int,
    recoveryMatchesBeyond: bool,
    noneRecoveryChecked: bool,
    noneRecoveryToSeq: int,
    noneRecoveryMatchesSaved: bool,
    retConfigEvents: int,
    retConfigKeep: int,
    retConfigVerdict: Decision,
    retDeleteChecked: bool,
    retDeleteEnabled: bool,
    retSnapSeq: int,
    retEventsDeleteTo: MaybeInt,
    seqChecked: bool,
    seqInput: int,
    seqNext: MaybeInt,
    revStored: int,
    revProposed: int,
    revVerdict: Decision,
    delPrevId: int,
    delLastId: int,
    delUnconfirmed: int,
    delIdIssued: bool,
    delPending1: bool,
    delPending2: bool,
    delConfirmPrevCount: int,
    delConfirmAfterCount: int,
    delConfirmWasPending: bool,
    delConfirmOutcome: ConfirmOutcome,
    tickChecked: bool,
    tickNow: int,
    tickOverdueNeverSent: bool,
    tickOverdueSent10: bool,
    tickOverdueSent11: bool,
    tickSelectedCount: int,
  }

  // fraktor-added: records each action and its arguments for quint-connect replay.
  type Action =
    | Init
    | CheckSnapshotBounds({ seq: int, ts: int })
    | CheckCustomRecovery({ toSeq: int })
    | CheckNoneRecovery
    | ConfigureRetention({ events: int, keep: int, deleteEvents: bool })
    | EvaluateRetentionDeletion({ snapSeq: int, onlyOne: bool, deleteEvents: bool })
    | AdvanceSequenceNr({ current: int })
    | CheckRevisionWrite({ proposed: int })
    | IssueDelivery
    | ConfirmDelivery({ id: int })
    | RunRedeliveryTick({ now: int })

  // fraktor-added: the single state record variable.
  var state: State

  // fraktor-added: names the step and its parameters for replay.
  var lastAction: Action

  // fraktor-added: initial state before any pure judgment has been evaluated.
  pure val initial: State = {
    snapChecked: false,
    snapSeq: 0,
    snapTs: 0,
    snapMatched: false,
    recoveryChecked: false,
    recoveryToSeq: 0,
    recoverySnapMaxSeq: 0,
    recoveryMatchesBeyond: false,
    noneRecoveryChecked: false,
    noneRecoveryToSeq: 0,
    noneRecoveryMatchesSaved: false,
    retConfigEvents: 0,
    retConfigKeep: 0,
    retConfigVerdict: Unchecked,
    retDeleteChecked: false,
    retDeleteEnabled: false,
    retSnapSeq: 0,
    retEventsDeleteTo: NoneInt,
    seqChecked: false,
    seqInput: 0,
    seqNext: NoneInt,
    revStored: STORED_REV,
    revProposed: 0,
    revVerdict: Unchecked,
    delPrevId: 0,
    delLastId: 0,
    delUnconfirmed: 0,
    delIdIssued: false,
    delPending1: false,
    delPending2: false,
    delConfirmPrevCount: 0,
    delConfirmAfterCount: 0,
    delConfirmWasPending: false,
    delConfirmOutcome: ConfirmUnchecked,
    tickChecked: false,
    tickNow: 0,
    tickOverdueNeverSent: false,
    tickOverdueSent10: false,
    tickOverdueSent11: false,
    tickSelectedCount: 0,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/SnapshotProtocol.scala:186-191
  pure def criteriaMatches(seq: int, ts: int): bool =
    seq >= SNAP_MIN_SEQ and seq <= SNAP_MAX_SEQ and ts >= SNAP_MIN_TS and ts <= SNAP_MAX_TS

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:925-943
  pure def retentionDeleteUpper(snapSeq: int, onlyOne: bool, deleteEvents: bool): MaybeInt =
    if (not(deleteEvents)) NoneInt
    else if (onlyOne) SomeInt(snapSeq)
    else {
      val kept = RETENTION_KEEP * RETENTION_EVENTS
      SomeInt(if (snapSeq > kept) snapSeq - kept else 0)
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/AtLeastOnceDelivery.scala:323-336
  pure def isOverdue(sentAt: MaybeInt, now: int): bool =
    match sentAt {
      | NoneInt => true
      | SomeInt(t) => t + DEL_INTERVAL <= now
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/AtLeastOnceDelivery.scala:323-336
  pure def selectedForTick(oNever: bool, o10: bool, o11: bool): int = {
    val eligible = (if (oNever) 1 else 0) + (if (o10) 1 else 0) + (if (o11) 1 else 0)
    if (eligible <= DEL_BURST) eligible else DEL_BURST
  }

  // fraktor-added: initializes the judgment state.
  action init: bool = all {
    state' = initial,
    lastAction' = Init,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/SnapshotProtocol.scala:186-191
  action checkSnapshotBounds(seq: int, ts: int): bool = all {
    state' = {
      ...state,
      snapChecked: true,
      snapSeq: seq,
      snapTs: ts,
      snapMatched: criteriaMatches(seq, ts),
    },
    lastAction' = CheckSnapshotBounds({ seq: seq, ts: ts }),
  }

  // fraktor-added: nondeterministic wrapper for checkSnapshotBounds in step.
  action stepSnapshotBounds: bool = {
    nondet seq = Set(4, 5, 7, 10, 11).oneOf()
    nondet ts = Set(99, 100, 150, 200, 201).oneOf()
    checkSnapshotBounds(seq, ts)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/snapshot/SnapshotStore.scala:55
  action checkCustomRecovery(toSeq: int): bool = {
    val clamped = if (toSeq < SEQ_MAX) toSeq else SEQ_MAX
    all {
      state' = {
        ...state,
        recoveryChecked: true,
        recoveryToSeq: toSeq,
        recoverySnapMaxSeq: clamped,
        recoveryMatchesBeyond: (toSeq + 1) <= clamped,
      },
      lastAction' = CheckCustomRecovery({ toSeq: toSeq }),
    }
  }

  // fraktor-added: nondeterministic wrapper for checkCustomRecovery in step.
  action stepCustomRecovery: bool = {
    nondet toSeq = Set(1, CUSTOM_REPLAY_BOUND, 5).oneOf()
    checkCustomRecovery(toSeq)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/PersistentActor.scala:103-112
  action checkNoneRecovery: bool = all {
    state' = {
      ...state,
      noneRecoveryChecked: true,
      noneRecoveryToSeq: 0,
      noneRecoveryMatchesSaved: false,
    },
    lastAction' = CheckNoneRecovery,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/RetentionCriteriaImpl.scala:33-34
  action configureRetention(events: int, keep: int, deleteEvents: bool): bool = {
    val verdict = if (events == 0 or keep == 0) Rejected else Accepted
    all {
      state' = {
        ...state,
        retConfigEvents: events,
        retConfigKeep: keep,
        retConfigVerdict: verdict,
      },
      lastAction' = ConfigureRetention({ events: events, keep: keep, deleteEvents: deleteEvents }),
    }
  }

  // fraktor-added: nondeterministic wrapper for configureRetention in step.
  action stepRetentionConfig: bool = {
    nondet events = Set(0, RETENTION_EVENTS).oneOf()
    nondet keep = Set(0, RETENTION_KEEP).oneOf()
    nondet deleteEvents = Set(false, true).oneOf()
    configureRetention(events, keep, deleteEvents)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:925-943
  action evaluateRetentionDeletion(snapSeq: int, onlyOne: bool, deleteEvents: bool): bool = all {
    state' = {
      ...state,
      retDeleteChecked: true,
      retDeleteEnabled: deleteEvents,
      retSnapSeq: snapSeq,
      retEventsDeleteTo: retentionDeleteUpper(snapSeq, onlyOne, deleteEvents),
    },
    lastAction' = EvaluateRetentionDeletion({ snapSeq: snapSeq, onlyOne: onlyOne, deleteEvents: deleteEvents }),
  }

  // fraktor-added: nondeterministic wrapper for evaluateRetentionDeletion in step.
  action stepRetentionDeletion: bool = {
    nondet snapSeq = Set(5, 12).oneOf()
    nondet onlyOne = Set(false, true).oneOf()
    nondet deleteEvents = Set(false, true).oneOf()
    evaluateRetentionDeletion(snapSeq, onlyOne, deleteEvents)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:357-360
  action advanceSequenceNr(current: int): bool = {
    val nextVal = if (current >= SEQ_MAX) NoneInt else SomeInt(current + 1)
    all {
      state' = {
        ...state,
        seqChecked: true,
        seqInput: current,
        seqNext: nextVal,
      },
      lastAction' = AdvanceSequenceNr({ current: current }),
    }
  }

  // fraktor-added: nondeterministic wrapper for advanceSequenceNr in step.
  action stepSequenceNr: bool = {
    nondet current = Set(0, 4, SEQ_MAX).oneOf()
    advanceSequenceNr(current)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/state/scaladsl/DurableStateUpdateStore.scala:50-63
  action checkRevisionWrite(proposed: int): bool = {
    val verdict = if (proposed == state.revStored + 1) Accepted else Rejected
    all {
      state' = {
        ...state,
        revProposed: proposed,
        revVerdict: verdict,
      },
      lastAction' = CheckRevisionWrite({ proposed: proposed }),
    }
  }

  // fraktor-added: nondeterministic wrapper for checkRevisionWrite in step.
  action stepRevisionWrite: bool = {
    nondet proposed = Set(3, 4, 5, 6).oneOf()
    checkRevisionWrite(proposed)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/AtLeastOnceDelivery.scala:263-275
  action issueDelivery: bool = all {
    state.delUnconfirmed < DEL_CAP,
    state.delLastId < DEL_CAP,
    {
      val nextId = state.delLastId + 1
      all {
        state' = {
          ...state,
          delPrevId: state.delLastId,
          delLastId: nextId,
          delUnconfirmed: state.delUnconfirmed + 1,
          delIdIssued: true,
          delPending1: if (nextId == 1) true else state.delPending1,
          delPending2: if (nextId == 2) true else state.delPending2,
        },
        lastAction' = IssueDelivery,
      }
    },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/AtLeastOnceDelivery.scala:309-315
  action confirmDelivery(id: int): bool = {
    val isPending = (id == 1 and state.delPending1) or (id == 2 and state.delPending2)
    val nextCount = if (isPending) state.delUnconfirmed - 1 else state.delUnconfirmed
    all {
      state' = {
        ...state,
        delUnconfirmed: nextCount,
        delPending1: if (id == 1) false else state.delPending1,
        delPending2: if (id == 2) false else state.delPending2,
        delConfirmPrevCount: state.delUnconfirmed,
        delConfirmAfterCount: nextCount,
        delConfirmWasPending: isPending,
        delConfirmOutcome: if (isPending) ConfirmApplied else ConfirmIgnored,
      },
      lastAction' = ConfirmDelivery({ id: id }),
    }
  }

  // fraktor-added: nondeterministic wrapper for confirmDelivery in step.
  action stepConfirmDelivery: bool = {
    nondet id = Set(0, 1, 2, 3).oneOf()
    confirmDelivery(id)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/AtLeastOnceDelivery.scala:323-336
  action runRedeliveryTick(now: int): bool = {
    val oNever = isOverdue(NoneInt, now)
    val o10 = isOverdue(SomeInt(10), now)
    val o11 = isOverdue(SomeInt(11), now)
    all {
      state' = {
        ...state,
        tickChecked: true,
        tickNow: now,
        tickOverdueNeverSent: oNever,
        tickOverdueSent10: o10,
        tickOverdueSent11: o11,
        tickSelectedCount: selectedForTick(oNever, o10, o11),
      },
      lastAction' = RunRedeliveryTick({ now: now }),
    }
  }

  // fraktor-added: nondeterministic wrapper for runRedeliveryTick in step.
  action stepRedeliveryTick: bool = {
    nondet now = Set(14, 15, 16).oneOf()
    runRedeliveryTick(now)
  }

  // fraktor-added: next-state relation covering all pure persistence judgments.
  action step: bool = any {
    stepSnapshotBounds,
    stepCustomRecovery,
    checkNoneRecovery,
    stepRetentionConfig,
    stepRetentionDeletion,
    stepSequenceNr,
    stepRevisionWrite,
    issueDelivery,
    stepConfirmDelivery,
    stepRedeliveryTick,
  }

  // fraktor-added: negative control that omits upper sequence bound check.
  action mutantSnapshotMatchesOutsideBound(seq: int, ts: int): bool = all {
    state' = {
      ...state,
      snapChecked: true,
      snapSeq: seq,
      snapTs: ts,
      snapMatched: seq >= SNAP_MIN_SEQ and ts >= SNAP_MIN_TS and ts <= SNAP_MAX_TS,
    },
    lastAction' = CheckSnapshotBounds({ seq: seq, ts: ts }),
  }

  // fraktor-added: negative control that leaves snapshot upper bound unclamped at LATEST.
  action mutantRecoveryIgnoresReplayBound(toSeq: int): bool = all {
    state' = {
      ...state,
      recoveryChecked: true,
      recoveryToSeq: toSeq,
      recoverySnapMaxSeq: SEQ_MAX,
      recoveryMatchesBeyond: (toSeq + 1) <= SEQ_MAX,
    },
    lastAction' = CheckCustomRecovery({ toSeq: toSeq }),
  }

  // fraktor-added: negative control that selects a saved snapshot when recovery is skipped.
  action mutantNoneRecoveryMatchesSnapshot: bool = all {
    state' = {
      ...state,
      noneRecoveryChecked: true,
      noneRecoveryToSeq: 0,
      noneRecoveryMatchesSaved: true,
    },
    lastAction' = CheckNoneRecovery,
  }

  // fraktor-added: negative control that accepts zero retention counts.
  action mutantRetentionAcceptsZero(events: int, keep: int, deleteEvents: bool): bool = all {
    state' = {
      ...state,
      retConfigEvents: events,
      retConfigKeep: keep,
      retConfigVerdict: Accepted,
    },
    lastAction' = ConfigureRetention({ events: events, keep: keep, deleteEvents: deleteEvents }),
  }

  // fraktor-added: negative control that deletes one event beyond the saved snapshot.
  action mutantRetentionDeletesBeyondSnapshot(snapSeq: int, onlyOne: bool): bool = all {
    state' = {
      ...state,
      retDeleteChecked: true,
      retDeleteEnabled: true,
      retSnapSeq: snapSeq,
      retEventsDeleteTo: SomeInt(snapSeq + 1),
    },
    lastAction' = EvaluateRetentionDeletion({ snapSeq: snapSeq, onlyOne: onlyOne, deleteEvents: true }),
  }

  // fraktor-added: negative control that deletes events even when event deletion is off.
  action mutantRetentionDeletesWhenOff(snapSeq: int): bool = all {
    state' = {
      ...state,
      retDeleteChecked: true,
      retDeleteEnabled: false,
      retSnapSeq: snapSeq,
      retEventsDeleteTo: retentionDeleteUpper(snapSeq, false, true),
    },
    lastAction' = EvaluateRetentionDeletion({ snapSeq: snapSeq, onlyOne: false, deleteEvents: false }),
  }

  // fraktor-added: negative control that wraps SEQ_MAX to 0 instead of returning NoneInt.
  action mutantSequenceNrWrapsAtMax: bool = all {
    state' = {
      ...state,
      seqChecked: true,
      seqInput: SEQ_MAX,
      seqNext: SomeInt(0),
    },
    lastAction' = AdvanceSequenceNr({ current: SEQ_MAX }),
  }

  // fraktor-added: negative control that accepts a non-successor revision.
  action mutantRevisionAcceptsStale(proposed: int): bool = all {
    state' = {
      ...state,
      revProposed: proposed,
      revVerdict: Accepted,
    },
    lastAction' = CheckRevisionWrite({ proposed: proposed }),
  }

  // fraktor-added: negative control that skips a delivery id on deliver.
  action mutantDeliveryIdSkipsOne: bool = all {
    state.delUnconfirmed < DEL_CAP,
    {
      val skippedId = state.delLastId + 2
      all {
        state' = {
          ...state,
          delPrevId: state.delLastId,
          delLastId: skippedId,
          delUnconfirmed: state.delUnconfirmed + 1,
          delIdIssued: true,
        },
        lastAction' = IssueDelivery,
      }
    },
  }

  // fraktor-added: negative control that decrements unconfirmed count on duplicate/unknown confirm.
  action mutantDuplicateConfirmDecrements(id: int): bool = {
    val nextCount = if (state.delUnconfirmed > 0) state.delUnconfirmed - 1 else 0
    all {
      state' = {
        ...state,
        delUnconfirmed: nextCount,
        delConfirmPrevCount: state.delUnconfirmed,
        delConfirmAfterCount: nextCount,
        delConfirmWasPending: false,
        delConfirmOutcome: ConfirmApplied,
      },
      lastAction' = ConfirmDelivery({ id: id }),
    }
  }

  // fraktor-added: negative control that marks a non-overdue delivery as overdue one tick early.
  action mutantRedeliverySendsEarly(now: int): bool = {
    val oNever = isOverdue(NoneInt, now)
    val o10 = isOverdue(SomeInt(10), now)
    val o11Early = 11 + DEL_INTERVAL - 1 <= now
    all {
      state' = {
        ...state,
        tickChecked: true,
        tickNow: now,
        tickOverdueNeverSent: oNever,
        tickOverdueSent10: o10,
        tickOverdueSent11: o11Early,
        tickSelectedCount: selectedForTick(oNever, o10, o11Early),
      },
      lastAction' = RunRedeliveryTick({ now: now }),
    }
  }

  // fraktor-added: negative control that ignores burst limit and selects all overdue deliveries.
  action mutantRedeliveryExceedsBurst(now: int): bool = {
    val oNever = isOverdue(NoneInt, now)
    val o10 = isOverdue(SomeInt(10), now)
    val o11 = isOverdue(SomeInt(11), now)
    val allOverdue = (if (oNever) 1 else 0) + (if (o10) 1 else 0) + (if (o11) 1 else 0)
    all {
      state' = {
        ...state,
        tickChecked: true,
        tickNow: now,
        tickOverdueNeverSent: oNever,
        tickOverdueSent10: o10,
        tickOverdueSent11: o11,
        tickSelectedCount: allOverdue,
      },
      lastAction' = RunRedeliveryTick({ now: now }),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/SnapshotProtocol.scala:186-191
  val snapshotMatchesInclusiveBounds: bool =
    state.snapChecked implies
      (state.snapMatched iff not(or {
        state.snapSeq < SNAP_MIN_SEQ, state.snapSeq > SNAP_MAX_SEQ,
        state.snapTs < SNAP_MIN_TS, state.snapTs > SNAP_MAX_TS,
      }))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/snapshot/SnapshotStore.scala:55
  val recoverySnapshotWithinReplayBound: bool =
    state.recoveryChecked implies (state.recoverySnapMaxSeq == state.recoveryToSeq and not(state.recoveryMatchesBeyond))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/PersistentActor.scala:103-112
  val noneRecoverySelectsNothing: bool =
    state.noneRecoveryChecked implies (state.noneRecoveryToSeq == 0 and not(state.noneRecoveryMatchesSaved))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/RetentionCriteriaImpl.scala:33-34
  val retentionRejectsZeroCounts: bool =
    state.retConfigVerdict != Unchecked implies
      ((state.retConfigEvents == 0 or state.retConfigKeep == 0) iff state.retConfigVerdict == Rejected)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:925-935
  val retentionDeletesNeverBeyondSnapshot: bool =
    state.retDeleteChecked implies
      match state.retEventsDeleteTo {
        | NoneInt => true
        | SomeInt(upper) => upper <= state.retSnapSeq
      }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:936-943
  val retentionDeletesOnlyWhenEnabled: bool =
    (state.retDeleteChecked and not(state.retDeleteEnabled)) implies state.retEventsDeleteTo == NoneInt

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:357-360
  val sequenceNrAdvancesByOneUntilMax: bool =
    state.seqChecked implies
      (if (state.seqInput == SEQ_MAX) state.seqNext == NoneInt
       else state.seqNext == SomeInt(state.seqInput + 1))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/state/scaladsl/DurableStateUpdateStore.scala:50-63
  val revisionAcceptsOnlySuccessor: bool =
    state.revVerdict != Unchecked implies
      ((state.revProposed == state.revStored + 1) iff state.revVerdict == Accepted)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/AtLeastOnceDelivery.scala:263-266
  val deliveryIdsConsecutiveFromOne: bool =
    state.delIdIssued implies (state.delLastId >= 1 and state.delLastId == state.delPrevId + 1)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/AtLeastOnceDelivery.scala:309-315
  val unknownOrDuplicateConfirmKeepsCount: bool =
    (state.delConfirmOutcome != ConfirmUnchecked and not(state.delConfirmWasPending)) implies
      (state.delConfirmOutcome == ConfirmIgnored and state.delConfirmAfterCount == state.delConfirmPrevCount)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/AtLeastOnceDelivery.scala:323-336
  val redeliverySelectsOnlyOverdueUpToBurst: bool =
    state.tickChecked implies and {
      state.tickOverdueNeverSent,
      state.tickOverdueSent10 == (10 + DEL_INTERVAL <= state.tickNow),
      state.tickOverdueSent11 == (11 + DEL_INTERVAL <= state.tickNow),
      state.tickSelectedCount <= DEL_BURST,
      state.tickSelectedCount == (if (state.tickOverdueSent10) 2 else 1),
    }

  // fraktor-added: conjunction of all 11 pure persistence judgment invariants.
  val invariant: bool = and {
    snapshotMatchesInclusiveBounds,
    recoverySnapshotWithinReplayBound,
    noneRecoverySelectsNothing,
    retentionRejectsZeroCounts,
    retentionDeletesNeverBeyondSnapshot,
    retentionDeletesOnlyWhenEnabled,
    sequenceNrAdvancesByOneUntilMax,
    revisionAcceptsOnlySuccessor,
    deliveryIdsConsecutiveFromOne,
    unknownOrDuplicateConfirmKeepsCount,
    redeliverySelectsOnlyOverdueUpToBurst,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/SnapshotProtocol.scala:186-191
  run snapshotBoundsTest =
    init
      .then(checkSnapshotBounds(5, 100)).expect(invariant and state.snapMatched)
      .then(checkSnapshotBounds(10, 200)).expect(invariant and state.snapMatched)
      .then(checkSnapshotBounds(11, 150)).expect(invariant and not(state.snapMatched))
      .then(checkSnapshotBounds(4, 150)).expect(invariant and not(state.snapMatched))
      .then(checkSnapshotBounds(7, 201)).expect(invariant and not(state.snapMatched))
      .then(checkSnapshotBounds(7, 99)).expect(invariant and not(state.snapMatched))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/PersistentActor.scala:103-112
  run recoveryBoundsTest =
    init
      .then(checkCustomRecovery(CUSTOM_REPLAY_BOUND)).expect(invariant and state.recoverySnapMaxSeq == 3 and not(state.recoveryMatchesBeyond))
      .then(checkNoneRecovery).expect(invariant and state.noneRecoveryToSeq == 0 and not(state.noneRecoveryMatchesSaved))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/RetentionCriteriaImpl.scala:33-34
  run retentionZeroRejectedTest =
    init
      .then(configureRetention(0, 2, false)).expect(invariant and state.retConfigVerdict == Rejected)
      .then(configureRetention(3, 0, true)).expect(invariant and state.retConfigVerdict == Rejected)
      .then(configureRetention(3, 2, true)).expect(invariant and state.retConfigVerdict == Accepted)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:925-943
  run retentionDeletionTest =
    init
      .then(evaluateRetentionDeletion(12, false, false)).expect(invariant and state.retEventsDeleteTo == NoneInt)
      .then(evaluateRetentionDeletion(12, false, true)).expect(invariant and state.retEventsDeleteTo == SomeInt(6))
      .then(evaluateRetentionDeletion(12, true, true)).expect(invariant and state.retEventsDeleteTo == SomeInt(12))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/state/scaladsl/DurableStateUpdateStore.scala:50-63
  run revisionAcceptanceTest =
    init
      .then(checkRevisionWrite(3)).expect(invariant and state.revVerdict == Rejected)
      .then(checkRevisionWrite(4)).expect(invariant and state.revVerdict == Rejected)
      .then(checkRevisionWrite(5)).expect(invariant and state.revVerdict == Accepted)
      .then(checkRevisionWrite(6)).expect(invariant and state.revVerdict == Rejected)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:357-360
  run sequenceNrAdvanceTest =
    init
      .then(advanceSequenceNr(0)).expect(invariant and state.seqNext == SomeInt(1))
      .then(advanceSequenceNr(4)).expect(invariant and state.seqNext == SomeInt(5))
      .then(advanceSequenceNr(SEQ_MAX)).expect(invariant and state.seqNext == NoneInt)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/AtLeastOnceDelivery.scala:263-315
  run deliveryWindowAccountingTest =
    init
      .then(issueDelivery).expect(invariant and state.delLastId == 1 and state.delUnconfirmed == 1)
      .then(issueDelivery).expect(invariant and state.delLastId == 2 and state.delUnconfirmed == 2)
      .then(confirmDelivery(1)).expect(invariant and state.delConfirmOutcome == ConfirmApplied and state.delUnconfirmed == 1)
      .then(confirmDelivery(1)).expect(invariant and state.delConfirmOutcome == ConfirmIgnored and state.delUnconfirmed == 1)
      .then(confirmDelivery(3)).expect(invariant and state.delConfirmOutcome == ConfirmIgnored and state.delUnconfirmed == 1)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/AtLeastOnceDelivery.scala:323-336
  run redeliveryTimingTest =
    init
      .then(runRedeliveryTick(14)).expect(invariant and state.tickOverdueNeverSent and not(state.tickOverdueSent10) and state.tickSelectedCount == 1)
      .then(runRedeliveryTick(15)).expect(invariant and state.tickOverdueSent10 and not(state.tickOverdueSent11) and state.tickSelectedCount == 2)
      .then(runRedeliveryTick(16)).expect(invariant and state.tickOverdueSent11 and state.tickSelectedCount == 2)

  // fraktor-added: negative control run violating snapshotMatchesInclusiveBounds.
  run mutantSnapshotMatchesOutsideBoundTest =
    init
      .then(checkSnapshotBounds(5, 100)).expect(invariant and state.snapMatched)
      .then(mutantSnapshotMatchesOutsideBound(11, 150)).expect(not(snapshotMatchesInclusiveBounds) and not(invariant))

  // fraktor-added: negative control run violating recoverySnapshotWithinReplayBound.
  run mutantRecoveryIgnoresReplayBoundTest =
    init
      .then(mutantRecoveryIgnoresReplayBound(CUSTOM_REPLAY_BOUND)).expect(not(recoverySnapshotWithinReplayBound) and not(invariant))

  // fraktor-added: negative control run violating noneRecoverySelectsNothing.
  run mutantNoneRecoveryMatchesSnapshotTest =
    init
      .then(mutantNoneRecoveryMatchesSnapshot).expect(not(noneRecoverySelectsNothing) and not(invariant))

  // fraktor-added: negative control run violating retentionRejectsZeroCounts.
  run mutantRetentionAcceptsZeroTest =
    init
      .then(configureRetention(3, 2, true)).expect(invariant and state.retConfigVerdict == Accepted)
      .then(mutantRetentionAcceptsZero(0, 2, false)).expect(not(retentionRejectsZeroCounts) and not(invariant))

  // fraktor-added: negative control run violating retentionDeletesNeverBeyondSnapshot.
  run mutantRetentionDeletesBeyondSnapshotTest =
    init
      .then(evaluateRetentionDeletion(12, false, true)).expect(invariant and state.retEventsDeleteTo == SomeInt(6))
      .then(mutantRetentionDeletesBeyondSnapshot(12, true)).expect(not(retentionDeletesNeverBeyondSnapshot) and not(invariant))

  // fraktor-added: negative control run violating retentionDeletesOnlyWhenEnabled.
  run mutantRetentionDeletesWhenOffTest =
    init
      .then(evaluateRetentionDeletion(12, false, false)).expect(invariant and state.retEventsDeleteTo == NoneInt)
      .then(mutantRetentionDeletesWhenOff(12)).expect(not(retentionDeletesOnlyWhenEnabled) and not(invariant))

  // fraktor-added: negative control run violating revisionAcceptsOnlySuccessor.
  run mutantRevisionAcceptsStaleTest =
    init
      .then(checkRevisionWrite(5)).expect(invariant and state.revVerdict == Accepted)
      .then(mutantRevisionAcceptsStale(4)).expect(not(revisionAcceptsOnlySuccessor) and not(invariant))

  // fraktor-added: negative control run violating sequenceNrAdvancesByOneUntilMax.
  run mutantSequenceNrWrapsAtMaxTest =
    init
      .then(advanceSequenceNr(0)).expect(invariant and state.seqNext == SomeInt(1))
      .then(mutantSequenceNrWrapsAtMax).expect(not(sequenceNrAdvancesByOneUntilMax) and not(invariant))

  // fraktor-added: negative control run violating deliveryIdsConsecutiveFromOne.
  run mutantDeliveryIdSkipsOneTest =
    init
      .then(issueDelivery).expect(invariant and state.delLastId == 1)
      .then(mutantDeliveryIdSkipsOne).expect(not(deliveryIdsConsecutiveFromOne) and not(invariant))

  // fraktor-added: negative control run violating unknownOrDuplicateConfirmKeepsCount.
  run mutantDuplicateConfirmDecrementsTest =
    init
      .then(issueDelivery)
      .then(issueDelivery)
      .then(confirmDelivery(1)).expect(invariant and state.delUnconfirmed == 1)
      .then(mutantDuplicateConfirmDecrements(1)).expect(not(unknownOrDuplicateConfirmKeepsCount) and not(invariant))

  // fraktor-added: negative control run violating redeliverySelectsOnlyOverdueUpToBurst.
  run mutantRedeliverySendsEarlyTest =
    init
      .then(mutantRedeliverySendsEarly(15)).expect(not(redeliverySelectsOnlyOverdueUpToBurst) and not(invariant))

  // fraktor-added: negative control run violating redeliverySelectsOnlyOverdueUpToBurst.
  run mutantRedeliveryExceedsBurstTest =
    init
      .then(mutantRedeliveryExceedsBurst(16)).expect(not(redeliverySelectsOnlyOverdueUpToBurst) and not(invariant))
}
