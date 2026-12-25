// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

// Models Phase 1D (#943):
// 1. DurableStateCoordinator over direct (&self / &mut self) and registry
//    (&mut dyn ErasedDurableStateStore) routes: (None, 0) missing state,
//    (None, revision) deletion tombstones, optimistic revision CAS, concurrent
//    writer conflicts, tagged change emission from the deleted version,
//    wake-is-not-success polling, deferred write callback monotonicity,
//    two-phase timeout completion + reconciling-read fencing, and incarnation
//    fencing against late replies.
// 2. AtLeastOnceDelivery: unconfirmed delivery table, max-unconfirmed cap,
//    idempotent confirmation, overdue/burst/warning redelivery ticks,
//    snapshot/restore continuity across restarts, and the recovery phase, which
//    records deliveries and sends the unconfirmed ones when it ends.
//
// The delivery part follows Apache Pekko v2.0.0
// persistence/src/main/scala/org/apache/pekko/persistence/AtLeastOnceDelivery.scala:
// deliver 271-288, confirm 309-316, redelivery 323-341, send 343-347, snapshot
// 361-377, end of recovery 395-401, which Eventsourced.scala:788-806 runs before the
// actor handles RecoveryCompleted, and a tick during recovery 406-413, which is handled
// before the stash. Deliberate difference:
// - A delivery that was only recorded has the time DEL_NEVER_SENT, not the time one
//   interval before the call, so that a clock near zero cannot make it wait.
module persistence_state_and_delivery {
  // --- DurableStateCoordinator & store state ---
  // The last action with its arguments, so that a replay can repeat it.
  type Action =
    | Init
    | GetState({ registry: bool })
    | StartGet
    | FinishGet
    | StartUpsert({ registry: bool, rev: int, tag: str })
    | StartDelete({ registry: bool, rev: int })
    | ExecuteUncheckedDelete({ registry: bool })
    | WakePendingWrite
    | ExternalUpsert({ tag: str })
    | CommitPendingWrite
    | FinishPendingWrite
    | TimeoutPendingWrite
    | SettleTimedOutWrite({ commit: bool })
    | RestartIncarnation
    | LateReplyOldIncarnation
    | DeliverMsg
    | ConfirmMsg({ id: int })
    | RedeliverTick({ delta: int })
    | CompleteRecovery
    | RestartDelivery
    | SaveDeliverySnapshot
    | RestoreDeliverySnapshot({ max: int })
    | RestoreRawDeliverySnapshot({ lastId: int, id0: int, id1: int, max: int })

  var lastAction: Action
  var viaRegistry: bool
  var incarnation: int
  var inFlightGet: bool
  var inFlightGetInc: int
  var inFlightGetFresh: bool
  var inFlightGetPresent: bool
  var inFlightGetRev: int
  var inFlightGetTag: str
  var storePresent: bool
  var storeRev: int
  var storeTag: str
  var coordPresent: bool
  var coordRev: int
  var coordTag: str
  var pendingWrite: bool
  var pendingCommitted: bool
  var pendingKind: str
  var pendingRev: int
  var pendingTag: str
  var pendingChecked: bool
  var pendingWoken: bool
  var awaitingCompletion: bool
  var timedOutKind: str
  var timedOutRev: int
  var timedOutTag: str
  var timedOutChecked: bool
  var settlementRequired: bool
  var staleAccepted: bool
  var staleGetAccepted: bool
  var unsafeRetryAccepted: bool
  var postTimeoutCorrupted: bool
  var coordRegressed: bool
  var deleteMetadataInvalid: bool
  var emittedChanges: int
  var lastChangeTag: str
  var lastStateOutcome: str

  // --- AtLeastOnceDelivery state (max_unconfirmed = 2 until a restore lowers it, interval = 5,
  // burst = 1, warn_at = 2) ---
  var delRecovering: bool
  var delMax: int
  // The delivery that the last action told the caller to send at once, or 0.
  var delDeliveredId: int
  // A delivery was accepted although the cap was reached.
  var delOverCap: bool
  var delLastId: int
  var delUnconfirmedIds: List[int]
  var delUnconfirmedCount: int
  var delId0: int
  var delId1: int
  var delSentAt0: int
  var delSentAt1: int
  var delAtt0: int
  var delAtt1: int
  var delNow: int
  var delRedeliveredIds: List[int]
  var delWarnedIds: List[int]
  var delHasSnap: bool
  var delSnapLastId: int
  var delSnapCount: int
  var delSnapId0: int
  var delSnapId1: int
  // A tick sent a delivery although one with a lower id was overdue.
  var delSkippedLower: bool
  var delLastOutcome: str

  pure val DEL_MAX_UNCONFIRMED = 2
  pure val DEL_INTERVAL = 5
  pure val DEL_BURST = 1
  pure val DEL_WARN_AT = 2
  // Overdue at every time from 0 on, and before every real send time.
  pure val DEL_NEVER_SENT = -DEL_INTERVAL

  val delSnapIds: List[int] =
    if (delSnapCount == 0) []
    else if (delSnapCount == 1) [delSnapId0]
    else [delSnapId0, delSnapId1]

  action keepDelivery = all {
    delRecovering' = delRecovering,
    delMax' = delMax,
    delDeliveredId' = delDeliveredId,
    delOverCap' = delOverCap,
    delLastId' = delLastId,
    delUnconfirmedIds' = delUnconfirmedIds,
    delUnconfirmedCount' = delUnconfirmedCount,
    delId0' = delId0,
    delId1' = delId1,
    delSentAt0' = delSentAt0,
    delSentAt1' = delSentAt1,
    delAtt0' = delAtt0,
    delAtt1' = delAtt1,
    delNow' = delNow,
    delRedeliveredIds' = delRedeliveredIds,
    delWarnedIds' = delWarnedIds,
    delHasSnap' = delHasSnap,
    delSnapLastId' = delSnapLastId,
    delSnapCount' = delSnapCount,
    delSnapId0' = delSnapId0,
    delSnapId1' = delSnapId1,
    delSkippedLower' = delSkippedLower,
    delLastOutcome' = delLastOutcome,
  }

  action keepInFlightGet = all {
    inFlightGet' = inFlightGet,
    inFlightGetInc' = inFlightGetInc,
    inFlightGetFresh' = inFlightGetFresh,
    inFlightGetPresent' = inFlightGetPresent,
    inFlightGetRev' = inFlightGetRev,
    inFlightGetTag' = inFlightGetTag,
  }

  action invalidateInFlightGet = all {
    inFlightGet' = inFlightGet,
    inFlightGetInc' = inFlightGetInc,
    inFlightGetFresh' = false,
    inFlightGetPresent' = inFlightGetPresent,
    inFlightGetRev' = inFlightGetRev,
    inFlightGetTag' = inFlightGetTag,
  }

  action keepTimedOut = all {
    awaitingCompletion' = awaitingCompletion,
    timedOutKind' = timedOutKind,
    timedOutRev' = timedOutRev,
    timedOutTag' = timedOutTag,
    timedOutChecked' = timedOutChecked,
    postTimeoutCorrupted' = postTimeoutCorrupted,
    coordRegressed' = coordRegressed,
    deleteMetadataInvalid' = deleteMetadataInvalid,
  }

  action keepStore = all {
    storePresent' = storePresent,
    storeRev' = storeRev,
    storeTag' = storeTag,
  }

  action keepCoordinator = all {
    coordPresent' = coordPresent,
    coordRev' = coordRev,
    coordTag' = coordTag,
  }

  action keepPendingRequest = all {
    pendingKind' = pendingKind,
    pendingRev' = pendingRev,
    pendingTag' = pendingTag,
    pendingChecked' = pendingChecked,
  }

  action keepState = all {
    viaRegistry' = viaRegistry,
    incarnation' = incarnation,
    keepInFlightGet,
    keepStore,
    keepCoordinator,
    pendingWrite' = pendingWrite,
    pendingCommitted' = pendingCommitted,
    keepPendingRequest,
    pendingWoken' = pendingWoken,
    keepTimedOut,
    settlementRequired' = settlementRequired,
    staleAccepted' = staleAccepted,
    staleGetAccepted' = staleGetAccepted,
    unsafeRetryAccepted' = unsafeRetryAccepted,
    emittedChanges' = emittedChanges,
    lastChangeTag' = lastChangeTag,
    lastStateOutcome' = lastStateOutcome,
  }

  action init = all {
    lastAction' = Init,
    viaRegistry' = false,
    incarnation' = 1,
    inFlightGet' = false,
    inFlightGetInc' = 0,
    inFlightGetFresh' = false,
    inFlightGetPresent' = false,
    inFlightGetRev' = 0,
    inFlightGetTag' = "",
    storePresent' = false,
    storeRev' = 0,
    storeTag' = "",
    coordPresent' = false,
    coordRev' = 0,
    coordTag' = "",
    pendingWrite' = false,
    pendingCommitted' = false,
    pendingKind' = "",
    pendingRev' = 0,
    pendingTag' = "",
    pendingChecked' = true,
    pendingWoken' = false,
    awaitingCompletion' = false,
    timedOutKind' = "",
    timedOutRev' = 0,
    timedOutTag' = "",
    timedOutChecked' = true,
    settlementRequired' = false,
    staleAccepted' = false,
    staleGetAccepted' = false,
    unsafeRetryAccepted' = false,
    postTimeoutCorrupted' = false,
    coordRegressed' = false,
    deleteMetadataInvalid' = false,
    emittedChanges' = 0,
    lastChangeTag' = "",
    lastStateOutcome' = "init",
    delRecovering' = true,
    delMax' = DEL_MAX_UNCONFIRMED,
    delDeliveredId' = 0,
    delOverCap' = false,
    delLastId' = 0,
    delUnconfirmedIds' = [],
    delUnconfirmedCount' = 0,
    delId0' = 0,
    delId1' = 0,
    delSentAt0' = 0,
    delSentAt1' = 0,
    delAtt0' = 0,
    delAtt1' = 0,
    delNow' = 0,
    delRedeliveredIds' = [],
    delWarnedIds' = [],
    delHasSnap' = false,
    delSnapLastId' = 0,
    delSnapCount' = 0,
    delSnapId0' = 0,
    delSnapId1' = 0,
    delSkippedLower' = false,
    delLastOutcome' = "init",
  }

  // --- DurableStateCoordinator actions ---

  // Executes get_object; clears settlementRequired only when no write is pending
  // and any timed-out write has definitively completed/cancelled (not(awaitingCompletion)).
  action getState(registry: bool): bool = all {
    lastAction' = GetState({ registry: registry }),
    val getClearsBeforeCompletion = false
    val clearsFence = (not(pendingWrite)) and ((not(awaitingCompletion)) or getClearsBeforeCompletion)
    all {
      viaRegistry' = registry,
      incarnation' = incarnation,
      invalidateInFlightGet,
      keepStore,
      coordPresent' = storePresent,
      coordRev' = storeRev,
      coordTag' = storeTag,
      pendingWrite' = pendingWrite,
      pendingCommitted' = pendingCommitted,
      keepPendingRequest,
      pendingWoken' = pendingWoken,
      awaitingCompletion' = if (not(pendingWrite) and getClearsBeforeCompletion) false else awaitingCompletion,
      timedOutKind' = timedOutKind,
      timedOutRev' = timedOutRev,
      timedOutTag' = timedOutTag,
      timedOutChecked' = timedOutChecked,
      postTimeoutCorrupted' = postTimeoutCorrupted,
      coordRegressed' = coordRegressed,
      deleteMetadataInvalid' = deleteMetadataInvalid,
      settlementRequired' = if (clearsFence) false else settlementRequired,
      staleAccepted' = staleAccepted,
      staleGetAccepted' = staleGetAccepted,
      unsafeRetryAccepted' = unsafeRetryAccepted,
      emittedChanges' = emittedChanges,
      lastChangeTag' = lastChangeTag,
      lastStateOutcome' = if (storePresent) "loadedPresent"
                          else if (storeRev == 0) "loadedMissing"
                          else "loadedDeleted",
    },
    keepDelivery,
  }

  // Starts an async get_object call (begin_get), superseding any earlier active read.
  // If an older read is already in flight in the channel, keep it captured as stale so
  // finishGet can deliver that stale completion later.
  action startGet = all {
    lastAction' = StartGet,
    (not(inFlightGet)) or inFlightGetFresh,
    viaRegistry' = viaRegistry,
    incarnation' = incarnation,
    keepStore,
    keepCoordinator,
    pendingWrite' = pendingWrite,
    pendingCommitted' = pendingCommitted,
    keepPendingRequest,
    pendingWoken' = pendingWoken,
    keepTimedOut,
    settlementRequired' = settlementRequired,
    staleAccepted' = staleAccepted,
    staleGetAccepted' = staleGetAccepted,
    unsafeRetryAccepted' = unsafeRetryAccepted,
    emittedChanges' = emittedChanges,
    lastChangeTag' = lastChangeTag,
    lastStateOutcome' = "getPending",
    inFlightGet' = true,
    inFlightGetInc' = if (inFlightGet) inFlightGetInc else incarnation,
    inFlightGetFresh' = not(inFlightGet),
    inFlightGetPresent' = if (inFlightGet) inFlightGetPresent else storePresent,
    inFlightGetRev' = if (inFlightGet) inFlightGetRev else storeRev,
    inFlightGetTag' = if (inFlightGet) inFlightGetTag else storeTag,
    keepDelivery,
  }

  // Delivers the captured in-flight get_object result (on_get_result).
  // Only a completion matching both current incarnation and an unfenced active read may apply,
  // and it only clears settlementRequired once write completion has been established.
  action finishGet = all {
    lastAction' = FinishGet,
    inFlightGet,
    val genuinelyFresh = (inFlightGetInc == incarnation) and inFlightGetFresh
    val acceptGet = genuinelyFresh
    val readClearsBeforeCompletion = false
    val clearsFence = (not(pendingWrite)) and ((not(awaitingCompletion)) or readClearsBeforeCompletion)
    val loadedOutcome = if (inFlightGetPresent) "loadedPresent"
                        else if (inFlightGetRev == 0) "loadedMissing"
                        else "loadedDeleted"
    all {
      viaRegistry' = viaRegistry,
      incarnation' = incarnation,
      keepStore,
      pendingWrite' = pendingWrite,
      pendingCommitted' = pendingCommitted,
      keepPendingRequest,
      pendingWoken' = pendingWoken,
      inFlightGet' = false,
      inFlightGetInc' = 0,
      inFlightGetFresh' = false,
      inFlightGetPresent' = false,
      inFlightGetRev' = 0,
      inFlightGetTag' = "",
      awaitingCompletion' =
        if (acceptGet and not(pendingWrite) and readClearsBeforeCompletion) false else awaitingCompletion,
      timedOutKind' = timedOutKind,
      timedOutRev' = timedOutRev,
      timedOutTag' = timedOutTag,
      timedOutChecked' = timedOutChecked,
      postTimeoutCorrupted' = postTimeoutCorrupted,
      coordRegressed' = coordRegressed,
      deleteMetadataInvalid' = deleteMetadataInvalid,
      staleAccepted' = staleAccepted,
      unsafeRetryAccepted' = unsafeRetryAccepted,
      emittedChanges' = emittedChanges,
      lastChangeTag' = lastChangeTag,
      coordPresent' = if (acceptGet) inFlightGetPresent else coordPresent,
      coordRev' = if (acceptGet) inFlightGetRev else coordRev,
      coordTag' = if (acceptGet) inFlightGetTag else coordTag,
      settlementRequired' = if (acceptGet and clearsFence) false else settlementRequired,
      staleGetAccepted' = (staleGetAccepted or (acceptGet and not(genuinelyFresh))),
      lastStateOutcome' = if (acceptGet) loadedOutcome else "staleIgnored",
    },
    keepDelivery,
  }

  action startUpsert(registry: bool, rev: int, tag: str): bool = all {
    lastAction' = StartUpsert({ registry: registry, rev: rev, tag: tag }),
    not(pendingWrite),
    val blocked = settlementRequired
    val started = not(blocked) and rev == coordRev + 1
    val allowUnsafeRetry = false
    val accepted = started or (blocked and allowUnsafeRetry)
    all {
      viaRegistry' = registry,
      incarnation' = incarnation,
      inFlightGet' = inFlightGet,
      inFlightGetInc' = inFlightGetInc,
      inFlightGetFresh' = if (accepted) false else inFlightGetFresh,
      inFlightGetPresent' = inFlightGetPresent,
      inFlightGetRev' = inFlightGetRev,
      inFlightGetTag' = inFlightGetTag,
      keepStore,
      keepCoordinator,
      pendingWrite' = accepted,
      pendingCommitted' = false,
      pendingKind' = if (accepted) "upsert" else "",
      pendingRev' = if (accepted) rev else 0,
      pendingTag' = if (accepted) tag else "",
      pendingChecked' = true,
      pendingWoken' = false,
      keepTimedOut,
      settlementRequired' = blocked,
      staleAccepted' = staleAccepted,
      staleGetAccepted' = staleGetAccepted,
      unsafeRetryAccepted' = if (blocked) allowUnsafeRetry else unsafeRetryAccepted,
      emittedChanges' = emittedChanges,
      lastChangeTag' = lastChangeTag,
      lastStateOutcome' =
        if (accepted) "writePending"
        else if (blocked) "retryBlocked"
        else "conflict",
    },
    keepDelivery,
  }

  action startDelete(registry: bool, rev: int): bool = all {
    lastAction' = StartDelete({ registry: registry, rev: rev }),
    not(pendingWrite),
    val blocked = settlementRequired
    val started = not(blocked) and (rev == -1 or rev == coordRev + 1)
    all {
      viaRegistry' = registry,
      incarnation' = incarnation,
      inFlightGet' = inFlightGet,
      inFlightGetInc' = inFlightGetInc,
      inFlightGetFresh' = if (started) false else inFlightGetFresh,
      inFlightGetPresent' = inFlightGetPresent,
      inFlightGetRev' = inFlightGetRev,
      inFlightGetTag' = inFlightGetTag,
      keepStore,
      keepCoordinator,
      pendingWrite' = started,
      pendingCommitted' = false,
      pendingKind' = if (started) "delete" else "",
      pendingRev' = if (started) coordRev + 1 else 0,
      pendingTag' = if (started) coordTag else "",
      pendingChecked' = if (started) (rev != -1) else true,
      pendingWoken' = false,
      keepTimedOut,
      settlementRequired' = blocked,
      staleAccepted' = staleAccepted,
      staleGetAccepted' = staleGetAccepted,
      unsafeRetryAccepted' = if (blocked) false else unsafeRetryAccepted,
      emittedChanges' = emittedChanges,
      lastChangeTag' = lastChangeTag,
      lastStateOutcome' =
        if (started) "writePending"
        else if (blocked) "retryBlocked"
        else "conflict",
    },
    keepDelivery,
  }

  // Executes high-level unchecked delete (execute_delete / execute_delete_via_registry with None):
  // reads the current stored version first and performs a revision-checked CAS delete so both
  // tombstone revision and deleted record tag come from the version actually deleted.
  action executeUncheckedDelete(registry: bool): bool = all {
    lastAction' = ExecuteUncheckedDelete({ registry: registry }),
    not(pendingWrite),
    val blocked = settlementRequired
    val nextRev = storeRev + 1
    val useStaleRev = false
    val useStaleTag = false
    val nextCoordRev = if (useStaleRev) coordRev + 1 else nextRev
    val emittedTag = if (useStaleTag) coordTag else storeTag
    all {
      viaRegistry' = registry,
      incarnation' = incarnation,
      inFlightGet' = inFlightGet,
      inFlightGetInc' = inFlightGetInc,
      inFlightGetFresh' = if (blocked) inFlightGetFresh else false,
      inFlightGetPresent' = inFlightGetPresent,
      inFlightGetRev' = inFlightGetRev,
      inFlightGetTag' = inFlightGetTag,
      storePresent' = if (blocked) storePresent else false,
      storeRev' = if (blocked) storeRev else nextRev,
      storeTag' = if (blocked) storeTag else "",
      coordPresent' = if (blocked) coordPresent else false,
      coordRev' = if (blocked) coordRev else nextCoordRev,
      coordTag' = if (blocked) coordTag else "",
      pendingWrite' = false,
      pendingCommitted' = false,
      pendingKind' = "",
      pendingRev' = 0,
      pendingTag' = "",
      pendingChecked' = true,
      pendingWoken' = false,
      awaitingCompletion' = awaitingCompletion,
      timedOutKind' = timedOutKind,
      timedOutRev' = timedOutRev,
      timedOutTag' = timedOutTag,
      timedOutChecked' = timedOutChecked,
      postTimeoutCorrupted' = postTimeoutCorrupted,
      coordRegressed' = coordRegressed,
      deleteMetadataInvalid' =
        if (blocked) deleteMetadataInvalid
        else (deleteMetadataInvalid or (nextCoordRev != nextRev) or (emittedTag != storeTag)),
      settlementRequired' = blocked,
      staleAccepted' = staleAccepted,
      staleGetAccepted' = staleGetAccepted,
      unsafeRetryAccepted' = unsafeRetryAccepted,
      emittedChanges' = if (blocked) emittedChanges else emittedChanges + 1,
      lastChangeTag' = if (blocked) lastChangeTag else emittedTag,
      lastStateOutcome' = if (blocked) "retryBlocked" else "deleted",
    },
    keepDelivery,
  }

  // Waking a pending future signals readiness to poll again; it is never write success.
  action wakePendingWrite = all {
    lastAction' = WakePendingWrite,
    pendingWrite,
    not(pendingWoken),
    viaRegistry' = viaRegistry,
    incarnation' = incarnation,
    keepInFlightGet,
    keepStore,
    keepCoordinator,
    pendingWrite' = true,
    pendingCommitted' = pendingCommitted,
    keepPendingRequest,
    pendingWoken' = true,
    keepTimedOut,
    settlementRequired' = settlementRequired,
    staleAccepted' = staleAccepted,
    staleGetAccepted' = staleGetAccepted,
    unsafeRetryAccepted' = unsafeRetryAccepted,
    emittedChanges' = emittedChanges,
    lastChangeTag' = lastChangeTag,
    lastStateOutcome' = "wokenStillPending",
    keepDelivery,
  }

  // Competing writer commits directly to the store while our write is pending or idle.
  action externalUpsert(tag: str): bool = all {
    lastAction' = ExternalUpsert({ tag: tag }),
    viaRegistry' = viaRegistry,
    incarnation' = incarnation,
    keepInFlightGet,
    storePresent' = true,
    storeRev' = storeRev + 1,
    storeTag' = tag,
    keepCoordinator,
    pendingWrite' = pendingWrite,
    pendingCommitted' = pendingCommitted,
    keepPendingRequest,
    pendingWoken' = pendingWoken,
    keepTimedOut,
    settlementRequired' = settlementRequired,
    staleAccepted' = staleAccepted,
    staleGetAccepted' = staleGetAccepted,
    unsafeRetryAccepted' = unsafeRetryAccepted,
    emittedChanges' = emittedChanges,
    lastChangeTag' = lastChangeTag,
    lastStateOutcome' = "externalUpsert",
    keepDelivery,
  }

  // Store commits the pending checked write before the completion callback reaches the coordinator.
  action commitPendingWrite = all {
    lastAction' = CommitPendingWrite,
    pendingWrite,
    not(pendingCommitted),
    pendingChecked,
    pendingRev == storeRev + 1,
    viaRegistry' = viaRegistry,
    incarnation' = incarnation,
    keepInFlightGet,
    storePresent' = (pendingKind == "upsert"),
    storeRev' = storeRev + 1,
    storeTag' = if (pendingKind == "upsert") pendingTag else "",
    keepCoordinator,
    pendingWrite' = true,
    pendingCommitted' = true,
    keepPendingRequest,
    pendingWoken' = pendingWoken,
    keepTimedOut,
    settlementRequired' = settlementRequired,
    staleAccepted' = staleAccepted,
    staleGetAccepted' = staleGetAccepted,
    unsafeRetryAccepted' = unsafeRetryAccepted,
    emittedChanges' = emittedChanges,
    lastChangeTag' = lastChangeTag,
    lastStateOutcome' = "writeCommitted",
    keepDelivery,
  }

  // Delivers the completion callback for pendingWrite (committing first if not already committed).
  // Preserves any newer revision/state already observed via begin_get/on_get_result.
  action finishPendingWrite = all {
    lastAction' = FinishPendingWrite,
    pendingWrite,
    val alreadyCommitted = pendingCommitted
    val revMatches = (pendingRev == storeRev + 1)
    val uncheckedRuns = (not(alreadyCommitted)) and not(pendingChecked)
    val writeAccepted = alreadyCommitted or revMatches
    val storeMutates = (not(alreadyCommitted)) and (revMatches or uncheckedRuns)
    val preserveNewer = writeAccepted and (coordRev > pendingRev)
    val allowRegression = false
    val keepCoord = (not(writeAccepted)) or (preserveNewer and not(allowRegression))
    val nextPresent = (pendingKind == "upsert")
    val nextTag = if (pendingKind == "upsert") pendingTag else ""
    val nextStoreRev = if (storeMutates) (storeRev + 1) else storeRev
    val nextCoordRev = if (keepCoord) coordRev else pendingRev
    all {
      viaRegistry' = viaRegistry,
      incarnation' = incarnation,
      invalidateInFlightGet,
      pendingWrite' = false,
      pendingCommitted' = false,
      pendingKind' = "",
      pendingRev' = 0,
      pendingTag' = "",
      pendingChecked' = true,
      pendingWoken' = false,
      awaitingCompletion' = awaitingCompletion,
      timedOutKind' = timedOutKind,
      timedOutRev' = timedOutRev,
      timedOutTag' = timedOutTag,
      timedOutChecked' = timedOutChecked,
      postTimeoutCorrupted' = postTimeoutCorrupted,
      coordRegressed' = (coordRegressed or (preserveNewer and allowRegression) or (nextCoordRev > nextStoreRev)),
      deleteMetadataInvalid' = deleteMetadataInvalid,
      settlementRequired' = if (uncheckedRuns and not(revMatches)) true else settlementRequired,
      staleAccepted' = staleAccepted,
      staleGetAccepted' = staleGetAccepted,
      unsafeRetryAccepted' = unsafeRetryAccepted,
      storePresent' = if (storeMutates) nextPresent else storePresent,
      storeRev' = nextStoreRev,
      storeTag' = if (storeMutates) nextTag else storeTag,
      coordPresent' = if (keepCoord) coordPresent else nextPresent,
      coordRev' = nextCoordRev,
      coordTag' = if (keepCoord) coordTag else nextTag,
      emittedChanges' = if (writeAccepted) emittedChanges + 1 else emittedChanges,
      lastChangeTag' = if (writeAccepted) pendingTag else lastChangeTag,
      lastStateOutcome' =
        if (writeAccepted) (if (pendingKind == "upsert") "upserted" else "deleted")
        else if (uncheckedRuns) "storeFailed"
        else "conflict",
    },
    keepDelivery,
  }

  // Times out a pending write; dropping the polled future does NOT cancel the remote write,
  // which remains outstanding until settleTimedOutWrite establishes completion/cancellation.
  action timeoutPendingWrite = all {
    lastAction' = TimeoutPendingWrite,
    pendingWrite,
    viaRegistry' = viaRegistry,
    incarnation' = incarnation,
    invalidateInFlightGet,
    keepStore,
    keepCoordinator,
    pendingWrite' = false,
    pendingCommitted' = false,
    pendingKind' = "",
    pendingRev' = 0,
    pendingTag' = "",
    pendingChecked' = true,
    pendingWoken' = false,
    awaitingCompletion' = true,
    timedOutKind' = if (pendingCommitted) "" else pendingKind,
    timedOutRev' = if (pendingCommitted) 0 else pendingRev,
    timedOutTag' = if (pendingCommitted) "" else pendingTag,
    timedOutChecked' = if (pendingCommitted) true else pendingChecked,
    postTimeoutCorrupted' = postTimeoutCorrupted,
    coordRegressed' = coordRegressed,
    deleteMetadataInvalid' = deleteMetadataInvalid,
    settlementRequired' = true,
    staleAccepted' = staleAccepted,
    staleGetAccepted' = staleGetAccepted,
    unsafeRetryAccepted' = unsafeRetryAccepted,
    emittedChanges' = emittedChanges,
    lastChangeTag' = lastChangeTag,
    lastStateOutcome' = "timeoutUncertain",
    keepDelivery,
  }

  // Remote timed-out write definitively finishes (committing or rolling back / cancelled)
  // and establishes completion/barrier; any earlier in-flight read is invalidated and a fresh
  // reconciling read is still required before new writes may start.
  action settleTimedOutWrite(commit: bool): bool = all {
    lastAction' = SettleTimedOutWrite({ commit: commit }),
    awaitingCompletion or (timedOutKind != ""),
    val willApply = commit and (timedOutKind != "") and ((not(timedOutChecked)) or (timedOutRev == storeRev + 1))
    val corrupted = willApply and not(settlementRequired)
    all {
      viaRegistry' = viaRegistry,
      incarnation' = incarnation,
      invalidateInFlightGet,
      storePresent' = if (willApply) (timedOutKind == "upsert") else storePresent,
      storeRev' = if (willApply) storeRev + 1 else storeRev,
      storeTag' = if (willApply) (if (timedOutKind == "upsert") timedOutTag else "") else storeTag,
      keepCoordinator,
      pendingWrite' = pendingWrite,
      pendingCommitted' = pendingCommitted,
      keepPendingRequest,
      pendingWoken' = pendingWoken,
      awaitingCompletion' = false,
      timedOutKind' = "",
      timedOutRev' = 0,
      timedOutTag' = "",
      timedOutChecked' = true,
      postTimeoutCorrupted' = (postTimeoutCorrupted or corrupted),
      coordRegressed' = coordRegressed,
      deleteMetadataInvalid' = deleteMetadataInvalid,
      settlementRequired' = if (awaitingCompletion) true else settlementRequired,
      staleAccepted' = staleAccepted,
      staleGetAccepted' = staleGetAccepted,
      unsafeRetryAccepted' = unsafeRetryAccepted,
      emittedChanges' = emittedChanges,
      lastChangeTag' = lastChangeTag,
      lastStateOutcome' = "writeSettled",
    },
    keepDelivery,
  }

  action restartIncarnation = all {
    lastAction' = RestartIncarnation,
    val hadPending = pendingWrite
    all {
      viaRegistry' = viaRegistry,
      incarnation' = incarnation + 1,
      invalidateInFlightGet,
      keepStore,
      keepCoordinator,
      pendingWrite' = false,
      pendingCommitted' = false,
      pendingKind' = "",
      pendingRev' = 0,
      pendingTag' = "",
      pendingChecked' = true,
      pendingWoken' = false,
      awaitingCompletion' = (awaitingCompletion or hadPending),
      timedOutKind' = if (hadPending and not(pendingCommitted)) pendingKind else timedOutKind,
      timedOutRev' = if (hadPending and not(pendingCommitted)) pendingRev else timedOutRev,
      timedOutTag' = if (hadPending and not(pendingCommitted)) pendingTag else timedOutTag,
      timedOutChecked' = if (hadPending and not(pendingCommitted)) pendingChecked else timedOutChecked,
      postTimeoutCorrupted' = postTimeoutCorrupted,
      coordRegressed' = coordRegressed,
      deleteMetadataInvalid' = deleteMetadataInvalid,
      settlementRequired' = (settlementRequired or hadPending),
      staleAccepted' = staleAccepted,
      staleGetAccepted' = staleGetAccepted,
      unsafeRetryAccepted' = unsafeRetryAccepted,
      emittedChanges' = emittedChanges,
      lastChangeTag' = lastChangeTag,
      lastStateOutcome' = "restarted",
    },
    keepDelivery,
  }

  action lateReplyOldIncarnation = all {
    lastAction' = LateReplyOldIncarnation,
    incarnation > 1,
    viaRegistry' = viaRegistry,
    incarnation' = incarnation,
    keepInFlightGet,
    keepStore,
    keepCoordinator,
    pendingWrite' = pendingWrite,
    pendingCommitted' = pendingCommitted,
    keepPendingRequest,
    pendingWoken' = pendingWoken,
    keepTimedOut,
    settlementRequired' = settlementRequired,
    staleAccepted' = false,
    staleGetAccepted' = staleGetAccepted,
    unsafeRetryAccepted' = unsafeRetryAccepted,
    emittedChanges' = emittedChanges,
    lastChangeTag' = lastChangeTag,
    lastStateOutcome' = "staleIgnored",
    keepDelivery,
  }

  // --- AtLeastOnceDelivery actions ---

  action deliverMsg = all {
    lastAction' = DeliverMsg,
    keepState,
    val atCap = delUnconfirmedCount >= delMax
    val nextId = delLastId + 1
    val sends = not(delRecovering)
    val sentAt = if (sends) delNow else DEL_NEVER_SENT
    val sentTimes = if (sends) 1 else 0
    val rep0 = delUnconfirmedCount >= 1 and delId0 == nextId
    val rep1 = delUnconfirmedCount >= 2 and delId1 == nextId
    val replaces = rep0 or rep1
    val insertBefore0 = not(replaces) and delUnconfirmedCount == 1 and nextId < delId0
    all {
      delRecovering' = delRecovering,
      delMax' = delMax,
      delDeliveredId' = if (sends and not(atCap)) nextId else 0,
      delOverCap' = (delOverCap or (not(atCap) and delUnconfirmedCount >= delMax)),
      delNow' = delNow,
      delRedeliveredIds' = [],
      delWarnedIds' = [],
      delHasSnap' = delHasSnap,
      delSnapLastId' = delSnapLastId,
      delSnapCount' = delSnapCount,
      delSnapId0' = delSnapId0,
      delSnapId1' = delSnapId1,
      delSkippedLower' = delSkippedLower,
      delLastId' = if (atCap) delLastId else nextId,
      delUnconfirmedCount' = if (atCap or replaces) delUnconfirmedCount else delUnconfirmedCount + 1,
      delId0' =
        if (atCap or replaces) delId0
        else if (delUnconfirmedCount == 0 or insertBefore0) nextId
        else delId0,
      delId1' =
        if (atCap or replaces) delId1
        else if (insertBefore0) delId0
        else if (delUnconfirmedCount == 1) nextId
        else delId1,
      delSentAt0' =
        if (atCap) delSentAt0
        else if (rep0 or delUnconfirmedCount == 0 or insertBefore0) sentAt
        else delSentAt0,
      delSentAt1' =
        if (atCap) delSentAt1
        else if (insertBefore0) delSentAt0
        else if (rep1 or delUnconfirmedCount == 1) sentAt
        else delSentAt1,
      delAtt0' =
        if (atCap) delAtt0
        else if (rep0 or delUnconfirmedCount == 0 or insertBefore0) sentTimes
        else delAtt0,
      delAtt1' =
        if (atCap) delAtt1
        else if (insertBefore0) delAtt0
        else if (rep1 or delUnconfirmedCount == 1) sentTimes
        else delAtt1,
      delUnconfirmedIds' =
        if (atCap or replaces) delUnconfirmedIds
        else if (delUnconfirmedCount == 0) [nextId]
        else if (insertBefore0) [nextId, delId0]
        else if (delUnconfirmedCount == 1) [delId0, nextId]
        else [delId0, delId1, nextId],
      delLastOutcome' = if (atCap) "capExceeded" else if (sends) "delivered" else "recorded",
    },
  }

  action confirmMsg(id: int): bool = all {
    lastAction' = ConfirmMsg({ id: id }),
    keepState,
    val match0 = delUnconfirmedCount >= 1 and id == delId0
    val match1 = delUnconfirmedCount >= 2 and id == delId1
    val confirmed = match0 or match1
    val shift1 = match0 and delUnconfirmedCount >= 2
    all {
      delRecovering' = delRecovering,
      delMax' = delMax,
      delDeliveredId' = 0,
      delOverCap' = delOverCap,
      delLastId' = delLastId,
      delNow' = delNow,
      delRedeliveredIds' = [],
      delWarnedIds' = [],
      delHasSnap' = delHasSnap,
      delSnapLastId' = delSnapLastId,
      delSnapCount' = delSnapCount,
      delSnapId0' = delSnapId0,
      delSnapId1' = delSnapId1,
      delSkippedLower' = delSkippedLower,
      delUnconfirmedCount' = if (confirmed) delUnconfirmedCount - 1 else delUnconfirmedCount,
      delId0' = if (shift1) delId1 else if (match0) 0 else delId0,
      delId1' = if (confirmed) 0 else delId1,
      delSentAt0' = if (shift1) delSentAt1 else if (match0) 0 else delSentAt0,
      delSentAt1' = if (confirmed) 0 else delSentAt1,
      delAtt0' = if (shift1) delAtt1 else if (match0) 0 else delAtt0,
      delAtt1' = if (confirmed) 0 else delAtt1,
      delUnconfirmedIds' =
        if (shift1) [delId1]
        else if (match0) []
        else if (match1) [delId0]
        else delUnconfirmedIds,
      delLastOutcome' = if (confirmed) "confirmed" else "confirmIgnored",
    },
  }

  // Moves the time to nextNow and sends at most DEL_BURST overdue entry, the one with the lowest id.
  // A delivery warns when it has already been sent DEL_WARN_AT times.
  action redeliver(nextNow: int, sent: str, idle: str): bool = all {
    keepState,
    val has0 = delUnconfirmedCount >= 1
    val has1 = delUnconfirmedCount >= 2
    val o0 = has0 and (delSentAt0 + DEL_INTERVAL <= nextNow)
    val o1 = has1 and (delSentAt1 + DEL_INTERVAL <= nextNow)
    val pickedSlot =
      if (o0) 0
      else if (o1) 1
      else -1
    val picked =
      if (pickedSlot == 0) delId0
      else if (pickedSlot == 1) delId1
      else 0
    val skippedLower = o0 and pickedSlot == 1
    val pick0 = pickedSlot == 0
    val pick1 = pickedSlot == 1
    val sentBefore = if (pick0) delAtt0 else delAtt1
    all {
      delMax' = delMax,
      delDeliveredId' = 0,
      delOverCap' = delOverCap,
      delLastId' = delLastId,
      delUnconfirmedIds' = delUnconfirmedIds,
      delUnconfirmedCount' = delUnconfirmedCount,
      delId0' = delId0,
      delId1' = delId1,
      delNow' = nextNow,
      delHasSnap' = delHasSnap,
      delSnapLastId' = delSnapLastId,
      delSnapCount' = delSnapCount,
      delSnapId0' = delSnapId0,
      delSnapId1' = delSnapId1,
      delSkippedLower' = (delSkippedLower or skippedLower),
      delSentAt0' = if (pick0) nextNow else delSentAt0,
      delSentAt1' = if (pick1) nextNow else delSentAt1,
      delAtt0' = if (pick0) delAtt0 + 1 else delAtt0,
      delAtt1' = if (pick1) delAtt1 + 1 else delAtt1,
      delRedeliveredIds' = if (pickedSlot == -1) [] else [picked],
      delWarnedIds' = if (pickedSlot != -1 and sentBefore == DEL_WARN_AT) [picked] else [],
      delLastOutcome' = if (pickedSlot == -1) idle else sent,
    },
  }

  action redeliverTick(delta: int): bool = all {
    lastAction' = RedeliverTick({ delta: delta }),
    delRecovering' = delRecovering,
    redeliver(delNow + delta, "redelivered", "tickIdle"),
  }

  // The replay has ended: sends the first unconfirmed deliveries without waiting for a tick.
  action completeRecovery = all {
    lastAction' = CompleteRecovery,
    delRecovering,
    delRecovering' = false,
    redeliver(delNow, "recoverySent", "recoveryIdle"),
  }

  action saveDeliverySnapshot = all {
    lastAction' = SaveDeliverySnapshot,
    keepState,
    delRecovering' = delRecovering,
    delMax' = delMax,
    delDeliveredId' = 0,
    delOverCap' = delOverCap,
    delLastId' = delLastId,
    delUnconfirmedIds' = delUnconfirmedIds,
    delUnconfirmedCount' = delUnconfirmedCount,
    delId0' = delId0,
    delId1' = delId1,
    delSentAt0' = delSentAt0,
    delSentAt1' = delSentAt1,
    delAtt0' = delAtt0,
    delAtt1' = delAtt1,
    delNow' = delNow,
    delRedeliveredIds' = [],
    delWarnedIds' = [],
    delHasSnap' = true,
    delSnapLastId' = delLastId,
    delSnapCount' = delUnconfirmedCount,
    delSnapId0' = delId0,
    delSnapId1' = delId1,
    delSkippedLower' = delSkippedLower,
    delLastOutcome' = "snapshotSaved",
  }

  // Starts a new sender with the cap max and gives it the saved snapshot, even one above the cap.
  action restoreDeliverySnapshot(max: int): bool = all {
    lastAction' = RestoreDeliverySnapshot({ max: max }),
    delHasSnap,
    keepState,
    delRecovering' = true,
    delMax' = max,
    delDeliveredId' = 0,
    delOverCap' = delOverCap,
    delLastId' = delSnapLastId,
    delUnconfirmedIds' = delSnapIds,
    delUnconfirmedCount' = delSnapCount,
    delId0' = delSnapId0,
    delId1' = delSnapId1,
    delSentAt0' = if (delSnapCount >= 1) DEL_NEVER_SENT else 0,
    delSentAt1' = if (delSnapCount >= 2) DEL_NEVER_SENT else 0,
    delAtt0' = 0,
    delAtt1' = 0,
    delNow' = delNow,
    delRedeliveredIds' = [],
    delWarnedIds' = [],
    delHasSnap' = true,
    delSnapLastId' = delSnapLastId,
    delSnapCount' = delSnapCount,
    delSnapId0' = delSnapId0,
    delSnapId1' = delSnapId1,
    delSkippedLower' = delSkippedLower,
    delLastOutcome' = "snapshotRestored",
  }

  // Restores an arbitrary snapshot as Pekko does (`AtLeastOnceDelivery.scala:371-377`), accepting
  // id 0, ids above lastId, more entries than lastId, and duplicate ids (keeping the last one).
  action restoreRawDeliverySnapshot(lastId: int, id0: int, id1: int, max: int): bool = all {
    lastAction' = RestoreRawDeliverySnapshot({ lastId: lastId, id0: id0, id1: id1, max: max }),
    keepState,
    val dedup = id0 == id1
    val lo = if (id0 <= id1) id0 else id1
    val hi = if (id0 <= id1) id1 else id0
    val cnt = if (dedup) 1 else 2
    all {
      delRecovering' = true,
      delMax' = max,
      delDeliveredId' = 0,
      delOverCap' = delOverCap,
      delLastId' = lastId,
      delUnconfirmedIds' = if (dedup) [lo] else [lo, hi],
      delUnconfirmedCount' = cnt,
      delId0' = lo,
      delId1' = if (dedup) 0 else hi,
      delSentAt0' = DEL_NEVER_SENT,
      delSentAt1' = if (dedup) 0 else DEL_NEVER_SENT,
      delAtt0' = 0,
      delAtt1' = 0,
      delNow' = delNow,
      delRedeliveredIds' = [],
      delWarnedIds' = [],
      delHasSnap' = delHasSnap,
      delSnapLastId' = delSnapLastId,
      delSnapCount' = delSnapCount,
      delSnapId0' = delSnapId0,
      delSnapId1' = delSnapId1,
      delSkippedLower' = delSkippedLower,
      delLastOutcome' = "snapshotRestored",
    },
  }

  // Starts again without a snapshot: the replay issues the same ids again.
  action restartDelivery = all {
    lastAction' = RestartDelivery,
    keepState,
    delRecovering' = true,
    delMax' = delMax,
    delDeliveredId' = 0,
    delOverCap' = delOverCap,
    delLastId' = 0,
    delUnconfirmedIds' = [],
    delUnconfirmedCount' = 0,
    delId0' = 0,
    delId1' = 0,
    delSentAt0' = 0,
    delSentAt1' = 0,
    delAtt0' = 0,
    delAtt1' = 0,
    delNow' = delNow,
    delRedeliveredIds' = [],
    delWarnedIds' = [],
    delHasSnap' = delHasSnap,
    delSnapLastId' = delSnapLastId,
    delSnapCount' = delSnapCount,
    delSnapId0' = delSnapId0,
    delSnapId1' = delSnapId1,
    delSkippedLower' = delSkippedLower,
    delLastOutcome' = "restarted",
  }

  action step = any {
    all { (not(pendingWrite)) or pendingCommitted, getState(false) },
    startGet,
    finishGet,
    { nondet useBlue = Set(false, true).oneOf(); startUpsert(useBlue, if (useBlue) 2 else 1, if (useBlue) "blue" else "red") },
    { nondet unchecked = Set(false, true).oneOf(); startDelete(unchecked, if (unchecked) -1 else 2) },
    executeUncheckedDelete(false),
    wakePendingWrite,
    externalUpsert("ext"),
    commitPendingWrite,
    finishPendingWrite,
    timeoutPendingWrite,
    { nondet commit = Set(false, true).oneOf(); all { (not(commit)) or (timedOutKind != ""), settleTimedOutWrite(commit) } },
    all { incarnation < 3, restartIncarnation },
    lateReplyOldIncarnation,
    deliverMsg,
    { nondet id = Set(0, 1, 2).oneOf(); confirmMsg(id) },
    { nondet delta = Set(1, 5).oneOf(); redeliverTick(delta) },
    completeRecovery,
    restartDelivery,
    saveDeliverySnapshot,
    { nondet max = Set(1, 2).oneOf(); restoreDeliverySnapshot(max) },
    { nondet lastId = Set(0, 1).oneOf(); restoreRawDeliverySnapshot(lastId, 0, 2, 2) },
  }

  // --- Safety invariants ---
  val lateResultNeverMutates = not(staleAccepted)
  val staleGetNeverAccepted = not(staleGetAccepted)
  val wakeIsNotSuccess = pendingWoken implies (pendingWrite and lastStateOutcome != "upserted" and lastStateOutcome != "deleted")
  val noUnsafeRetryBeforeSettlement = not(unsafeRetryAccepted)
  val noPostTimeoutCorruption = not(postTimeoutCorrupted)
  val coordNeverRegresses = not(coordRegressed)
  val deleteEmitsActualMetadata = not(deleteMetadataInvalid)
  val missingIsZeroAndTombstoneRetainsRev =
    ((lastStateOutcome == "loadedMissing") implies (coordRev == 0 and not(coordPresent)))
    and ((lastStateOutcome == "loadedDeleted") implies (coordRev > 0 and not(coordPresent)))
    and (storePresent implies (storeRev > 0))
  val committedRevMatchesStore =
    (lastStateOutcome == "upserted" or lastStateOutcome == "deleted") implies (coordRev > 0)
  // A restored snapshot may hold more than a lowered cap or entries with ids outside 1..=lastId,
  // but deliver never goes over the cap and the count always equals the table length.
  val deliveryWindowInvariant =
    not(delOverCap)
    and (delMax == DEL_MAX_UNCONFIRMED implies delUnconfirmedCount <= delMax)
    and delUnconfirmedCount == delUnconfirmedIds.length()
  val lowestOverdueIdFirst = not(delSkippedLower)
  val deliverOnlyRecordsDuringRecovery = delRecovering implies delDeliveredId == 0
  val nothingOverdue =
    not(delUnconfirmedCount >= 1 and delSentAt0 + DEL_INTERVAL <= delNow)
    and not(delUnconfirmedCount >= 2 and delSentAt1 + DEL_INTERVAL <= delNow)
  val tickSendsOverdue = (delLastOutcome == "tickIdle") implies nothingOverdue
  // When the end of the recovery sends nothing, no delivery waits for its first send, and none that
  // a tick sent during the recovery is overdue again.
  val recoveryEndSendsAtOnce =
    (delLastOutcome == "recoveryIdle") implies
      (nothingOverdue
        and (delUnconfirmedCount >= 1 implies delAtt0 > 0)
        and (delUnconfirmedCount >= 2 implies delAtt1 > 0))
  val invariant =
    lateResultNeverMutates
    and staleGetNeverAccepted
    and wakeIsNotSuccess
    and noUnsafeRetryBeforeSettlement
    and noPostTimeoutCorruption
    and coordNeverRegresses
    and deleteEmitsActualMetadata
    and missingIsZeroAndTombstoneRetainsRev
    and committedRevMatchesStore
    and deliveryWindowInvariant
    and lowestOverdueIdFirst
    and deliverOnlyRecordsDuringRecovery
    and tickSendsOverdue
    and recoveryEndSendsAtOnce

  // --- Deterministic test runs that the Rust MBT replays ---

  run directLifecycleAndDeleteTest =
    init
      .then(getState(false)).expect(invariant and lastStateOutcome == "loadedMissing" and coordRev == 0)
      .then(startUpsert(false, 1, "red"))
      .then(wakePendingWrite).expect(invariant and pendingWrite and pendingWoken and lastStateOutcome == "wokenStillPending")
      .then(finishPendingWrite).expect(invariant and lastStateOutcome == "upserted" and coordRev == 1 and emittedChanges == 1 and lastChangeTag == "red")
      .then(startDelete(false, 1)).expect(invariant and lastStateOutcome == "conflict" and coordRev == 1 and emittedChanges == 1)
      .then(startDelete(false, 2))
      .then(finishPendingWrite).expect(invariant and lastStateOutcome == "deleted" and coordRev == 2 and not(coordPresent) and emittedChanges == 2 and lastChangeTag == "red")
      .then(getState(false)).expect(invariant and lastStateOutcome == "loadedDeleted" and coordRev == 2 and not(coordPresent))

  run wakeBeforeFinishTest =
    init
      .then(startUpsert(false, 1, "red"))
      .then(wakePendingWrite).expect(invariant and pendingWrite and pendingWoken and lastStateOutcome == "wokenStillPending")

  run registryConflictAndTombstoneTest =
    init
      .then(startUpsert(true, 1, "alpha"))
      .then(finishPendingWrite).expect(invariant and coordRev == 1 and lastChangeTag == "alpha")
      .then(startUpsert(true, 2, "beta"))
      .then(externalUpsert("gamma"))
      .then(finishPendingWrite).expect(invariant and lastStateOutcome == "conflict" and coordRev == 1 and storeRev == 2 and emittedChanges == 1)
      .then(getState(true)).expect(invariant and lastStateOutcome == "loadedPresent" and coordRev == 2 and coordTag == "gamma")
      .then(executeUncheckedDelete(true)).expect(invariant and lastStateOutcome == "deleted" and coordRev == 3 and not(coordPresent) and emittedChanges == 2 and lastChangeTag == "gamma")

  run staleUncheckedDeleteStepTest =
    init
      .then(externalUpsert("writer-a"))
      .then(executeUncheckedDelete(false)).expect(invariant and lastStateOutcome == "deleted" and storeRev == 2 and coordRev == 2 and lastChangeTag == "writer-a")

  run staleUncheckedDeleteReconcilesTest =
    init
      .then(externalUpsert("writer-a")).expect(invariant and storeRev == 1 and coordRev == 0)
      .then(executeUncheckedDelete(false)).expect(invariant and lastStateOutcome == "deleted" and storeRev == 2 and coordRev == 2 and not(coordPresent) and emittedChanges == 1 and lastChangeTag == "writer-a")
      .then(startUpsert(false, 3, "writer-b"))
      .then(finishPendingWrite).expect(invariant and lastStateOutcome == "upserted" and storeRev == 3 and coordRev == 3 and coordPresent and emittedChanges == 2 and lastChangeTag == "writer-b")
      .then(externalUpsert("writer-c")).expect(invariant and storeRev == 4 and coordRev == 3 and coordTag == "writer-b")
      .then(executeUncheckedDelete(true)).expect(invariant and lastStateOutcome == "deleted" and storeRev == 5 and coordRev == 5 and not(coordPresent) and emittedChanges == 3 and lastChangeTag == "writer-c")

  run timeoutSettlementAndLateReplyTest =
    init
      .then(startUpsert(false, 1, "red"))
      .then(timeoutPendingWrite).expect(invariant and awaitingCompletion and settlementRequired and coordRev == 0 and storeRev == 0)
      .then(startUpsert(false, 1, "retry")).expect(invariant and lastStateOutcome == "retryBlocked" and settlementRequired and not(pendingWrite))
      .then(restartIncarnation).expect(invariant and incarnation == 2 and awaitingCompletion and settlementRequired)
      .then(lateReplyOldIncarnation).expect(invariant and not(staleAccepted) and coordRev == 0 and lastStateOutcome == "staleIgnored")
      .then(getState(true)).expect(invariant and awaitingCompletion and settlementRequired and coordRev == 0)
      .then(settleTimedOutWrite(true)).expect(invariant and not(awaitingCompletion) and settlementRequired and storeRev == 1 and storeTag == "red")
      .then(getState(true)).expect(invariant and not(settlementRequired) and coordRev == 1 and coordTag == "red")
      .then(startUpsert(true, 2, "blue"))
      .then(finishPendingWrite).expect(invariant and coordRev == 2 and emittedChanges == 1 and lastChangeTag == "blue")

  run timeoutReadClearsFenceStepTest =
    init
      .then(startUpsert(false, 1, "red"))
      .then(finishPendingWrite)
      .then(startDelete(false, -1))
      .then(timeoutPendingWrite)
      .then(getState(false))
      .then(startUpsert(false, 2, "blue"))
      .then(settleTimedOutWrite(true)).expect(invariant and not(postTimeoutCorrupted) and settlementRequired)

  run timeoutDeleteOutlivesReadTest =
    init
      .then(startUpsert(false, 1, "red"))
      .then(finishPendingWrite).expect(invariant and coordRev == 1 and storeRev == 1)
      .then(startDelete(false, -1))
      .then(timeoutPendingWrite).expect(invariant and awaitingCompletion and settlementRequired and storePresent and storeRev == 1)
      .then(getState(false)).expect(invariant and awaitingCompletion and settlementRequired and coordPresent and coordRev == 1)
      .then(startUpsert(false, 2, "blue")).expect(invariant and lastStateOutcome == "retryBlocked" and settlementRequired and not(pendingWrite))
      .then(settleTimedOutWrite(true)).expect(invariant and not(awaitingCompletion) and settlementRequired and not(storePresent) and storeRev == 2)
      .then(startUpsert(false, 2, "blue")).expect(invariant and lastStateOutcome == "retryBlocked" and settlementRequired and not(pendingWrite))
      .then(getState(false)).expect(invariant and not(settlementRequired) and not(coordPresent) and coordRev == 2 and lastStateOutcome == "loadedDeleted")
      .then(startUpsert(false, 3, "blue"))
      .then(finishPendingWrite).expect(invariant and coordRev == 3 and storeRev == 3 and coordPresent and lastChangeTag == "blue")

  run lateWriteCallbackStepTest =
    init
      .then(startUpsert(false, 1, "red"))
      .then(commitPendingWrite)
      .then(externalUpsert("ext"))
      .then(startGet)
      .then(finishGet)
      .then(finishPendingWrite).expect(invariant and not(coordRegressed) and coordRev == 2 and coordTag == "ext")

  run lateWriteCallbackPreservesNewerStateTest =
    init
      .then(startUpsert(false, 1, "red"))
      .then(commitPendingWrite).expect(invariant and pendingWrite and pendingCommitted and storeRev == 1 and coordRev == 0)
      .then(externalUpsert("ext")).expect(invariant and storeRev == 2 and storeTag == "ext")
      .then(startGet)
      .then(finishGet).expect(invariant and coordRev == 2 and coordTag == "ext" and pendingWrite)
      .then(finishPendingWrite).expect(invariant and not(pendingWrite) and coordRev == 2 and coordTag == "ext" and lastStateOutcome == "upserted" and lastChangeTag == "red")
      .then(startUpsert(false, 3, "blue"))
      .then(finishPendingWrite).expect(invariant and coordRev == 3 and storeRev == 3 and coordTag == "blue" and lastChangeTag == "blue")

  run staleGetAfterWriteTest =
    init
      .then(startGet)
      .then(startUpsert(false, 1, "red"))
      .then(finishPendingWrite)
      .then(finishGet).expect(invariant and not(staleGetAccepted) and coordRev == 1 and coordTag == "red" and lastStateOutcome == "staleIgnored")

  run staleGetFencingTest =
    init
      .then(startGet).expect(invariant and inFlightGet and lastStateOutcome == "getPending")
      .then(startUpsert(false, 1, "red"))
      .then(finishPendingWrite).expect(invariant and coordRev == 1 and coordTag == "red")
      .then(finishGet).expect(invariant and not(staleGetAccepted) and coordRev == 1 and coordTag == "red" and lastStateOutcome == "staleIgnored")
      .then(startGet).expect(invariant and inFlightGet and lastStateOutcome == "getPending")
      .then(startUpsert(false, 2, "blue"))
      .then(timeoutPendingWrite).expect(invariant and awaitingCompletion and settlementRequired and coordRev == 1 and storeRev == 1)
      .then(finishGet).expect(invariant and not(staleGetAccepted) and awaitingCompletion and settlementRequired and coordRev == 1 and lastStateOutcome == "staleIgnored")
      .then(startGet)
      .then(settleTimedOutWrite(true)).expect(invariant and not(awaitingCompletion) and settlementRequired and storeRev == 2 and storeTag == "blue")
      .then(finishGet).expect(invariant and not(staleGetAccepted) and settlementRequired and coordRev == 1 and lastStateOutcome == "staleIgnored")
      .then(startGet)
      .then(finishGet).expect(invariant and not(settlementRequired) and coordRev == 2 and coordTag == "blue" and lastStateOutcome == "loadedPresent")
      .then(startGet)
      .then(startGet)
      .then(finishGet).expect(invariant and not(staleGetAccepted) and coordRev == 2 and lastStateOutcome == "staleIgnored")

  run deliveryCapConfirmRedeliverTest =
    init
      .then(completeRecovery)
      .then(deliverMsg).expect(invariant and delLastId == 1 and delUnconfirmedCount == 1)
      .then(deliverMsg).expect(invariant and delLastId == 2 and delUnconfirmedCount == 2)
      .then(deliverMsg).expect(invariant and delLastOutcome == "capExceeded" and delLastId == 2 and delUnconfirmedCount == 2)
      .then(redeliverTick(5)).expect(invariant and delRedeliveredIds == [1] and delWarnedIds == [])
      .then(redeliverTick(1)).expect(invariant and delRedeliveredIds == [2] and delWarnedIds == [])
      .then(redeliverTick(4)).expect(invariant and delRedeliveredIds == [1] and delWarnedIds == [1])
      .then(confirmMsg(1)).expect(invariant and delLastOutcome == "confirmed" and delUnconfirmedCount == 1)
      .then(confirmMsg(1)).expect(invariant and delLastOutcome == "confirmIgnored" and delUnconfirmedCount == 1)
      .then(deliverMsg).expect(invariant and delLastId == 3 and delUnconfirmedCount == 2)

  run deliveryLowestIdFirstStepTest =
    init
      .then(completeRecovery)
      .then(deliverMsg)
      .then(deliverMsg)
      .then(redeliverTick(5))
      .then(redeliverTick(5)).expect(invariant and delRedeliveredIds == [1] and delWarnedIds == [1])

  // With a burst limit of 1, the delivery 2 waits as long as 1 is overdue at each tick.
  run deliveryLowestIdFirstTest =
    init
      .then(completeRecovery)
      .then(deliverMsg)
      .then(deliverMsg)
      .then(redeliverTick(5)).expect(invariant and delRedeliveredIds == [1] and delWarnedIds == [])
      .then(redeliverTick(5)).expect(invariant and delRedeliveredIds == [1] and delWarnedIds == [1])
      .then(redeliverTick(1)).expect(invariant and delRedeliveredIds == [2] and delWarnedIds == [])
      .then(confirmMsg(1))
      .then(redeliverTick(5)).expect(invariant and delRedeliveredIds == [2] and delWarnedIds == [2])

  run deliverySnapshotRestoreTest =
    init
      .then(completeRecovery)
      .then(deliverMsg)
      .then(deliverMsg)
      .then(confirmMsg(1))
      .then(saveDeliverySnapshot).expect(invariant and delSnapLastId == 2 and delSnapIds == [2])
      .then(deliverMsg).expect(invariant and delLastId == 3 and delUnconfirmedIds == [2, 3])
      .then(restoreDeliverySnapshot(2)).expect(invariant and delLastId == 2 and delUnconfirmedIds == [2] and delUnconfirmedCount == 1)
      .then(completeRecovery).expect(invariant and delRedeliveredIds == [2])
      .then(deliverMsg).expect(invariant and delLastId == 3 and delUnconfirmedIds == [2, 3] and delUnconfirmedCount == 2)
      .then(redeliverTick(5)).expect(invariant and delRedeliveredIds == [2] and delWarnedIds == [])

  // Everything the replay delivered is confirmed, so the end of the recovery sends nothing.
  run deliveryConfirmedInReplayTest =
    init
      .then(deliverMsg).expect(invariant and delLastOutcome == "recorded" and delDeliveredId == 0 and delUnconfirmedCount == 1)
      .then(confirmMsg(1)).expect(invariant and delLastOutcome == "confirmed" and delUnconfirmedCount == 0)
      .then(completeRecovery).expect(invariant and delLastOutcome == "recoveryIdle" and delRedeliveredIds == [])
      .then(deliverMsg).expect(invariant and delLastOutcome == "delivered" and delDeliveredId == 2)

  // The cap also holds in the replay, and the end of the recovery sends up to the burst limit.
  // The send at the end of the recovery is the first one, so the warning comes with the third.
  run deliveryRecoverySendsUnconfirmedTest =
    init
      .then(deliverMsg)
      .then(deliverMsg)
      .then(deliverMsg).expect(invariant and delLastOutcome == "capExceeded" and delUnconfirmedCount == 2)
      .then(completeRecovery).expect(invariant and delLastOutcome == "recoverySent" and delRedeliveredIds == [1])
      .then(redeliverTick(1)).expect(invariant and delRedeliveredIds == [2])
      .then(confirmMsg(2))
      .then(redeliverTick(5)).expect(invariant and delRedeliveredIds == [1] and delWarnedIds == [])
      .then(redeliverTick(5)).expect(invariant and delRedeliveredIds == [1] and delWarnedIds == [1])

  // A tick during recovery sends what is recorded so far, although a later event may confirm it.
  run deliveryTickDuringRecoveryTest =
    init
      .then(deliverMsg)
      .then(redeliverTick(1)).expect(invariant and delRecovering and delRedeliveredIds == [1])
      .then(deliverMsg).expect(invariant and delLastOutcome == "recorded")
      .then(completeRecovery).expect(invariant and delRedeliveredIds == [2])
      .then(redeliverTick(5)).expect(invariant and delRedeliveredIds == [1])

  run deliverySentInRecoveryNotRepeatedTest =
    init
      .then(deliverMsg)
      .then(redeliverTick(1)).expect(invariant and delRedeliveredIds == [1])
      .then(completeRecovery).expect(invariant and delLastOutcome == "recoveryIdle" and delUnconfirmedCount == 1)

  // Both are sent during the recovery, and 2 is overdue again when it ends.
  run deliveryOverdueAgainAtRecoveryEndTest =
    init
      .then(deliverMsg)
      .then(deliverMsg)
      .then(redeliverTick(1)).expect(invariant and delRedeliveredIds == [1])
      .then(redeliverTick(1)).expect(invariant and delRedeliveredIds == [2])
      .then(redeliverTick(5)).expect(invariant and delRedeliveredIds == [1])
      .then(completeRecovery).expect(invariant and delLastOutcome == "recoverySent" and delRedeliveredIds == [2])

  run deliveryRestartWithoutSnapshotTest =
    init
      .then(completeRecovery)
      .then(deliverMsg).expect(invariant and delDeliveredId == 1)
      .then(restartDelivery).expect(invariant and delLastId == 0 and delUnconfirmedCount == 0)
      .then(deliverMsg).expect(invariant and delLastOutcome == "recorded" and delLastId == 1)
      .then(completeRecovery).expect(invariant and delRedeliveredIds == [1])

  // A snapshot above a lowered cap is restored, and deliver waits for enough confirmations.
  run deliveryLoweredCapTest =
    init
      .then(completeRecovery)
      .then(deliverMsg)
      .then(deliverMsg)
      .then(saveDeliverySnapshot)
      .then(restoreDeliverySnapshot(1)).expect(invariant and delUnconfirmedIds == [1, 2] and delMax == 1)
      .then(deliverMsg).expect(invariant and delLastOutcome == "capExceeded")
      .then(completeRecovery).expect(invariant and delRedeliveredIds == [1])
      .then(redeliverTick(1)).expect(invariant and delRedeliveredIds == [2])
      .then(confirmMsg(1))
      .then(deliverMsg).expect(invariant and delLastOutcome == "capExceeded" and delUnconfirmedCount == 1)
      .then(confirmMsg(2))
      .then(deliverMsg).expect(invariant and delLastOutcome == "delivered" and delDeliveredId == 3)

  // Pekko restores snapshots with id 0, id > currentDeliveryId, and more entries than currentDeliveryId.
  // Delivering an id that already exists replaces the entry without inflating the unconfirmed count.
  run deliveryRestoreUncheckedSnapshotTest =
    init
      .then(restoreRawDeliverySnapshot(1, 0, 2, 3))
      .expect(invariant and delLastId == 1 and delUnconfirmedIds == [0, 2] and delUnconfirmedCount == 2)
      .then(completeRecovery).expect(invariant and delRedeliveredIds == [0])
      .then(deliverMsg)
      .expect(invariant and delLastId == 2 and delDeliveredId == 2 and delUnconfirmedIds == [0, 2] and delUnconfirmedCount == 2)
      .then(confirmMsg(0)).expect(invariant and delLastOutcome == "confirmed" and delUnconfirmedIds == [2] and delUnconfirmedCount == 1)
      .then(confirmMsg(2)).expect(invariant and delLastOutcome == "confirmed" and delUnconfirmedIds == [] and delUnconfirmedCount == 0)

  // Duplicate ids in a restored snapshot collapse to one entry (the last one kept).
  run deliveryRestoreDuplicateKeepsLastTest =
    init
      .then(restoreRawDeliverySnapshot(2, 3, 3, 2))
      .expect(invariant and delLastId == 2 and delUnconfirmedIds == [3] and delUnconfirmedCount == 1)
      .then(completeRecovery).expect(invariant and delRedeliveredIds == [3])
      .then(confirmMsg(3)).expect(invariant and delLastOutcome == "confirmed" and delUnconfirmedCount == 0)
}
