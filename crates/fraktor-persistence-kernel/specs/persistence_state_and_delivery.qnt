// SPDX-License-Identifier: Apache-2.0
// spec-kind: behavioral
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
//    writer conflicts, tagged change emission, wake-is-not-success polling,
//    timeout settlement fencing, and incarnation fencing against late replies.
// 2. AtLeastOnceDelivery: unconfirmed delivery table, max-unconfirmed cap,
//    idempotent confirmation, overdue/burst/warning redelivery ticks, and
//    snapshot/restore continuity across restarts.
module persistence_state_and_delivery {
  // --- DurableStateCoordinator & store state ---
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
  var pendingKind: str
  var pendingRev: int
  var pendingTag: str
  var pendingChecked: bool
  var pendingWoken: bool
  var settlementRequired: bool
  var staleAccepted: bool
  var staleGetAccepted: bool
  var unsafeRetryAccepted: bool
  var emittedChanges: int
  var lastChangeTag: str
  var lastStateOutcome: str

  // --- AtLeastOnceDelivery state (max_unconfirmed = 2, interval = 5, burst = 1, warn_at = 2) ---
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
  var delStarvedOlder: bool
  var delLastOutcome: str

  pure val DEL_MAX_UNCONFIRMED = 2
  pure val DEL_INTERVAL = 5
  pure val DEL_BURST = 1
  pure val DEL_WARN_AT = 2

  val delSnapIds: List[int] =
    if (delSnapCount == 0) []
    else if (delSnapCount == 1) [delSnapId0]
    else [delSnapId0, delSnapId1]

  action keepDelivery = all {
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
    delStarvedOlder' = delStarvedOlder,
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

  action keepState = all {
    viaRegistry' = viaRegistry,
    incarnation' = incarnation,
    keepInFlightGet,
    storePresent' = storePresent,
    storeRev' = storeRev,
    storeTag' = storeTag,
    coordPresent' = coordPresent,
    coordRev' = coordRev,
    coordTag' = coordTag,
    pendingWrite' = pendingWrite,
    pendingKind' = pendingKind,
    pendingRev' = pendingRev,
    pendingTag' = pendingTag,
    pendingChecked' = pendingChecked,
    pendingWoken' = pendingWoken,
    settlementRequired' = settlementRequired,
    staleAccepted' = staleAccepted,
    staleGetAccepted' = staleGetAccepted,
    unsafeRetryAccepted' = unsafeRetryAccepted,
    emittedChanges' = emittedChanges,
    lastChangeTag' = lastChangeTag,
    lastStateOutcome' = lastStateOutcome,
  }

  action init = all {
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
    pendingKind' = "",
    pendingRev' = 0,
    pendingTag' = "",
    pendingChecked' = true,
    pendingWoken' = false,
    settlementRequired' = false,
    staleAccepted' = false,
    staleGetAccepted' = false,
    unsafeRetryAccepted' = false,
    emittedChanges' = 0,
    lastChangeTag' = "",
    lastStateOutcome' = "init",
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
    delStarvedOlder' = false,
    delLastOutcome' = "init",
  }

  // --- DurableStateCoordinator actions ---

  action getState(registry: bool): bool = all {
    not(pendingWrite),
    viaRegistry' = registry,
    incarnation' = incarnation,
    invalidateInFlightGet,
    storePresent' = storePresent,
    storeRev' = storeRev,
    storeTag' = storeTag,
    coordPresent' = storePresent,
    coordRev' = storeRev,
    coordTag' = storeTag,
    pendingWrite' = false,
    pendingKind' = "",
    pendingRev' = 0,
    pendingTag' = "",
    pendingChecked' = true,
    pendingWoken' = false,
    settlementRequired' = false,
    staleAccepted' = staleAccepted,
    staleGetAccepted' = staleGetAccepted,
    unsafeRetryAccepted' = unsafeRetryAccepted,
    emittedChanges' = emittedChanges,
    lastChangeTag' = lastChangeTag,
    lastStateOutcome' = if (storePresent) "loadedPresent"
                        else if (storeRev == 0) "loadedMissing"
                        else "loadedDeleted",
    keepDelivery,
  }

  // Starts an async get_object call (begin_get), superseding any earlier active read.
  // If an older read is already in flight in the channel, keep it captured as stale so
  // finishGet can deliver that stale completion later.
  action startGet = all {
    (not(inFlightGet)) or inFlightGetFresh,
    viaRegistry' = viaRegistry,
    incarnation' = incarnation,
    storePresent' = storePresent,
    storeRev' = storeRev,
    storeTag' = storeTag,
    coordPresent' = coordPresent,
    coordRev' = coordRev,
    coordTag' = coordTag,
    pendingWrite' = pendingWrite,
    pendingKind' = pendingKind,
    pendingRev' = pendingRev,
    pendingTag' = pendingTag,
    pendingChecked' = pendingChecked,
    pendingWoken' = pendingWoken,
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
  // Only a completion matching both current incarnation and an unfenced active read may apply.
  action finishGet = all {
    inFlightGet,
    val genuinelyFresh = (inFlightGetInc == incarnation) and inFlightGetFresh
    val acceptGet = genuinelyFresh
    val loadedOutcome = if (inFlightGetPresent) "loadedPresent"
                        else if (inFlightGetRev == 0) "loadedMissing"
                        else "loadedDeleted"
    all {
      viaRegistry' = viaRegistry,
      incarnation' = incarnation,
      storePresent' = storePresent,
      storeRev' = storeRev,
      storeTag' = storeTag,
      pendingWrite' = pendingWrite,
      pendingKind' = pendingKind,
      pendingRev' = pendingRev,
      pendingTag' = pendingTag,
      pendingChecked' = pendingChecked,
      pendingWoken' = pendingWoken,
      inFlightGet' = false,
      inFlightGetInc' = 0,
      inFlightGetFresh' = false,
      inFlightGetPresent' = false,
      inFlightGetRev' = 0,
      inFlightGetTag' = "",
      staleAccepted' = staleAccepted,
      unsafeRetryAccepted' = unsafeRetryAccepted,
      emittedChanges' = emittedChanges,
      lastChangeTag' = lastChangeTag,
      coordPresent' = if (acceptGet) inFlightGetPresent else coordPresent,
      coordRev' = if (acceptGet) inFlightGetRev else coordRev,
      coordTag' = if (acceptGet) inFlightGetTag else coordTag,
      settlementRequired' = if (acceptGet) (pendingWrite and settlementRequired) else settlementRequired,
      staleGetAccepted' = (staleGetAccepted or (acceptGet and not(genuinelyFresh))),
      lastStateOutcome' = if (acceptGet) loadedOutcome else "staleIgnored",
    },
    keepDelivery,
  }

  action startUpsert(registry: bool, rev: int, tag: str): bool = all {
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
      storePresent' = storePresent,
      storeRev' = storeRev,
      storeTag' = storeTag,
      coordPresent' = coordPresent,
      coordRev' = coordRev,
      coordTag' = coordTag,
      pendingWrite' = accepted,
      pendingKind' = if (accepted) "upsert" else "",
      pendingRev' = if (accepted) rev else 0,
      pendingTag' = if (accepted) tag else "",
      pendingChecked' = true,
      pendingWoken' = false,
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
      storePresent' = storePresent,
      storeRev' = storeRev,
      storeTag' = storeTag,
      coordPresent' = coordPresent,
      coordRev' = coordRev,
      coordTag' = coordTag,
      pendingWrite' = started,
      pendingKind' = if (started) "delete" else "",
      pendingRev' = if (started) coordRev + 1 else 0,
      pendingTag' = if (started) coordTag else "",
      pendingChecked' = if (started) (rev != -1) else true,
      pendingWoken' = false,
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

  // Waking a pending future signals readiness to poll again; it is never write success.
  action wakePendingWrite = all {
    pendingWrite,
    viaRegistry' = viaRegistry,
    incarnation' = incarnation,
    keepInFlightGet,
    storePresent' = storePresent,
    storeRev' = storeRev,
    storeTag' = storeTag,
    coordPresent' = coordPresent,
    coordRev' = coordRev,
    coordTag' = coordTag,
    pendingWrite' = true,
    pendingKind' = pendingKind,
    pendingRev' = pendingRev,
    pendingTag' = pendingTag,
    pendingChecked' = pendingChecked,
    pendingWoken' = true,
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
    viaRegistry' = viaRegistry,
    incarnation' = incarnation,
    keepInFlightGet,
    storePresent' = true,
    storeRev' = storeRev + 1,
    storeTag' = tag,
    coordPresent' = coordPresent,
    coordRev' = coordRev,
    coordTag' = coordTag,
    pendingWrite' = pendingWrite,
    pendingKind' = pendingKind,
    pendingRev' = pendingRev,
    pendingTag' = pendingTag,
    pendingChecked' = pendingChecked,
    pendingWoken' = pendingWoken,
    settlementRequired' = settlementRequired,
    staleAccepted' = staleAccepted,
    staleGetAccepted' = staleGetAccepted,
    unsafeRetryAccepted' = unsafeRetryAccepted,
    emittedChanges' = emittedChanges,
    lastChangeTag' = lastChangeTag,
    lastStateOutcome' = "externalUpsert",
    keepDelivery,
  }

  action finishPendingWrite = all {
    pendingWrite,
    val storeAccepts = (not(pendingChecked)) or (pendingRev == storeRev + 1)
    val nextRev = storeRev + 1
    val nextPresent = (pendingKind == "upsert")
    val nextTag = if (pendingKind == "upsert") pendingTag else ""
    val nextCoordRev = if (storeAccepts) nextRev else coordRev
    all {
      viaRegistry' = viaRegistry,
      incarnation' = incarnation,
      invalidateInFlightGet,
      pendingWrite' = false,
      pendingKind' = "",
      pendingRev' = 0,
      pendingTag' = "",
      pendingChecked' = true,
      pendingWoken' = false,
      settlementRequired' = settlementRequired,
      staleAccepted' = staleAccepted,
      staleGetAccepted' = staleGetAccepted,
      unsafeRetryAccepted' = unsafeRetryAccepted,
      storePresent' = if (storeAccepts) nextPresent else storePresent,
      storeRev' = if (storeAccepts) nextRev else storeRev,
      storeTag' = if (storeAccepts) nextTag else storeTag,
      coordPresent' = if (storeAccepts) nextPresent else coordPresent,
      coordRev' = nextCoordRev,
      coordTag' = if (storeAccepts) nextTag else coordTag,
      emittedChanges' = if (storeAccepts) emittedChanges + 1 else emittedChanges,
      lastChangeTag' = if (storeAccepts) pendingTag else lastChangeTag,
      lastStateOutcome' =
        if (storeAccepts) (if (pendingKind == "upsert") "upserted" else "deleted")
        else "conflict",
    },
    keepDelivery,
  }

  action timeoutPendingWrite(storeCommitted: bool): bool = all {
    pendingWrite,
    viaRegistry' = viaRegistry,
    incarnation' = incarnation,
    invalidateInFlightGet,
    storePresent' = if (storeCommitted) (pendingKind == "upsert") else storePresent,
    storeRev' = if (storeCommitted) storeRev + 1 else storeRev,
    storeTag' = if (storeCommitted) (if (pendingKind == "upsert") pendingTag else "") else storeTag,
    coordPresent' = coordPresent,
    coordRev' = coordRev,
    coordTag' = coordTag,
    pendingWrite' = false,
    pendingKind' = "",
    pendingRev' = 0,
    pendingTag' = "",
    pendingChecked' = true,
    pendingWoken' = false,
    settlementRequired' = true,
    staleAccepted' = staleAccepted,
    staleGetAccepted' = staleGetAccepted,
    unsafeRetryAccepted' = unsafeRetryAccepted,
    emittedChanges' = emittedChanges,
    lastChangeTag' = lastChangeTag,
    lastStateOutcome' = "timeoutUncertain",
    keepDelivery,
  }

  action restartIncarnation = all {
    viaRegistry' = viaRegistry,
    incarnation' = incarnation + 1,
    invalidateInFlightGet,
    storePresent' = storePresent,
    storeRev' = storeRev,
    storeTag' = storeTag,
    coordPresent' = coordPresent,
    coordRev' = coordRev,
    coordTag' = coordTag,
    pendingWrite' = false,
    pendingKind' = "",
    pendingRev' = 0,
    pendingTag' = "",
    pendingChecked' = true,
    pendingWoken' = false,
    settlementRequired' = (settlementRequired or pendingWrite),
    staleAccepted' = staleAccepted,
    staleGetAccepted' = staleGetAccepted,
    unsafeRetryAccepted' = unsafeRetryAccepted,
    emittedChanges' = emittedChanges,
    lastChangeTag' = lastChangeTag,
    lastStateOutcome' = "restarted",
    keepDelivery,
  }

  action lateReplyOldIncarnation = all {
    incarnation > 1,
    viaRegistry' = viaRegistry,
    incarnation' = incarnation,
    keepInFlightGet,
    storePresent' = storePresent,
    storeRev' = storeRev,
    storeTag' = storeTag,
    coordPresent' = coordPresent,
    coordRev' = coordRev,
    coordTag' = coordTag,
    pendingWrite' = pendingWrite,
    pendingKind' = pendingKind,
    pendingRev' = pendingRev,
    pendingTag' = pendingTag,
    pendingChecked' = pendingChecked,
    pendingWoken' = pendingWoken,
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
    keepState,
    val atCap = delUnconfirmedCount >= DEL_MAX_UNCONFIRMED
    val nextId = delLastId + 1
    all {
      delNow' = delNow,
      delRedeliveredIds' = [],
      delWarnedIds' = [],
      delHasSnap' = delHasSnap,
      delSnapLastId' = delSnapLastId,
      delSnapCount' = delSnapCount,
      delSnapId0' = delSnapId0,
      delSnapId1' = delSnapId1,
      delStarvedOlder' = delStarvedOlder,
      delLastId' = if (atCap) delLastId else nextId,
      delUnconfirmedCount' = if (atCap) delUnconfirmedCount else delUnconfirmedCount + 1,
      delId0' = if (atCap) delId0 else if (delUnconfirmedCount == 0) nextId else delId0,
      delId1' = if (atCap) delId1 else if (delUnconfirmedCount == 1) nextId else delId1,
      delSentAt0' = if (atCap) delSentAt0 else if (delUnconfirmedCount == 0) delNow else delSentAt0,
      delSentAt1' = if (atCap) delSentAt1 else if (delUnconfirmedCount == 1) delNow else delSentAt1,
      delAtt0' = if (atCap) delAtt0 else if (delUnconfirmedCount == 0) 0 else delAtt0,
      delAtt1' = if (atCap) delAtt1 else if (delUnconfirmedCount == 1) 0 else delAtt1,
      delUnconfirmedIds' =
        if (atCap) delUnconfirmedIds
        else if (delUnconfirmedCount == 0) [nextId]
        else if (delUnconfirmedCount == 1) [delId0, nextId]
        else [delId0, delId1, nextId],
      delLastOutcome' = if (atCap) "capExceeded" else "delivered",
    },
  }

  action confirmMsg(id: int): bool = all {
    keepState,
    val match0 = delUnconfirmedCount >= 1 and id > 0 and id == delId0
    val match1 = delUnconfirmedCount >= 2 and id > 0 and id == delId1
    val confirmed = match0 or match1
    val shift1 = match0 and delUnconfirmedCount >= 2
    all {
      delLastId' = delLastId,
      delNow' = delNow,
      delRedeliveredIds' = [],
      delWarnedIds' = [],
      delHasSnap' = delHasSnap,
      delSnapLastId' = delSnapLastId,
      delSnapCount' = delSnapCount,
      delSnapId0' = delSnapId0,
      delSnapId1' = delSnapId1,
      delStarvedOlder' = delStarvedOlder,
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

  // Advances time by delta and redelivers at most DEL_BURST overdue entry,
  // selecting the least-recently-sent overdue delivery (breaking ties by lowest id).
  action redeliverTick(delta: int): bool = all {
    keepState,
    val nextNow = delNow + delta
    val has0 = delUnconfirmedCount >= 1
    val has1 = delUnconfirmedCount >= 2
    val s0 = delSentAt0
    val s1 = delSentAt1
    val o0 = has0 and (s0 + DEL_INTERVAL <= nextNow)
    val o1 = has1 and (s1 + DEL_INTERVAL <= nextNow)
    val pickedSlot =
      if (o0 and o1)
        if (s1 < s0) 1 else 0
      else if (o0) 0
      else if (o1) 1
      else -1
    val picked =
      if (pickedSlot == 0) delId0
      else if (pickedSlot == 1) delId1
      else 0
    val skippedOlder =
      o0 and o1 and ((pickedSlot == 0 and s1 < s0) or (pickedSlot == 1 and s0 < s1))
    val pick0 = pickedSlot == 0
    val pick1 = pickedSlot == 1
    val nextAtt = if (pick0) delAtt0 + 1 else if (pick1) delAtt1 + 1 else 0
    all {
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
      delStarvedOlder' = (delStarvedOlder or skippedOlder),
      delSentAt0' = if (pick0) nextNow else delSentAt0,
      delSentAt1' = if (pick1) nextNow else delSentAt1,
      delAtt0' = if (pick0) delAtt0 + 1 else delAtt0,
      delAtt1' = if (pick1) delAtt1 + 1 else delAtt1,
      delRedeliveredIds' = if (pickedSlot == -1) [] else [picked],
      delWarnedIds' = if (pickedSlot != -1 and nextAtt == DEL_WARN_AT) [picked] else [],
      delLastOutcome' = if (pickedSlot == -1) "tickIdle" else "redelivered",
    },
  }

  action saveDeliverySnapshot = all {
    keepState,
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
    delStarvedOlder' = delStarvedOlder,
    delLastOutcome' = "snapshotSaved",
  }

  action restoreDeliverySnapshot = all {
    delHasSnap,
    keepState,
    delLastId' = delSnapLastId,
    delUnconfirmedIds' = delSnapIds,
    delUnconfirmedCount' = delSnapCount,
    delId0' = delSnapId0,
    delId1' = delSnapId1,
    delSentAt0' = if (delSnapCount >= 1) delNow else 0,
    delSentAt1' = if (delSnapCount >= 2) delNow else 0,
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
    delStarvedOlder' = delStarvedOlder,
    delLastOutcome' = "snapshotRestored",
  }

  action step = any {
    { nondet reg = Set(false, true).oneOf(); getState(reg) },
    startGet,
    finishGet,
    { nondet useBlue = Set(false, true).oneOf(); startUpsert(useBlue, if (useBlue) 2 else 1, if (useBlue) "blue" else "red") },
    { nondet unchecked = Set(false, true).oneOf(); startDelete(unchecked, if (unchecked) -1 else 2) },
    wakePendingWrite,
    externalUpsert("ext"),
    finishPendingWrite,
    { nondet committed = Set(false, true).oneOf(); timeoutPendingWrite(committed) },
    restartIncarnation,
    lateReplyOldIncarnation,
    deliverMsg,
    { nondet id = Set(1, 2).oneOf(); confirmMsg(id) },
    { nondet delta = Set(1, 5).oneOf(); redeliverTick(delta) },
    saveDeliverySnapshot,
    restoreDeliverySnapshot,
  }

  // --- Safety invariants ---
  val lateResultNeverMutates = not(staleAccepted)
  val staleGetNeverAccepted = not(staleGetAccepted)
  val wakeIsNotSuccess = pendingWoken implies (pendingWrite and lastStateOutcome != "upserted" and lastStateOutcome != "deleted")
  val noUnsafeRetryBeforeSettlement = not(unsafeRetryAccepted)
  val missingIsZeroAndTombstoneRetainsRev =
    ((lastStateOutcome == "loadedMissing") implies (coordRev == 0 and not(coordPresent)))
    and ((lastStateOutcome == "loadedDeleted") implies (coordRev > 0 and not(coordPresent)))
    and (storePresent implies (storeRev > 0))
  val committedRevMatchesStore =
    (lastStateOutcome == "upserted" or lastStateOutcome == "deleted") implies (coordRev == storeRev)
  val deliveryWindowInvariant =
    delUnconfirmedCount <= DEL_MAX_UNCONFIRMED
    and delUnconfirmedCount <= delLastId
    and delUnconfirmedCount == delUnconfirmedIds.length()
  val noOverdueStarvation = not(delStarvedOlder)
  val invariant =
    lateResultNeverMutates
    and staleGetNeverAccepted
    and wakeIsNotSuccess
    and noUnsafeRetryBeforeSettlement
    and missingIsZeroAndTombstoneRetainsRev
    and committedRevMatchesStore
    and deliveryWindowInvariant
    and noOverdueStarvation

  // --- Deterministic test runs exported to 1:1 Rust MBT fixtures ---

  run directLifecycleAndDeleteTest =
    init
      .then(getState(false)).expect(invariant and lastStateOutcome == "loadedMissing" and coordRev == 0)
      .then(startUpsert(false, 1, "red"))
      .then(wakePendingWrite).expect(invariant and pendingWrite and pendingWoken and lastStateOutcome == "wokenStillPending")
      .then(finishPendingWrite).expect(invariant and lastStateOutcome == "upserted" and coordRev == 1 and emittedChanges == 1 and lastChangeTag == "red")
      .then(startDelete(false, 1)).expect(invariant and lastStateOutcome == "conflict" and coordRev == 1 and emittedChanges == 1)
      .then(startDelete(false, 2))
      .then(finishPendingWrite).expect(invariant and lastStateOutcome == "deleted" and coordRev == 2 and not(coordPresent) and emittedChanges == 2)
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
      .then(startDelete(true, -1))
      .then(finishPendingWrite).expect(invariant and lastStateOutcome == "deleted" and coordRev == 3 and not(coordPresent) and emittedChanges == 2)

  run staleUncheckedDeleteStepTest =
    init
      .then(externalUpsert("writer-a"))
      .then(startDelete(false, -1))
      .then(finishPendingWrite).expect(invariant and lastStateOutcome == "deleted" and storeRev == 2 and coordRev == 2)

  run staleUncheckedDeleteReconcilesTest =
    init
      .then(externalUpsert("writer-a")).expect(invariant and storeRev == 1 and coordRev == 0)
      .then(startDelete(false, -1)).expect(invariant and pendingWrite and not(pendingChecked))
      .then(finishPendingWrite).expect(invariant and lastStateOutcome == "deleted" and storeRev == 2 and coordRev == 2 and not(coordPresent) and emittedChanges == 1)
      .then(startUpsert(false, 3, "writer-b"))
      .then(finishPendingWrite).expect(invariant and lastStateOutcome == "upserted" and storeRev == 3 and coordRev == 3 and coordPresent and emittedChanges == 2 and lastChangeTag == "writer-b")

  run timeoutSettlementAndLateReplyTest =
    init
      .then(startUpsert(false, 1, "red"))
      .then(timeoutPendingWrite(true)).expect(invariant and settlementRequired and coordRev == 0 and storeRev == 1)
      .then(startUpsert(false, 1, "retry")).expect(invariant and lastStateOutcome == "retryBlocked" and settlementRequired and not(pendingWrite))
      .then(restartIncarnation).expect(invariant and incarnation == 2 and settlementRequired)
      .then(lateReplyOldIncarnation).expect(invariant and not(staleAccepted) and coordRev == 0 and lastStateOutcome == "staleIgnored")
      .then(getState(true)).expect(invariant and not(settlementRequired) and coordRev == 1 and coordTag == "red")
      .then(startUpsert(true, 2, "blue"))
      .then(finishPendingWrite).expect(invariant and coordRev == 2 and emittedChanges == 1 and lastChangeTag == "blue")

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
      .then(timeoutPendingWrite(true)).expect(invariant and settlementRequired and coordRev == 1 and storeRev == 2)
      .then(finishGet).expect(invariant and not(staleGetAccepted) and settlementRequired and coordRev == 1 and lastStateOutcome == "staleIgnored")
      .then(startGet)
      .then(finishGet).expect(invariant and not(settlementRequired) and coordRev == 2 and coordTag == "blue" and lastStateOutcome == "loadedPresent")
      .then(startGet)
      .then(startGet)
      .then(finishGet).expect(invariant and not(staleGetAccepted) and coordRev == 2 and lastStateOutcome == "staleIgnored")

  run deliveryCapConfirmRedeliverTest =
    init
      .then(deliverMsg).expect(invariant and delLastId == 1 and delUnconfirmedCount == 1)
      .then(deliverMsg).expect(invariant and delLastId == 2 and delUnconfirmedCount == 2)
      .then(deliverMsg).expect(invariant and delLastOutcome == "capExceeded" and delLastId == 2 and delUnconfirmedCount == 2)
      .then(redeliverTick(5)).expect(invariant and delRedeliveredIds == [1] and delWarnedIds == [])
      .then(redeliverTick(1)).expect(invariant and delRedeliveredIds == [2] and delWarnedIds == [])
      .then(redeliverTick(4)).expect(invariant and delRedeliveredIds == [1] and delWarnedIds == [1])
      .then(confirmMsg(1)).expect(invariant and delLastOutcome == "confirmed" and delUnconfirmedCount == 1)
      .then(confirmMsg(1)).expect(invariant and delLastOutcome == "confirmIgnored" and delUnconfirmedCount == 1)
      .then(deliverMsg).expect(invariant and delLastId == 3 and delUnconfirmedCount == 2)

  run deliveryFairRedeliveryStepTest =
    init
      .then(deliverMsg)
      .then(deliverMsg)
      .then(redeliverTick(5))
      .then(redeliverTick(5)).expect(invariant and delRedeliveredIds == [2] and delWarnedIds == [])

  run deliveryFairRedeliveryNoStarvationTest =
    init
      .then(deliverMsg).expect(invariant and delLastId == 1 and delUnconfirmedCount == 1)
      .then(deliverMsg).expect(invariant and delLastId == 2 and delUnconfirmedCount == 2)
      .then(redeliverTick(5)).expect(invariant and delRedeliveredIds == [1] and delWarnedIds == [])
      .then(redeliverTick(5)).expect(invariant and delRedeliveredIds == [2] and delWarnedIds == [])
      .then(redeliverTick(5)).expect(invariant and delRedeliveredIds == [1] and delWarnedIds == [1])
      .then(redeliverTick(5)).expect(invariant and delRedeliveredIds == [2] and delWarnedIds == [2])

  run deliverySnapshotRestoreTest =
    init
      .then(deliverMsg)
      .then(deliverMsg)
      .then(confirmMsg(1))
      .then(saveDeliverySnapshot).expect(invariant and delSnapLastId == 2 and delSnapIds == [2])
      .then(deliverMsg).expect(invariant and delLastId == 3 and delUnconfirmedIds == [2, 3])
      .then(restoreDeliverySnapshot).expect(invariant and delLastId == 2 and delUnconfirmedIds == [2] and delUnconfirmedCount == 1)
      .then(deliverMsg).expect(invariant and delLastId == 3 and delUnconfirmedIds == [2, 3] and delUnconfirmedCount == 2)
      .then(redeliverTick(5)).expect(invariant and delRedeliveredIds == [2] and delWarnedIds == [])
}
