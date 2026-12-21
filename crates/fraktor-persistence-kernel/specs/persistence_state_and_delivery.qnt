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
  var unsafeRetryAccepted: bool
  var emittedChanges: int
  var lastChangeTag: str
  var lastStateOutcome: str

  // --- AtLeastOnceDelivery state (max_unconfirmed = 2, interval = 5, burst = 1, warn_at = 2) ---
  var delLastId: int
  var delUnconfirmedIds: List[int]
  var delUnconfirmedCount: int
  var delSentAt: int -> int
  var delAttempts: int -> int
  var delNow: int
  var delRedeliveredIds: List[int]
  var delWarnedIds: List[int]
  var delHasSnap: bool
  var delSnapLastId: int
  var delSnapIds: List[int]
  var delLastOutcome: str

  pure val DEL_MAX_UNCONFIRMED = 2
  pure val DEL_INTERVAL = 5
  pure val DEL_BURST = 1
  pure val DEL_WARN_AT = 2

  pure def listContains(xs: List[int], target: int): bool =
    xs.foldl(false, (acc, x) => acc or x == target)

  pure def listRemove(xs: List[int], target: int): List[int] =
    xs.foldl([], (acc, x) => if (x == target) acc else acc.append(x))

  action keepDelivery = all {
    delLastId' = delLastId,
    delUnconfirmedIds' = delUnconfirmedIds,
    delUnconfirmedCount' = delUnconfirmedCount,
    delSentAt' = delSentAt,
    delAttempts' = delAttempts,
    delNow' = delNow,
    delRedeliveredIds' = delRedeliveredIds,
    delWarnedIds' = delWarnedIds,
    delHasSnap' = delHasSnap,
    delSnapLastId' = delSnapLastId,
    delSnapIds' = delSnapIds,
    delLastOutcome' = delLastOutcome,
  }

  action keepState = all {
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
    unsafeRetryAccepted' = unsafeRetryAccepted,
    emittedChanges' = emittedChanges,
    lastChangeTag' = lastChangeTag,
    lastStateOutcome' = lastStateOutcome,
  }

  action init = all {
    viaRegistry' = false,
    incarnation' = 1,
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
    unsafeRetryAccepted' = false,
    emittedChanges' = 0,
    lastChangeTag' = "",
    lastStateOutcome' = "init",
    delLastId' = 0,
    delUnconfirmedIds' = [],
    delUnconfirmedCount' = 0,
    delSentAt' = Map(),
    delAttempts' = Map(),
    delNow' = 0,
    delRedeliveredIds' = [],
    delWarnedIds' = [],
    delHasSnap' = false,
    delSnapLastId' = 0,
    delSnapIds' = [],
    delLastOutcome' = "init",
  }

  // --- DurableStateCoordinator actions ---

  action getState(registry: bool): bool = all {
    not(pendingWrite),
    viaRegistry' = registry,
    incarnation' = incarnation,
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
    unsafeRetryAccepted' = unsafeRetryAccepted,
    emittedChanges' = emittedChanges,
    lastChangeTag' = lastChangeTag,
    lastStateOutcome' = if (storePresent) "loadedPresent"
                        else if (storeRev == 0) "loadedMissing"
                        else "loadedDeleted",
    keepDelivery,
  }

  action startUpsert(registry: bool, rev: int, tag: str): bool = all {
    not(pendingWrite),
    viaRegistry' = registry,
    incarnation' = incarnation,
    storePresent' = storePresent,
    storeRev' = storeRev,
    storeTag' = storeTag,
    coordPresent' = coordPresent,
    coordRev' = coordRev,
    coordTag' = coordTag,
    staleAccepted' = staleAccepted,
    emittedChanges' = emittedChanges,
    lastChangeTag' = lastChangeTag,
    if (settlementRequired) all {
      pendingWrite' = false,
      pendingKind' = "",
      pendingRev' = 0,
      pendingTag' = "",
      pendingChecked' = true,
      pendingWoken' = false,
      settlementRequired' = true,
      unsafeRetryAccepted' = false,
      lastStateOutcome' = "retryBlocked",
    } else if (rev != coordRev + 1) all {
      pendingWrite' = false,
      pendingKind' = "",
      pendingRev' = 0,
      pendingTag' = "",
      pendingChecked' = true,
      pendingWoken' = false,
      settlementRequired' = false,
      unsafeRetryAccepted' = unsafeRetryAccepted,
      lastStateOutcome' = "conflict",
    } else all {
      pendingWrite' = true,
      pendingKind' = "upsert",
      pendingRev' = rev,
      pendingTag' = tag,
      pendingChecked' = true,
      pendingWoken' = false,
      settlementRequired' = false,
      unsafeRetryAccepted' = unsafeRetryAccepted,
      lastStateOutcome' = "writePending",
    },
    keepDelivery,
  }

  action startDelete(registry: bool, rev: int): bool = all {
    not(pendingWrite),
    viaRegistry' = registry,
    incarnation' = incarnation,
    storePresent' = storePresent,
    storeRev' = storeRev,
    storeTag' = storeTag,
    coordPresent' = coordPresent,
    coordRev' = coordRev,
    coordTag' = coordTag,
    staleAccepted' = staleAccepted,
    emittedChanges' = emittedChanges,
    lastChangeTag' = lastChangeTag,
    if (settlementRequired) all {
      pendingWrite' = false,
      pendingKind' = "",
      pendingRev' = 0,
      pendingTag' = "",
      pendingChecked' = true,
      pendingWoken' = false,
      settlementRequired' = true,
      unsafeRetryAccepted' = false,
      lastStateOutcome' = "retryBlocked",
    } else if (rev != -1 and rev != coordRev + 1) all {
      pendingWrite' = false,
      pendingKind' = "",
      pendingRev' = 0,
      pendingTag' = "",
      pendingChecked' = true,
      pendingWoken' = false,
      settlementRequired' = false,
      unsafeRetryAccepted' = unsafeRetryAccepted,
      lastStateOutcome' = "conflict",
    } else all {
      pendingWrite' = true,
      pendingKind' = "delete",
      pendingRev' = coordRev + 1,
      pendingTag' = coordTag,
      pendingChecked' = (rev != -1),
      pendingWoken' = false,
      settlementRequired' = false,
      unsafeRetryAccepted' = unsafeRetryAccepted,
      lastStateOutcome' = "writePending",
    },
    keepDelivery,
  }

  // Waking a pending future signals readiness to poll again; it is never write success.
  action wakePendingWrite = all {
    pendingWrite,
    viaRegistry' = viaRegistry,
    incarnation' = incarnation,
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
    unsafeRetryAccepted' = unsafeRetryAccepted,
    emittedChanges' = emittedChanges,
    lastChangeTag' = lastChangeTag,
    lastStateOutcome' = "externalUpsert",
    keepDelivery,
  }

  action finishPendingWrite = all {
    pendingWrite,
    val storeAccepts = (not(pendingChecked)) or (pendingRev == storeRev + 1)
    all {
      viaRegistry' = viaRegistry,
      incarnation' = incarnation,
      pendingWrite' = false,
      pendingKind' = "",
      pendingRev' = 0,
      pendingTag' = "",
      pendingChecked' = true,
      pendingWoken' = false,
      settlementRequired' = settlementRequired,
      staleAccepted' = staleAccepted,
      unsafeRetryAccepted' = unsafeRetryAccepted,
      if (storeAccepts) all {
        val nextRev = storeRev + 1
        all {
          storePresent' = (pendingKind == "upsert"),
          storeRev' = nextRev,
          storeTag' = if (pendingKind == "upsert") pendingTag else "",
          coordPresent' = (pendingKind == "upsert"),
          coordRev' = nextRev,
          coordTag' = if (pendingKind == "upsert") pendingTag else "",
          emittedChanges' = emittedChanges + 1,
          lastChangeTag' = pendingTag,
          lastStateOutcome' = if (pendingKind == "upsert") "upserted" else "deleted",
        }
      } else all {
        storePresent' = storePresent,
        storeRev' = storeRev,
        storeTag' = storeTag,
        coordPresent' = coordPresent,
        coordRev' = coordRev,
        coordTag' = coordTag,
        emittedChanges' = emittedChanges,
        lastChangeTag' = lastChangeTag,
        lastStateOutcome' = "conflict",
      },
    },
    keepDelivery,
  }

  action timeoutPendingWrite(storeCommitted: bool): bool = all {
    pendingWrite,
    viaRegistry' = viaRegistry,
    incarnation' = incarnation,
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
    unsafeRetryAccepted' = unsafeRetryAccepted,
    emittedChanges' = emittedChanges,
    lastChangeTag' = lastChangeTag,
    lastStateOutcome' = "timeoutUncertain",
    keepDelivery,
  }

  action restartIncarnation = all {
    viaRegistry' = viaRegistry,
    incarnation' = incarnation + 1,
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
    unsafeRetryAccepted' = unsafeRetryAccepted,
    emittedChanges' = emittedChanges,
    lastChangeTag' = lastChangeTag,
    lastStateOutcome' = "staleIgnored",
    keepDelivery,
  }

  // --- AtLeastOnceDelivery actions ---

  action deliverMsg = all {
    keepState,
    delNow' = delNow,
    delRedeliveredIds' = [],
    delWarnedIds' = [],
    delHasSnap' = delHasSnap,
    delSnapLastId' = delSnapLastId,
    delSnapIds' = delSnapIds,
    if (delUnconfirmedCount >= DEL_MAX_UNCONFIRMED) all {
      delLastId' = delLastId,
      delUnconfirmedIds' = delUnconfirmedIds,
      delUnconfirmedCount' = delUnconfirmedCount,
      delSentAt' = delSentAt,
      delAttempts' = delAttempts,
      delLastOutcome' = "capExceeded",
    } else all {
      val nextId = delLastId + 1
      all {
        delLastId' = nextId,
        delUnconfirmedIds' = delUnconfirmedIds.append(nextId),
        delUnconfirmedCount' = delUnconfirmedCount + 1,
        delSentAt' = delSentAt.put(nextId, delNow),
        delAttempts' = delAttempts.put(nextId, 0),
        delLastOutcome' = "delivered",
      }
    },
  }

  action confirmMsg(id: int): bool = all {
    keepState,
    delLastId' = delLastId,
    delSentAt' = delSentAt,
    delAttempts' = delAttempts,
    delNow' = delNow,
    delRedeliveredIds' = [],
    delWarnedIds' = [],
    delHasSnap' = delHasSnap,
    delSnapLastId' = delSnapLastId,
    delSnapIds' = delSnapIds,
    if (listContains(delUnconfirmedIds, id) and id > 0 and id <= delLastId and delUnconfirmedCount > 0) all {
      delUnconfirmedIds' = listRemove(delUnconfirmedIds, id),
      delUnconfirmedCount' = delUnconfirmedCount - 1,
      delLastOutcome' = "confirmed",
    } else all {
      delUnconfirmedIds' = delUnconfirmedIds,
      delUnconfirmedCount' = delUnconfirmedCount,
      delLastOutcome' = "confirmIgnored",
    },
  }

  // Advances time by delta and redelivers at most DEL_BURST overdue entry.
  action redeliverTick(delta: int): bool = all {
    keepState,
    val nextNow = delNow + delta
    val overdue = delUnconfirmedIds.foldl([], (acc, id) =>
      if (acc.length() < DEL_BURST and delSentAt.get(id) + DEL_INTERVAL <= nextNow)
        acc.append(id)
      else acc)
    all {
      delLastId' = delLastId,
      delUnconfirmedIds' = delUnconfirmedIds,
      delUnconfirmedCount' = delUnconfirmedCount,
      delNow' = nextNow,
      delHasSnap' = delHasSnap,
      delSnapLastId' = delSnapLastId,
      delSnapIds' = delSnapIds,
      if (overdue.length() == 0) all {
        delSentAt' = delSentAt,
        delAttempts' = delAttempts,
        delRedeliveredIds' = [],
        delWarnedIds' = [],
        delLastOutcome' = "tickIdle",
      } else all {
        val picked = overdue[0]
        val nextAtt = delAttempts.get(picked) + 1
        all {
          delSentAt' = delSentAt.put(picked, nextNow),
          delAttempts' = delAttempts.put(picked, nextAtt),
          delRedeliveredIds' = [picked],
          delWarnedIds' = if (nextAtt == DEL_WARN_AT) [picked] else [],
          delLastOutcome' = "redelivered",
        }
      },
    },
  }

  action saveDeliverySnapshot = all {
    keepState,
    delLastId' = delLastId,
    delUnconfirmedIds' = delUnconfirmedIds,
    delUnconfirmedCount' = delUnconfirmedCount,
    delSentAt' = delSentAt,
    delAttempts' = delAttempts,
    delNow' = delNow,
    delRedeliveredIds' = [],
    delWarnedIds' = [],
    delHasSnap' = true,
    delSnapLastId' = delLastId,
    delSnapIds' = delUnconfirmedIds,
    delLastOutcome' = "snapshotSaved",
  }

  action restoreDeliverySnapshot = all {
    delHasSnap,
    keepState,
    delLastId' = delSnapLastId,
    delUnconfirmedIds' = delSnapIds,
    delUnconfirmedCount' = delSnapIds.length(),
    delSentAt' = delSnapIds.foldl(Map(), (m, id) => m.put(id, delNow)),
    delAttempts' = delSnapIds.foldl(Map(), (m, id) => m.put(id, 0)),
    delNow' = delNow,
    delRedeliveredIds' = [],
    delWarnedIds' = [],
    delHasSnap' = true,
    delSnapLastId' = delSnapLastId,
    delSnapIds' = delSnapIds,
    delLastOutcome' = "snapshotRestored",
  }

  action step = any {
    getState(false),
    getState(true),
    startUpsert(false, 1, "red"),
    startUpsert(true, 2, "blue"),
    startUpsert(false, 1, "stale"),
    startDelete(false, 2),
    startDelete(true, -1),
    wakePendingWrite,
    externalUpsert("ext"),
    finishPendingWrite,
    timeoutPendingWrite(true),
    timeoutPendingWrite(false),
    restartIncarnation,
    lateReplyOldIncarnation,
    deliverMsg,
    confirmMsg(1),
    confirmMsg(2),
    redeliverTick(5),
    redeliverTick(1),
    saveDeliverySnapshot,
    restoreDeliverySnapshot,
  }

  // --- Safety invariants ---
  val lateResultNeverMutates = not(staleAccepted)
  val wakeIsNotSuccess = pendingWoken implies (pendingWrite and lastStateOutcome != "upserted" and lastStateOutcome != "deleted")
  val noUnsafeRetryBeforeSettlement = not(unsafeRetryAccepted)
  val missingIsZeroAndTombstoneRetainsRev =
    ((lastStateOutcome == "loadedMissing") implies (coordRev == 0 and not(coordPresent)))
    and ((lastStateOutcome == "loadedDeleted") implies (coordRev > 0 and not(coordPresent)))
    and (storePresent implies (storeRev > 0))
  val deliveryWindowInvariant =
    delUnconfirmedCount <= DEL_MAX_UNCONFIRMED
    and delUnconfirmedCount <= delLastId
    and delUnconfirmedCount == delUnconfirmedIds.length()
  val invariant =
    lateResultNeverMutates
    and wakeIsNotSuccess
    and noUnsafeRetryBeforeSettlement
    and missingIsZeroAndTombstoneRetainsRev
    and deliveryWindowInvariant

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
