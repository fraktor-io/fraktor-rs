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
  var delSentAt: int -> int
  var delAttempts: int -> int
  var delNow: int
  var delRedeliveredIds: List[int]
  var delWarnedIds: List[int]
  var delHasSnap: bool
  var delSnapLastId: int
  var delSnapIds: List[int]
  var delStarvedOlder: bool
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
    delSentAt' = Map(),
    delAttempts' = Map(),
    delNow' = 0,
    delRedeliveredIds' = [],
    delWarnedIds' = [],
    delHasSnap' = false,
    delSnapLastId' = 0,
    delSnapIds' = [],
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
    viaRegistry' = registry,
    incarnation' = incarnation,
    storePresent' = storePresent,
    storeRev' = storeRev,
    storeTag' = storeTag,
    coordPresent' = coordPresent,
    coordRev' = coordRev,
    coordTag' = coordTag,
    staleAccepted' = staleAccepted,
    staleGetAccepted' = staleGetAccepted,
    emittedChanges' = emittedChanges,
    lastChangeTag' = lastChangeTag,
    if (settlementRequired) all {
      keepInFlightGet,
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
      keepInFlightGet,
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
      invalidateInFlightGet,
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
    staleGetAccepted' = staleGetAccepted,
    emittedChanges' = emittedChanges,
    lastChangeTag' = lastChangeTag,
    if (settlementRequired) all {
      keepInFlightGet,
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
      keepInFlightGet,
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
      invalidateInFlightGet,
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
    delNow' = delNow,
    delRedeliveredIds' = [],
    delWarnedIds' = [],
    delHasSnap' = delHasSnap,
    delSnapLastId' = delSnapLastId,
    delSnapIds' = delSnapIds,
    delStarvedOlder' = delStarvedOlder,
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
    delStarvedOlder' = delStarvedOlder,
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

  // Advances time by delta and redelivers at most DEL_BURST overdue entry,
  // selecting the least-recently-sent overdue delivery (breaking ties by lowest id).
  action redeliverTick(delta: int): bool = all {
    keepState,
    val nextNow = delNow + delta
    val len = delUnconfirmedIds.length()
    val has0 = len >= 1
    val has1 = len >= 2
    val id0 = if (has0) delUnconfirmedIds[0] else 0
    val id1 = if (has1) delUnconfirmedIds[1] else 0
    val s0 = if (has0) delSentAt.get(id0) else 0
    val s1 = if (has1) delSentAt.get(id1) else 0
    val o0 = has0 and (s0 + DEL_INTERVAL <= nextNow)
    val o1 = has1 and (s1 + DEL_INTERVAL <= nextNow)
    val picked =
      if (o0 and o1)
        if (s1 < s0) id1 else id0
      else if (o0) id0
      else if (o1) id1
      else 0
    val skippedOlder =
      o0 and o1 and ((picked == id0 and s1 < s0) or (picked == id1 and s0 < s1))
    all {
      delLastId' = delLastId,
      delUnconfirmedIds' = delUnconfirmedIds,
      delUnconfirmedCount' = delUnconfirmedCount,
      delNow' = nextNow,
      delHasSnap' = delHasSnap,
      delSnapLastId' = delSnapLastId,
      delSnapIds' = delSnapIds,
      delStarvedOlder' = (delStarvedOlder or skippedOlder),
      if (picked == 0) all {
        delSentAt' = delSentAt,
        delAttempts' = delAttempts,
        delRedeliveredIds' = [],
        delWarnedIds' = [],
        delLastOutcome' = "tickIdle",
      } else all {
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
    delStarvedOlder' = delStarvedOlder,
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
    delStarvedOlder' = delStarvedOlder,
    delLastOutcome' = "snapshotRestored",
  }

  action step = any {
    getState(false),
    getState(true),
    startGet,
    finishGet,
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
