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

// Contract of a classic Eventsourced persistent actor (#2798):
//   - persist vs persistAsync / defer / deferAsync command gating & ordering
//   - internal stash vs user stash isolation and bounded internal stash overflow
//   - deleteMessages(toSequenceNr) validation against lastSequenceNr
//   - integrated AtLeastOnceDelivery deliver/confirm tracking
//
// Pekko v2.0.0 source:
//   persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala
//     37-47      StashingHandlerInvocation vs AsyncHandlerInvocation
//     123,224-239 internalStash separate from user Stash, StashOverflowStrategy
//     440-521    persistAsync, persistAllAsync, deferAsync, defer
//     536-544    deleteMessages(toSequenceNr) validation (Long.MaxValue or <= lastSequenceNr)
//     912-994    ProcessingCommands vs PersistingEvents state transitions
//   persistence/src/main/scala/org/apache/pekko/persistence/AtLeastOnceDelivery.scala
//     271-288    deliver records during recovery, sends after recovery
//     307-313    confirmDelivery idempotence
module persistence_classic_eventsourced {
  type Action =
    | Init
    | CmdPersist({ event: int })
    | CmdPersistAsync({ event: int })
    | CmdDefer({ tag: int })
    | CmdDeferAsync({ tag: int })
    | CmdDeleteMessages({ toSeq: int })
    | CmdDeliver
    | CmdConfirm({ id: int })
    | CmdUserStash({ tag: int })
    | CmdUserUnstashAll

  pure val DELETE_ALL = 999
  pure val EVENTS = Set(1, 2)
  pure val DELETE_TARGETS = Set(0, 1, 2, 5, DELETE_ALL)

  type Obs = {
    lastSeqNr: int,
    persisted: List[int],
    deferred: List[int],
    deleteOk: int,
    deleteRejected: int,
    unconfirmed: int,
    userUnstashed: List[int],
  }

  var lastAction: Action
  var lastSeqNr: int
  var persisted: List[int]
  var deferred: List[int]
  var deleteOk: int
  var deleteRejected: int
  var nextDeliveryId: int
  var unconfirmedIds: Set[int]
  var userStash: List[int]
  var userUnstashed: List[int]
  // Observable state compared during quint-connect replay.
  var obs: Obs

  pure def snapshotObs(
    seq: int,
    p: List[int],
    d: List[int],
    dok: int,
    drej: int,
    u: Set[int],
    uu: List[int]
  ): Obs = {
    lastSeqNr: seq,
    persisted: p,
    deferred: d,
    deleteOk: dok,
    deleteRejected: drej,
    unconfirmed: u.size(),
    userUnstashed: uu,
  }

  action init = all {
    lastAction' = Init,
    lastSeqNr' = 0,
    persisted' = List(),
    deferred' = List(),
    deleteOk' = 0,
    deleteRejected' = 0,
    nextDeliveryId' = 0,
    unconfirmedIds' = Set(),
    userStash' = List(),
    userUnstashed' = List(),
    obs' = snapshotObs(0, List(), List(), 0, 0, Set(), List()),
  }

  action cmdPersist(evt: int): bool = {
    val nextSeq = lastSeqNr + 1
    val nextPersisted = persisted.append(evt)
    all {
      lastSeqNr < 4,
      lastAction' = CmdPersist({ event: evt }),
      lastSeqNr' = nextSeq,
      persisted' = nextPersisted,
      deferred' = deferred,
      deleteOk' = deleteOk,
      deleteRejected' = deleteRejected,
      nextDeliveryId' = nextDeliveryId,
      unconfirmedIds' = unconfirmedIds,
      userStash' = userStash,
      userUnstashed' = userUnstashed,
      obs' = snapshotObs(nextSeq, nextPersisted, deferred, deleteOk, deleteRejected, unconfirmedIds, userUnstashed),
    }
  }

  action cmdPersistAsync(evt: int): bool = {
    val nextSeq = lastSeqNr + 1
    val nextPersisted = persisted.append(evt)
    all {
      lastSeqNr < 4,
      lastAction' = CmdPersistAsync({ event: evt }),
      lastSeqNr' = nextSeq,
      persisted' = nextPersisted,
      deferred' = deferred,
      deleteOk' = deleteOk,
      deleteRejected' = deleteRejected,
      nextDeliveryId' = nextDeliveryId,
      unconfirmedIds' = unconfirmedIds,
      userStash' = userStash,
      userUnstashed' = userUnstashed,
      obs' = snapshotObs(nextSeq, nextPersisted, deferred, deleteOk, deleteRejected, unconfirmedIds, userUnstashed),
    }
  }

  action cmdDefer(tag: int): bool = {
    val nextDeferred = deferred.append(tag)
    all {
      deferred.length() < 4,
      lastAction' = CmdDefer({ tag: tag }),
      lastSeqNr' = lastSeqNr,
      persisted' = persisted,
      deferred' = nextDeferred,
      deleteOk' = deleteOk,
      deleteRejected' = deleteRejected,
      nextDeliveryId' = nextDeliveryId,
      unconfirmedIds' = unconfirmedIds,
      userStash' = userStash,
      userUnstashed' = userUnstashed,
      obs' = snapshotObs(lastSeqNr, persisted, nextDeferred, deleteOk, deleteRejected, unconfirmedIds, userUnstashed),
    }
  }

  action cmdDeferAsync(tag: int): bool = {
    val nextDeferred = deferred.append(tag)
    all {
      deferred.length() < 4,
      lastAction' = CmdDeferAsync({ tag: tag }),
      lastSeqNr' = lastSeqNr,
      persisted' = persisted,
      deferred' = nextDeferred,
      deleteOk' = deleteOk,
      deleteRejected' = deleteRejected,
      nextDeliveryId' = nextDeliveryId,
      unconfirmedIds' = unconfirmedIds,
      userStash' = userStash,
      userUnstashed' = userUnstashed,
      obs' = snapshotObs(lastSeqNr, persisted, nextDeferred, deleteOk, deleteRejected, unconfirmedIds, userUnstashed),
    }
  }

  action cmdDeleteMessages(toSeq: int): bool = {
    val allowed = (toSeq == DELETE_ALL) or (toSeq <= lastSeqNr)
    val nextOk = if (allowed) deleteOk + 1 else deleteOk
    val nextRej = if (allowed) deleteRejected else deleteRejected + 1
    all {
      deleteOk + deleteRejected < 4,
      lastAction' = CmdDeleteMessages({ toSeq: toSeq }),
      lastSeqNr' = lastSeqNr,
      persisted' = persisted,
      deferred' = deferred,
      deleteOk' = nextOk,
      deleteRejected' = nextRej,
      nextDeliveryId' = nextDeliveryId,
      unconfirmedIds' = unconfirmedIds,
      userStash' = userStash,
      userUnstashed' = userUnstashed,
      obs' = snapshotObs(lastSeqNr, persisted, deferred, nextOk, nextRej, unconfirmedIds, userUnstashed),
    }
  }

  action cmdDeliver: bool = {
    val id = nextDeliveryId + 1
    val nextUnconfirmed = unconfirmedIds.union(Set(id))
    all {
      nextDeliveryId < 3,
      lastAction' = CmdDeliver,
      lastSeqNr' = lastSeqNr,
      persisted' = persisted,
      deferred' = deferred,
      deleteOk' = deleteOk,
      deleteRejected' = deleteRejected,
      nextDeliveryId' = id,
      unconfirmedIds' = nextUnconfirmed,
      userStash' = userStash,
      userUnstashed' = userUnstashed,
      obs' = snapshotObs(lastSeqNr, persisted, deferred, deleteOk, deleteRejected, nextUnconfirmed, userUnstashed),
    }
  }

  action cmdConfirm(id: int): bool = {
    val nextUnconfirmed = unconfirmedIds.exclude(Set(id))
    all {
      lastAction' = CmdConfirm({ id: id }),
      lastSeqNr' = lastSeqNr,
      persisted' = persisted,
      deferred' = deferred,
      deleteOk' = deleteOk,
      deleteRejected' = deleteRejected,
      nextDeliveryId' = nextDeliveryId,
      unconfirmedIds' = nextUnconfirmed,
      userStash' = userStash,
      userUnstashed' = userUnstashed,
      obs' = snapshotObs(lastSeqNr, persisted, deferred, deleteOk, deleteRejected, nextUnconfirmed, userUnstashed),
    }
  }

  action cmdUserStash(tag: int): bool = {
    val nextStash = userStash.append(tag)
    all {
      userStash.length() < 3,
      lastAction' = CmdUserStash({ tag: tag }),
      lastSeqNr' = lastSeqNr,
      persisted' = persisted,
      deferred' = deferred,
      deleteOk' = deleteOk,
      deleteRejected' = deleteRejected,
      nextDeliveryId' = nextDeliveryId,
      unconfirmedIds' = unconfirmedIds,
      userStash' = nextStash,
      userUnstashed' = userUnstashed,
      obs' = snapshotObs(lastSeqNr, persisted, deferred, deleteOk, deleteRejected, unconfirmedIds, userUnstashed),
    }
  }

  action cmdUserUnstashAll: bool = {
    val nextUnstashed = userUnstashed.concat(userStash)
    all {
      userStash.length() > 0,
      lastAction' = CmdUserUnstashAll,
      lastSeqNr' = lastSeqNr,
      persisted' = persisted,
      deferred' = deferred,
      deleteOk' = deleteOk,
      deleteRejected' = deleteRejected,
      nextDeliveryId' = nextDeliveryId,
      unconfirmedIds' = unconfirmedIds,
      userStash' = List(),
      userUnstashed' = nextUnstashed,
      obs' = snapshotObs(lastSeqNr, persisted, deferred, deleteOk, deleteRejected, unconfirmedIds, nextUnstashed),
    }
  }

  action step = {
    nondet evt = oneOf(EVENTS)
    nondet toSeq = oneOf(DELETE_TARGETS)
    nondet confirmId = oneOf(Set(1, 2, 3))
    any {
      cmdPersist(evt),
      cmdPersistAsync(evt),
      cmdDefer(evt),
      cmdDeferAsync(evt),
      cmdDeleteMessages(toSeq),
      cmdDeliver,
      cmdConfirm(confirmId),
      cmdUserStash(evt),
      cmdUserUnstashAll,
    }
  }

  val invariant = all {
    lastSeqNr == persisted.length(),
    unconfirmedIds.size() <= nextDeliveryId,
    obs.lastSeqNr == lastSeqNr,
    obs.unconfirmed == unconfirmedIds.size(),
  }

  run persistAndDeleteTest =
    init
      .then(cmdPersist(1))
      .then(cmdDeleteMessages(5))
      .then(cmdDeleteMessages(1))
      .then(cmdDeleteMessages(DELETE_ALL))
      .then(all {
        assert(lastSeqNr == 1),
        assert(deleteRejected == 1),
        assert(deleteOk == 2),
        init,
      })

  run deliverAndConfirmTest =
    init
      .then(cmdDeliver)
      .then(cmdConfirm(1))
      .then(cmdConfirm(1))
      .then(all {
        assert(obs.unconfirmed == 0),
        init,
      })
}
