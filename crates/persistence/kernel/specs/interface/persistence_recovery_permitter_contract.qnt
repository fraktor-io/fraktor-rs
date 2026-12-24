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
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

// How RecoveryPermitter grants, queues, and reclaims recovery permits (#2796, #2488).
//
// Pekko v2.0.0 source:
//   persistence/src/main/scala/org/apache/pekko/persistence/RecoveryPermitter.scala
//     46-97      maxPermits bound, FIFO pendingBuffer, watch on request, unwatch on return,
//                Terminated removes pending request or returns held permit
//   persistence/src/main/scala/org/apache/pekko/persistence/Persistence.scala
//     229-232    /system/recoveryPermitter created with max-concurrent-recoveries
module persistence_recovery_permitter {
  type Action =
    | Init
    | Request({ actor: int })
    | Return({ actor: int })
    | Terminate({ actor: int })

  pure val MAX_PERMITS = 2
  pure val ACTORS = Set(1, 2, 3, 4)

  type Permitter = {
    used: int,
    holders: Set[int],
    pending: List[int],
    granted: List[int],
  }

  var lastAction: Action
  var permitter: Permitter
  // Observable state compared during quint-connect replay.
  var granted: List[int]

  pure def pendingSet(p: Permitter): Set[int] =
    p.pending.foldl(Set(), (acc, a) => acc.union(Set(a)))

  pure def knownActors(p: Permitter): Set[int] =
    p.holders.union(pendingSet(p))

  pure def grantNext(p: Permitter): Permitter =
    if (p.pending.length() == 0) p
    else {
      val first = p.pending[0]
      val rest = p.pending.slice(1, p.pending.length())
      {
        used: p.used + 1,
        holders: p.holders.union(Set(first)),
        pending: rest,
        granted: p.granted.append(first),
      }
    }

  pure def releasePermit(p: Permitter, actor: int): Permitter = {
    val released = {
      ...p,
      used: p.used - 1,
      holders: p.holders.exclude(Set(actor)),
    }
    grantNext(released)
  }

  action become(after: Permitter): bool = all {
    permitter' = after,
    granted' = after.granted,
  }

  action init = all {
    lastAction' = Init,
    become({ used: 0, holders: Set(), pending: List(), granted: List() }),
  }

  action request(actor: int): bool = all {
    not(knownActors(permitter).contains(actor)),
    lastAction' = Request({ actor: actor }),
    if (permitter.used >= MAX_PERMITS)
      become({ ...permitter, pending: permitter.pending.append(actor) })
    else
      become({
        ...permitter,
        used: permitter.used + 1,
        holders: permitter.holders.union(Set(actor)),
        granted: permitter.granted.append(actor),
      }),
  }

  action returnPermit(actor: int): bool = all {
    permitter.holders.contains(actor),
    lastAction' = Return({ actor: actor }),
    become(releasePermit(permitter, actor)),
  }

  action terminate(actor: int): bool = all {
    knownActors(permitter).contains(actor),
    lastAction' = Terminate({ actor: actor }),
    if (pendingSet(permitter).contains(actor))
      become({ ...permitter, pending: permitter.pending.select(a => a != actor) })
    else
      become(releasePermit(permitter, actor)),
  }

  action step = {
    nondet actor = oneOf(ACTORS)
    any {
      request(actor),
      returnPermit(actor),
      terminate(actor),
    }
  }

  val usedWithinBounds = permitter.used >= 0 and permitter.used <= MAX_PERMITS
  val usedMatchesHolders = permitter.used == permitter.holders.size()
  val noWaitingWhileFree = permitter.pending.length() > 0 implies permitter.used == MAX_PERMITS
  val disjointHoldersAndPending = permitter.holders.intersect(pendingSet(permitter)).size() == 0

  val invariant = all {
    usedWithinBounds,
    usedMatchesHolders,
    noWaitingWhileFree,
    disjointHoldersAndPending,
  }

  run fifoGrantAndReturnTest =
    init
      .then(request(1))
      .then(request(2))
      .then(request(3))
      .then(request(4))
      .then(returnPermit(2))
      .then(returnPermit(1))
      .then(returnPermit(3))
      .then(returnPermit(4))
      .expect(granted == List(1, 2, 3, 4) and permitter.used == 0)

  run terminatePendingDoesNotFreePermitTest =
    init
      .then(request(1))
      .then(request(2))
      .then(request(3))
      .then(request(4))
      .then(terminate(3))
      .then(returnPermit(1))
      .then(returnPermit(2))
      .then(returnPermit(4))
      .expect(granted == List(1, 2, 4) and permitter.used == 0)

  run terminateHolderFreesPermitTest =
    init
      .then(request(1))
      .then(request(2))
      .then(request(3))
      .then(terminate(1))
      .then(returnPermit(2))
      .then(returnPermit(3))
      .expect(granted == List(1, 2, 3) and permitter.used == 0)
}
