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

// How SnapshotStore handles load, save (with failure cleanup), delete, and its circuit breaker (#2796, #2673).
//
// Pekko v2.0.0 source:
//   persistence/src/main/scala/org/apache/pekko/persistence/snapshot/SnapshotStore.scala
//     34-41      circuit breaker (max-failures, call-timeout, reset-timeout)
//     50-63      LoadSnapshot: None criteria skips store and breaker; otherwise protected loadAsync
//     65-83      SaveSnapshot: protected saveAsync; SaveSnapshotFailure triggers cleanup deleteAsync
//     85-103     DeleteSnapshot: protected deleteAsync
module persistence_snapshot_store {
  type Action =
    | Init
    | Load({ noneCriteria: bool, succeeds: bool })
    | Save({ succeeds: bool, cleanupSucceeds: bool })
    | Delete({ succeeds: bool })

  pure val MAX_FAILURES = 2

  type StoreState = {
    failures: int,
    storeCalls: int,
    cleanupDeletes: int,
    outcomes: List[str],
  }

  var lastAction: Action
  var store: StoreState
  // Observable state compared during quint-connect replay.
  var storeCalls: int
  var cleanupDeletes: int
  var outcomes: List[str]

  pure def isOpen(s: StoreState): bool = s.failures >= MAX_FAILURES

  pure def recordResult(s: StoreState, succeeds: bool): StoreState =
    if (succeeds) { ...s, failures: 0 }
    else { ...s, failures: s.failures + 1 }

  action become(after: StoreState): bool = all {
    store' = after,
    storeCalls' = after.storeCalls,
    cleanupDeletes' = after.cleanupDeletes,
    outcomes' = after.outcomes,
  }

  action init = all {
    lastAction' = Init,
    become({ failures: 0, storeCalls: 0, cleanupDeletes: 0, outcomes: List() }),
  }

  action load(noneCriteria: bool, succeeds: bool): bool = all {
    lastAction' = Load({ noneCriteria: noneCriteria, succeeds: succeeds }),
    if (noneCriteria)
      become({ ...store, outcomes: store.outcomes.append("load-none") })
    else if (isOpen(store))
      become({ ...store, outcomes: store.outcomes.append("load-open") })
    else {
      val called = { ...store, storeCalls: store.storeCalls + 1 }
      val after = recordResult(called, succeeds)
      val tag = if (succeeds) "load-ok" else "load-err"
      become({ ...after, outcomes: after.outcomes.append(tag) })
    },
  }

  action save(succeeds: bool, cleanupSucceeds: bool): bool = all {
    lastAction' = Save({ succeeds: succeeds, cleanupSucceeds: cleanupSucceeds }),
    if (isOpen(store))
      become({ ...store, outcomes: store.outcomes.append("save-open") })
    else {
      val called = { ...store, storeCalls: store.storeCalls + 1 }
      val after = recordResult(called, succeeds)
      if (succeeds)
        become({ ...after, outcomes: after.outcomes.append("save-ok") })
      else if (isOpen(after))
        become({ ...after, outcomes: after.outcomes.append("save-err") })
      else {
        val afterCleanup = recordResult({ ...after, cleanupDeletes: after.cleanupDeletes + 1 }, cleanupSucceeds)
        become({ ...afterCleanup, outcomes: afterCleanup.outcomes.append("save-err") })
      }
    },
  }

  action deleteSnapshot(succeeds: bool): bool = all {
    lastAction' = Delete({ succeeds: succeeds }),
    if (isOpen(store))
      become({ ...store, outcomes: store.outcomes.append("delete-open") })
    else {
      val called = { ...store, storeCalls: store.storeCalls + 1 }
      val after = recordResult(called, succeeds)
      val tag = if (succeeds) "delete-ok" else "delete-err"
      become({ ...after, outcomes: after.outcomes.append(tag) })
    },
  }

  action step = {
    nondet noneCriteria = oneOf(Set(true, false))
    nondet succeeds = oneOf(Set(true, false))
    nondet cleanupSucceeds = oneOf(Set(true, false))
    any {
      load(noneCriteria, succeeds),
      save(succeeds, cleanupSucceeds),
      deleteSnapshot(succeeds),
    }
  }

  val failuresWithinBounds = store.failures >= 0 and store.failures <= MAX_FAILURES
  val callsNonNegative = store.storeCalls >= 0 and store.cleanupDeletes >= 0
  val cleanupNeverExceedsCalls = store.cleanupDeletes <= store.storeCalls

  val invariant = all {
    failuresWithinBounds,
    callsNonNegative,
    cleanupNeverExceedsCalls,
  }

  run noneCriteriaBypassesStoreAndBreakerTest =
    init
      .then(load(true, false))
      .then(load(false, false))
      .then(load(false, false))
      .then(load(false, true))
      .then(load(true, false))
      .expect(storeCalls == 2 and outcomes == List("load-none", "load-err", "load-err", "load-open", "load-none"))

  run failedSaveCleansUpAndOpensBreakerTest =
    init
      .then(save(true, true))
      .then(save(false, true))
      .then(save(false, false))
      .then(save(true, true))
      .then(deleteSnapshot(true))
      .expect(storeCalls == 3 and cleanupDeletes == 2 and outcomes == List("save-ok", "save-err", "save-err", "save-open", "delete-open"))
}
