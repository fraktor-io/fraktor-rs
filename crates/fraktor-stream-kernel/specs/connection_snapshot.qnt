// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

// Clean-room Quint model of the state a diagnostic snapshot shows for one
// connection, `ConnectionSnapshotState`
// (crates/fraktor-stream-kernel/src/kernel/interpreter/connection_snapshot_state.rs),
// written from Apache Pekko v2.0.0:
// - `stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:944-984`
//   (`toSnapshot`): `InReady | Pushing` shows `ShouldPull`, `OutReady | Pulling`
//   shows `ShouldPush`, and a connection with a closed side shows `Closed`.
// - `stream/src/main/scala/org/apache/pekko/stream/snapshot/MaterializerState.scala:160-164`.
//
// The snapshot is not a machine of its own: it is read from the port state,
// which `port_protocol.qnt` models with its delivery and chasing. This spec
// keeps one connection, its phase and its closed sides, and the snapshot of
// it after every call of the port API.
// spec-kind: interface
module connection_snapshot {
  // "Fixed", or the name of a broken snapshot: "BugClosedShowsPhase",
  // "BugPushingShouldPush" or "BugPullingShouldPull". A misspelt name breaks
  // nothing, so its negative control fails.
  pure val BUG: str = "Fixed"

  // The port phase, as `PortPhase` names it.
  var phase: str
  var inClosed: bool
  var outClosed: bool
  // What the snapshot shows for the connection.
  var snapshot: str

  // `GraphInterpreter::to_snapshot` for one connection.
  pure def snapshotOf(bug: str, p: str, inC: bool, outC: bool): str =
    if ((inC or outC) and bug != "BugClosedShowsPhase") "Closed"
    else if (p == "InReady") "ShouldPull"
    else if (p == "Pushing") (if (bug == "BugPushingShouldPush") "ShouldPush" else "ShouldPull")
    else if (p == "Pulling") (if (bug == "BugPullingShouldPull") "ShouldPull" else "ShouldPush")
    else "ShouldPush"

  action moveTo(p: str, inC: bool, outC: bool): bool = all {
    phase' = p,
    inClosed' = inC,
    outClosed' = outC,
    snapshot' = snapshotOf(BUG, p, inC, outC),
  }

  action init: bool = all {
    phase' = "InReady",
    inClosed' = false,
    outClosed' = false,
    snapshot' = snapshotOf(BUG, "InReady", false, false),
  }

  // GraphStage.scala:735-752 (`pull`).
  action pullIn: bool = all { phase == "InReady", not(inClosed), not(outClosed), moveTo("Pulling", inClosed, outClosed) }

  // GraphInterpreter.scala:870-935 (`processPull`).
  action deliverPull: bool = all { phase == "Pulling", not(inClosed), not(outClosed), moveTo("OutReady", inClosed, outClosed) }

  // GraphStage.scala:872-893 (`push`).
  action pushOut: bool = all { phase == "OutReady", not(inClosed), not(outClosed), moveTo("Pushing", inClosed, outClosed) }

  // GraphInterpreter.scala:870-935 (`processPush`).
  action deliverPush: bool = all { phase == "Pushing", not(inClosed), not(outClosed), moveTo("InReady", inClosed, outClosed) }

  // GraphInterpreter.scala:646-728 (`complete`): the outlet's side closes.
  action completeOut: bool = all { not(outClosed), moveTo(phase, inClosed, true) }

  // GraphInterpreter.scala:646-728 (`cancel`): the inlet's side closes.
  action cancelIn: bool = all { not(inClosed), moveTo(phase, true, outClosed) }

  action step: bool = any {
    pullIn,
    deliverPull,
    pushOut,
    deliverPush,
    completeOut,
    cancelIn,
  }

  // --- Invariants ---

  // A connection with a closed side shows `Closed`.
  val closedConnectionShowsClosed: bool = (inClosed or outClosed) == (snapshot == "Closed")

  // An open connection shows who is expected to act next: downstream pulls
  // in `InReady` and `Pushing`, upstream pushes in `OutReady` and `Pulling`.
  val openConnectionShowsItsNextActor: bool =
    not(inClosed or outClosed) implies
      (snapshot == (if (phase == "InReady" or phase == "Pushing") "ShouldPull" else "ShouldPush"))

  val invariant: bool = closedConnectionShowsClosed and openConnectionShowsItsNextActor

  // --- Positive runs ---

  // One element passes and upstream completes.
  run pullPushThenCompleteTest =
    init
      .expect(invariant and snapshot == "ShouldPull")
      .then(pullIn)
      .expect(invariant and snapshot == "ShouldPush")
      .then(deliverPull)
      .expect(invariant and snapshot == "ShouldPush")
      .then(pushOut)
      .expect(invariant and snapshot == "ShouldPull")
      .then(deliverPush)
      .expect(invariant and snapshot == "ShouldPull")
      .then(completeOut)
      .expect(invariant and snapshot == "Closed")

  // Downstream cancels while a pull is in flight.
  run cancelWhilePullingTest =
    init
      .then(pullIn)
      .then(cancelIn)
      .expect(invariant and snapshot == "Closed" and phase == "Pulling")

  // Upstream completes while a push is in flight.
  run completeWhilePushingTest =
    init
      .then(pullIn)
      .then(deliverPull)
      .then(pushOut)
      .then(completeOut)
      .expect(invariant and snapshot == "Closed")

  // --- Negative controls (broken snapshots must violate `invariant`) ---

  run bugClosedShowsPhaseViolatesInvariantTest =
    init
      .then(pullIn)
      .expect(snapshotOf("BugClosedShowsPhase", phase, true, outClosed) == "ShouldPush")

  run bugPushingShouldPushViolatesInvariantTest =
    init
      .then(pullIn)
      .then(deliverPull)
      .then(pushOut)
      .expect(snapshotOf("BugPushingShouldPush", phase, inClosed, outClosed) == "ShouldPush")

  run bugPullingShouldPullViolatesInvariantTest =
    init
      .then(pullIn)
      .expect(snapshotOf("BugPullingShouldPull", phase, inClosed, outClosed) == "ShouldPull")
}
