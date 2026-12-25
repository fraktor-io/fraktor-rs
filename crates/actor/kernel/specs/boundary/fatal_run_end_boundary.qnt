// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
//
// Copyright (c) 2026 fraktor-rs contributors
//
// Contract rule for the end of a system after a fatal error (#2612, Apache Pekko
// v2.0.0 `actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:875-898`,
// `:1120-1135`, `:1335-1363`):
//   - Whoever ends the system, and whenever, `postStop` of an actor and a
//     termination callback run once each. Before the end neither runs.
module fatal_run_end_rules {
  type Contract = {
    closed: bool,
    postStops: int,
    callbacksRan: int,
  }

  pure val fresh: Contract = {
    closed: false,
    postStops: 0,
    callbacksRan: 0,
  }

  pure def ends(c: Contract): Contract = {
    closed: true,
    postStops: c.postStops + 1,
    callbacksRan: c.callbacksRan + 1,
  }

  pure def contractHolds(c: Contract): bool = {
    val expected = if (c.closed) 1 else 0
    c.postStops == expected and c.callbacksRan == expected
  }
}
