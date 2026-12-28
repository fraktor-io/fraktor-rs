// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
//
// Boundary contract for per-future dispatcher tasks backing `ActorContext::pipe_to_self` (#2684).
//
// Pekko v2.0.0:
// - `actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/ActorContextImpl.scala:280-294`
// - `actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:103-118`
//
// Rust-specific note:
// A Scala `Future` pushes completion via `onComplete`; a Rust `Future` requires
// polling on a dispatcher task (`DetachedFuture`). This boundary states the
// invariants that every per-future poll task must keep.
module typed_pipe_to_self_tasks_rules {
  type Contract = {
    lostWake: bool,
    overPolled: bool,
    leakedFuture: bool,
    swallowedRefusal: bool,
  }

  pure val fresh: Contract = {
    lostWake: false,
    overPolled: false,
    leakedFuture: false,
    swallowedRefusal: false,
  }

  pure def observe(
    c: Contract,
    lostWake: bool,
    overPolled: bool,
    leakedFuture: bool,
    swallowedRefusal: bool,
  ): Contract = {
    lostWake: c.lostWake or lostWake,
    overPolled: c.overPolled or overPolled,
    leakedFuture: c.leakedFuture or leakedFuture,
    swallowedRefusal: c.swallowedRefusal or swallowedRefusal,
  }

  pure def contractHolds(c: Contract): bool = and {
    not(c.lostWake),
    not(c.overPolled),
    not(c.leakedFuture),
    not(c.swallowedRefusal),
  }
}
