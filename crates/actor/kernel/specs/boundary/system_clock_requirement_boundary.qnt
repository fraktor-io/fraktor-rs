// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// What the creation of an actor system promises to its caller about the clock: a
// system is refused exactly when it has none, and a refused one leaves nothing
// behind (`crates/actor/kernel/specs/impl/system_clock_requirement_impl.qnt`, #3053).
//
// Every system of Pekko has a clock. Its scheduler reads `System.nanoTime` or the
// override of a subclass
// (`actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:103, 218`,
// v2.0.0), so it has no such refusal. A platform of the port may tell no time.
//
// Pekko: no counterpart.
module system_clock_requirement_rules {
  // fraktor-added: how a creation ends.
  type Outcome = Created | Refused

  // fraktor-added: a flag for each broken promise.
  type Contract = {
    startedWithoutClock: bool,
    refusedWithClock: bool,
    refusalLeftThread: bool,
    refusalLeftReference: bool,
  }

  // fraktor-added: nobody has asked for a system.
  pure val initial: Contract = {
    startedWithoutClock: false,
    refusedWithClock: false,
    refusalLeftThread: false,
    refusalLeftReference: false,
  }

  // fraktor-added: a creation is over. `threads` counts the threads that it leaves,
  // and `isHeld` says whether somebody but the caller still holds the boundary.
  pure def creationEnds(c: Contract, outcome: Outcome, hasClock: bool, threads: int, isHeld: bool): Contract = {
    startedWithoutClock: c.startedWithoutClock or (outcome == Created and not(hasClock)),
    refusedWithClock: c.refusedWithClock or (outcome == Refused and hasClock),
    refusalLeftThread: c.refusalLeftThread or (outcome == Refused and threads > 0),
    refusalLeftReference: c.refusalLeftReference or (outcome == Refused and isHeld),
  }

  // fraktor-added: every promise is kept.
  pure def contractHolds(c: Contract): bool =
    not(c.startedWithoutClock or c.refusedWithClock or c.refusalLeftThread or c.refusalLeftReference)
}
