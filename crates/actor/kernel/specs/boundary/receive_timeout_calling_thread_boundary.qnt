// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
//
// Contract rules for calling-thread receive-timeout look booking
// (`crates/actor/kernel/specs/impl/receive_timeout_calling_thread_impl.qnt`, #2519,
// Apache Pekko v2.0.0 `actor/dungeon/ReceiveTimeout.scala:74-78`).
module receive_timeout_calling_thread_rules {
  type Contract = {
    drivesItself: bool,
    timeoutSet: bool,
    lookBooked: bool,
    fired: bool,
  }

  pure def fresh(drivesItself: bool): Contract = {
    drivesItself: drivesItself,
    timeoutSet: false,
    lookBooked: false,
    fired: false,
  }

  pure def observe(
    c: Contract,
    timeoutSet: bool,
    lookBooked: bool,
    fired: bool,
  ): Contract = {
    ...c,
    timeoutSet: timeoutSet,
    lookBooked: lookBooked,
    fired: fired,
  }

  pure def contractHolds(c: Contract): bool = all {
    (c.drivesItself and c.timeoutSet and not(c.fired)) implies c.lookBooked,
    not(c.drivesItself) implies not(c.lookBooked),
  }
}
