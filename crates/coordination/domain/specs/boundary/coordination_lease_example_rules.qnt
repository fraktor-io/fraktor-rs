// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// What the leases of the `coordination_lease_lifecycle` example promise to their owners: one owner at a
// time holds the lease, and the callback of its last acquire is called when it loses the lease.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: coordination/src/main/scala/org/apache/pekko/coordination/lease/scaladsl/Lease.scala:21-63
// spec: no counterpart.
// Differences: none.
module coordination_lease_example_rules {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/scala/org/apache/pekko/coordination/lease/scaladsl/Lease.scala:32
  type Holder = Nobody | Owner1 | Owner2

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/scala/org/apache/pekko/coordination/lease/scaladsl/Lease.scala:48
  type Callback = NoCallback | CallbackA | CallbackB

  // fraktor-added: how the last step ended. The caller of an `Unread` one has dropped the future without a
  // poll. `Lost` and `NobodyLost` are the ends of a revocation.
  type Answer = NotAsked | Unread | Granted | Refused | Released | Lost | NobodyLost

  // fraktor-added: `watching` is the callback that the holder has passed last, `called` the one that the last
  // step has called, and `broken` notes a broken promise.
  type Contract = { holder: Holder, watching: Callback, called: Callback, answer: Answer, broken: bool }

  // fraktor-added: nobody has acquired the lease.
  pure val initial: Contract =
    { holder: Nobody, watching: NoCallback, called: NoCallback, answer: NotAsked, broken: false }

  // fraktor-added: what the caller learns, who may have dropped the future.
  pure def told(answer: Answer, waits: bool): Answer = if (waits) answer else Unread

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/scala/org/apache/pekko/coordination/lease/scaladsl/Lease.scala:24-25
  pure def grants(c: Contract, owner: Holder, callback: Callback, waits: bool): Contract = {
    holder: owner,
    watching: callback,
    called: NoCallback,
    answer: told(Granted, waits),
    broken: c.broken or (c.holder != Nobody and c.holder != owner),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/scala/org/apache/pekko/coordination/lease/scaladsl/Lease.scala:27-28
  pure def refuses(c: Contract, owner: Holder, waits: bool): Contract = {
    ...c,
    called: NoCallback,
    answer: told(Refused, waits),
    broken: c.broken or c.holder == Nobody or c.holder == owner,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/scala/org/apache/pekko/coordination/lease/scaladsl/Lease.scala:32-33
  pure def releases(c: Contract, owner: Holder, waits: bool): Contract = {
    ...c,
    holder: if (c.holder == owner) Nobody else c.holder,
    watching: if (c.holder == owner) NoCallback else c.watching,
    called: NoCallback,
    answer: told(Released, waits),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/scala/org/apache/pekko/coordination/lease/scaladsl/Lease.scala:42-44
  pure def loses(c: Contract, called: Callback): Contract = {
    holder: Nobody,
    watching: NoCallback,
    called: called,
    answer: if (c.holder == Nobody) NobodyLost else Lost,
    broken: c.broken or called != c.watching,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/scala/org/apache/pekko/coordination/lease/scaladsl/Lease.scala:56-57
  pure def contractHolds(c: Contract, holder: Holder): bool = and {
    not(c.broken),
    c.holder == holder,
  }
}
