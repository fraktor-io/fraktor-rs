// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// Pekko v2.0.0 MailboxConfigSpec.scala:43-92,271-329.
// Mailbox.scala:412-439,691-723 and Mailboxes.scala:168-182 use the
// produced queue markers, including MultipleConsumerSemantics on the bounded queue.
// Each observation follows a dispatcher drain. A burst arrives before the
// consumer runs. Each peer replies twice, then stops after sending its reply.
module single_consumer_mailbox {
  type Command = Init | Unbounded | Bounded | Burst | Ping
  var lastAction: Command
  var bounded: bool
  var acceptsUnbounded: bool
  var acceptsBounded: bool
  var rejectsSharing: bool
  var received: List[int]
  var overflow: List[int]
  var stopped: List[bool]

  action init = all {
    lastAction' = Init, bounded' = false, rejectsSharing' = false,
    acceptsUnbounded' = false, acceptsBounded' = false,
    received' = [], overflow' = [], stopped' = [],
  }

  action selectKind(limit: bool): bool = all {
    lastAction == Init,
    lastAction' = if (limit) Bounded else Unbounded,
    bounded' = limit, rejectsSharing' = not(limit),
    acceptsUnbounded' = not(limit), acceptsBounded' = limit,
    received' = [], overflow' = [], stopped' = [],
  }

  action burst = all {
    lastAction == Unbounded or lastAction == Bounded,
    lastAction' = Burst, bounded' = bounded, rejectsSharing' = rejectsSharing,
    acceptsUnbounded' = acceptsUnbounded, acceptsBounded' = acceptsBounded,
    received' = if (bounded) [1] else [1, 2],
    overflow' = if (bounded) [2] else [],
    stopped' = [],
  }

  action ping = all {
    lastAction == Burst,
    lastAction' = Ping, bounded' = bounded, rejectsSharing' = rejectsSharing,
    acceptsUnbounded' = acceptsUnbounded, acceptsBounded' = acceptsBounded,
    received' = received, overflow' = overflow,
    stopped' = [true, true],
  }

  action step = any { selectKind(true), selectKind(false), burst, ping }

  val invariant = all {
    (lastAction == Bounded) implies bounded,
    (lastAction == Unbounded) implies not(bounded),
    (lastAction != Init) implies (acceptsUnbounded == not(bounded) and acceptsBounded == bounded),
    (lastAction != Init) implies (rejectsSharing == not(bounded)),
    (lastAction == Burst or lastAction == Ping) implies
      (received.concat(overflow) == [1, 2] and received.length() == (if (bounded) 1 else 2)),
    (lastAction == Ping) implies (stopped == [true, true]),
  }

  run unboundedTest = init.then(selectKind(false)).then(burst)
    .expect(received == [1, 2] and overflow == []).then(ping).expect(stopped == [true, true])
  run boundedTest = init.then(selectKind(true)).then(burst)
    .expect(received == [1] and overflow == [2]).then(ping).expect(stopped == [true, true])
}
