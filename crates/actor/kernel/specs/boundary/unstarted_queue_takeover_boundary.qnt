// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// What the senders and the mailbox of a top-level actor rely on while its guardian
// puts the real queue in the place of the one that kept the first messages: no
// message is lost or overtaken, and once the real queue has taken over, a look for
// messages finds all of them there and asks nobody else (#2945,
// `crates/actor/kernel/specs/impl/unstarted_queue_takeover_impl.qnt`). A message that
// the real queue panics at costs only itself. When its report panics as well, those
// behind it are given up (#4012).
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:112-135, actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:224-250, actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:267-317
// spec: actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemSpec.scala:291-296, actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemSpec.scala:325-329
// Differences: none in what is promised. A look before the takeover does not wait for
// the move, as `UnstartedCell.hasMessages` does, so nothing is promised about it.
module unstarted_queue_takeover_rules {
  // fraktor-added: what a look found, and whether it asked the queue of the start.
  type Look = { waiting: int, asksTheStart: bool }

  // fraktor-added: what waits for the actor, the earliest first, how many system
  // messages wait before that, and a flag for each broken promise.
  type Contract = {
    waits: List[int],
    system: int,
    tookOver: bool,
    closed: bool,
    dropped: bool,
    overtaken: bool,
    missed: bool,
    asked: bool,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:216-220
  pure def fresh(kept: List[int]): Contract = {
    waits: kept,
    system: 0,
    tookOver: false,
    closed: false,
    dropped: false,
    overtaken: false,
    missed: false,
    asked: false,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:267-280
  pure def accepts(c: Contract, message: int): Contract = { ...c, waits: c.waits.append(message) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:106
  pure def refuses(c: Contract): Contract = { ...c, dropped: c.dropped or not(c.closed) }

  // The message with `ahead` others before it fails, and is reported.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Dispatch.scala:136-148
  pure def fails(c: Contract, ahead: int): Contract =
    { ...c, waits: c.waits.slice(0, ahead).concat(c.waits.slice(ahead + 1, c.waits.length())) }

  // The report of a failed send panics, and only the `ahead` messages sent before it still wait.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:242-249
  pure def givesUp(c: Contract, ahead: int): Contract = { ...c, waits: c.waits.slice(0, ahead) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:292-303
  pure def acceptsSystem(c: Contract): Contract = { ...c, system: c.system + 1 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:247-249
  pure def takesOver(c: Contract): Contract = { ...c, tookOver: true }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:303-347
  pure def handlesSystem(c: Contract): Contract = { ...c, system: 0 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:242-246
  pure def handles(c: Contract, message: int): Contract = {
    ...c,
    waits: if (c.waits.length() == 0) [] else c.waits.tail(),
    overtaken: c.overtaken or c.system > 0 or c.waits.length() == 0 or c.waits.head() != message,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:354-370
  pure def closes(c: Contract): Contract = { ...c, waits: [], system: 0, closed: true }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:309-317
  pure def looks(c: Contract, look: Look): Contract = {
    ...c,
    missed: c.missed or (c.tookOver and look.waiting != c.waits.length()),
    asked: c.asked or (c.tookOver and look.asksTheStart),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:210-213
  pure def contractHolds(c: Contract): bool = not(c.dropped or c.overtaken or c.missed or c.asked)
}
