// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// What another thread may be told when it asks whether a reference has ended (#2455, #2574).
// The rules are the same for an ordinary actor and for a guardian.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/actor/dungeon/Dispatch.scala:71, actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:142, actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:247-276, actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:545-606
// spec: actor-tests/src/test/scala/org/apache/pekko/actor/DeathWatchSpec.scala:209, actor-tests/src/test/scala/org/apache/pekko/actor/SupervisorMiscSpec.scala:98
// Differences: a forced end of the system closes a mailbox while code of its actor runs. The actor
// then lives until that code returns. Pekko has no such end (#102).
module actor_liveness_rules {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:247-276
  type Life = {
    // Its mailbox is open, or code of it runs.
    canAct: bool,
    // Whoever is told of its end has been told, or nobody is left to be told.
    over: bool,
  }

  // fraktor-added: what the askers of one reference have heard. Each broken promise stays noted.
  type Answers = {
    saidEnded: bool,
    endedWhileItCanAct: bool,
    liveWhenOver: bool,
    endTakenBack: bool,
  }

  // fraktor-added: the actor that is asked about, and the guardian `/user` above it.
  type Contract = { actor: Answers, guardian: Answers }

  // fraktor-added: nobody has asked yet.
  pure val unasked: Answers =
    { saidEnded: false, endedWhileItCanAct: false, liveWhenOver: false, endTakenBack: false }

  // fraktor-added: nobody has asked about either reference yet.
  pure val fresh: Contract = { actor: unasked, guardian: unasked }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Dispatch.scala:71
  pure def asked(before: Answers, life: Life, live: bool): Answers = {
    saidEnded: before.saidEnded or not(live),
    endedWhileItCanAct: before.endedWhileItCanAct or (life.canAct and not(live)),
    liveWhenOver: before.liveWhenOver or (life.over and live),
    endTakenBack: before.endTakenBack or (before.saidEnded and live),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:199-210
  pure def keepsItsWord(answers: Answers): bool = and {
    not(answers.endedWhileItCanAct),
    not(answers.liveWhenOver),
    not(answers.endTakenBack),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:545-606
  pure def contractHolds(c: Contract): bool = and {
    keepsItsWord(c.actor),
    keepsItsWord(c.guardian),
  }
}
