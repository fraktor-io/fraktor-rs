// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// The startup of a multi-node test, as the clients of the controller see it: they wait until all
// participants have registered, and a name that is taken ends the startup for all of them.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Conductor.scala:436-505
// spec: remote-tests/src/test/scala/org/apache/pekko/remote/testconductor/BarrierSpec.scala:269-480
// Differences: none.
//
// `remote_testconductor_barrier_contract.qnt` has the barriers, and what a duplicate does to them.
//
// Left out: two roles with one connection, and the requests for the address of a client.
module remote_testconductor_startup_contract {
  // fraktor-added: the roles of one run of the model.
  pure val NODES = Set("a", "b", "c")

  // A second client with the name of a role has another connection, or the same one again.
  // fraktor-added: the connections with which each role registers.
  pure val CONNECTIONS = Map("a" -> Set("a1", "a2"), "b" -> Set("b1", "b2"), "c" -> Set("c1", "c2"))

  // fraktor-added: all connections.
  pure val LINKS = Set("a1", "a2", "b1", "b2", "c1", "c2")

  // fraktor-added: how many participants a test waits for.
  pure val PARTICIPANTS = Set(1, 2, 3)

  // fraktor-added: what each connection has heard after a step that tells nobody.
  pure val NOBODY: str -> int = LINKS.mapBy(link => 0)

  // Also Conductor.scala:436.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Conductor.scala:473
  type State = {
    // The participants to wait for, or 0 once the startup is over.
    participants: int,
    // The connection of each registered role.
    nodes: str -> str,
    // How often the last step has told each connection to start.
    done: str -> int,
    // How often the last step has told each connection that the startup has failed.
    rejected: str -> int,
  }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: each of `links` is told once.
  pure def toldTo(links: Set[str]): str -> int = LINKS.mapBy(link => if (link.in(links)) 1 else 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Conductor.scala:436
  pure def waitingFor(participants: int): State =
    { participants: participants, nodes: Map(), done: NOBODY, rejected: NOBODY }

  // fraktor-added: a step tells only its own results.
  pure def quiet(s: State): State = { ...s, done: NOBODY, rejected: NOBODY }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Conductor.scala:487
  pure def linksOf(nodes: str -> str): Set[str] = nodes.keys().map(node => nodes.get(node))

  // During the startup the registered clients are told, and the new one in any case. A client that
  // registers again with its own connection is told twice.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Conductor.scala:485-491
  pure def duplicateIn(s: State, link: str): State = {
    val waiting = if (s.participants > 0) linksOf(s.nodes) else Set()
    val told = LINKS.mapBy(l => (if (l.in(waiting)) 1 else 0) + (if (l == link) 1 else 0))
    { ...s, participants: 0, rejected: told }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Conductor.scala:492-498
  pure def newIn(s: State, node: str, link: str): State = {
    val nodes = s.nodes.put(node, link)
    if (s.participants == 0) { ...s, nodes: nodes, done: toldTo(Set(link)) }
    else if (nodes.keys().size() == s.participants)
      { ...s, participants: 0, nodes: nodes, done: toldTo(linksOf(nodes)) }
    else { ...s, nodes: nodes }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Conductor.scala:483-498
  pure def registeredIn(s: State, node: str, link: str): State =
    if (node.in(s.nodes.keys())) duplicateIn(s, link) else newIn(s, node, link)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Conductor.scala:503-505
  pure def disconnectedIn(s: State, node: str): State =
    { ...s, nodes: s.nodes.keys().exclude(Set(node)).mapBy(other => s.nodes.get(other)) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Conductor.scala:436
  action init: bool = {
    nondet participants = PARTICIPANTS.oneOf()
    state' = waitingFor(participants)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Conductor.scala:483-498
  action register: bool = {
    nondet node = NODES.oneOf()
    nondet link = CONNECTIONS.get(node).oneOf()
    state' = registeredIn(quiet(state), node, link)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Conductor.scala:503-505
  action disconnect: bool = {
    nondet node = NODES.oneOf()
    state' = disconnectedIn(quiet(state), node)
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { register, disconnect }

  // fraktor-added: negative control, a client that starts before all participants are there.
  action mutantReleaseEarly: bool = {
    nondet node = NODES.oneOf()
    nondet link = CONNECTIONS.get(node).oneOf()
    val after = registeredIn(quiet(state), node, link)
    state' = if (state.participants > 0 and after.participants > 0) { ...after, done: toldTo(Set(link)) } else after
  }

  // fraktor-added: next-state relation with `mutantReleaseEarly`.
  action mutantReleaseEarlyStep: bool = any { mutantReleaseEarly, disconnect }

  // fraktor-added: negative control, a release that forgets the participants that wait.
  action mutantReleaseLastOnly: bool = {
    nondet node = NODES.oneOf()
    nondet link = CONNECTIONS.get(node).oneOf()
    val after = registeredIn(quiet(state), node, link)
    state' = if (state.participants > 0 and after.done != NOBODY) { ...after, done: toldTo(Set(link)) } else after
  }

  // fraktor-added: next-state relation with `mutantReleaseLastOnly`.
  action mutantReleaseLastOnlyStep: bool = any { mutantReleaseLastOnly, disconnect }

  // fraktor-added: negative control, a duplicate during the startup that the waiting participants do not hear of.
  action mutantRejectNewOnly: bool = {
    nondet node = NODES.oneOf()
    nondet link = CONNECTIONS.get(node).oneOf()
    val after = registeredIn(quiet(state), node, link)
    state' = if (state.participants > 0 and after.rejected != NOBODY) { ...after, rejected: toldTo(Set(link)) } else after
  }

  // fraktor-added: next-state relation with `mutantRejectNewOnly`.
  action mutantRejectNewOnlyStep: bool = any { mutantRejectNewOnly, disconnect }

  // fraktor-added: negative control, a duplicate after the startup that is not told.
  action mutantDuplicateIsSilent: bool = {
    nondet node = NODES.oneOf()
    nondet link = CONNECTIONS.get(node).oneOf()
    val after = registeredIn(quiet(state), node, link)
    state' = if (state.participants == 0) { ...after, rejected: NOBODY } else after
  }

  // fraktor-added: next-state relation with `mutantDuplicateIsSilent`.
  action mutantDuplicateIsSilentStep: bool = any { mutantDuplicateIsSilent, disconnect }

  // fraktor-added: negative control, a startup that goes on after a duplicate.
  action mutantStartupGoesOn: bool = {
    nondet node = NODES.oneOf()
    nondet link = CONNECTIONS.get(node).oneOf()
    val after = registeredIn(quiet(state), node, link)
    state' = if (after.rejected != NOBODY) { ...after, participants: state.participants } else after
  }

  // fraktor-added: next-state relation with `mutantStartupGoesOn`.
  action mutantStartupGoesOnStep: bool = any { mutantStartupGoesOn, disconnect }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Conductor.scala:494-497
  val startupWaitsForSomebody: bool =
    state.participants > 0 implies state.nodes.keys().size() < state.participants

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Conductor.scala:493-497
  val nobodyStartsEarly: bool =
    state.participants > 0 implies state.done == NOBODY and state.rejected == NOBODY

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Conductor.scala:493-495
  val onlyClientsStart: bool =
    LINKS.forall(link => state.done.get(link) > 0 implies link.in(linksOf(state.nodes)))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Conductor.scala:485-498
  val startsOrFails: bool = state.done == NOBODY or state.rejected == NOBODY

  // fraktor-added: entry point for bounded verification.
  val invariant: bool = and {
    startupWaitsForSomebody,
    nobodyStartsEarly,
    onlyClientsStart,
    startsOrFails,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote-tests/src/test/scala/org/apache/pekko/remote/testconductor/BarrierSpec.scala:482-495
  run lastParticipantReleasesAllTest = (state' = waitingFor(2))
    .then(state' = registeredIn(quiet(state), "a", "a1"))
    .expect(state.done == NOBODY and invariant)
    .then(state' = registeredIn(quiet(state), "b", "b1"))
    .expect(state.done == toldTo(Set("a1", "b1")) and state.participants == 0 and invariant)
    .then(state' = registeredIn(quiet(state), "c", "c1"))
    .expect(state.done == toldTo(Set("c1")) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote-tests/src/test/scala/org/apache/pekko/remote/testconductor/BarrierSpec.scala:452-464
  run duplicateDuringStartupTest = (state' = waitingFor(2))
    .then(state' = registeredIn(quiet(state), "a", "a1"))
    .then(state' = registeredIn(quiet(state), "a", "a2"))
    .expect(state.rejected == toldTo(Set("a1", "a2")) and state.done == NOBODY and invariant)
    .then(state' = registeredIn(quiet(state), "b", "b1"))
    .expect(state.done == toldTo(Set("b1")) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote-tests/src/test/scala/org/apache/pekko/remote/testconductor/BarrierSpec.scala:466-480
  run duplicateAfterStartupTest = (state' = waitingFor(1))
    .then(state' = registeredIn(quiet(state), "a", "a1"))
    .expect(state.done == toldTo(Set("a1")) and invariant)
    .then(state' = registeredIn(quiet(state), "a", "a2"))
    .expect(state.rejected == toldTo(Set("a2")) and invariant)

  // Also Conductor.scala:494.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Conductor.scala:503-505
  run lostParticipantIsMissingAgainTest = (state' = waitingFor(2))
    .then(state' = registeredIn(quiet(state), "a", "a1"))
    .then(state' = disconnectedIn(quiet(state), "a"))
    .then(state' = registeredIn(quiet(state), "b", "b1"))
    .expect(state.done == NOBODY and state.participants == 2 and invariant)
}
