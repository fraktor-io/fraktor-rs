// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// The remote daemon: which deployments of other nodes it accepts, whom it watches for their
// children, and when it tells the terminator that no child is left.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: remote/src/main/scala/org/apache/pekko/remote/RemoteDaemon.scala:73-283, actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:779-827, actor/src/main/scala/org/apache/pekko/util/LockUtil.scala:21-125
// spec: remote/src/test/scala/org/apache/pekko/remote/classic/RemoteDeploymentAllowListSpec.scala:132-164, remote/src/test/scala/org/apache/pekko/remote/artery/RemoteDeploymentSpec.scala:105-181
// Differences: none.
//
// The hook is done when the table of children is empty, and not when every child has ended: the end
// of a supervisor empties its part of the table at once, and each child that ends later reports again.
//
// A creation holds the `terminating` switch, so it has a start and an end here. A hook of another thread
// waits for the end. A selection and the loss of an address take no switch.
//
// Left out: a child that takes the name of one that still runs, a selection below a child, and a hook
// that the creation itself sends. The model has the ends of children and supervisors only between two
// creations, as they wait for the switch like the hook. The place of the daemon at `/remote` and its
// subscription to the `AddressTerminatedTopic` belong to the provider (#453,
// `docs/pekko-differences/453-remote-daemon.yaml`).
module remote_system_daemon_contract {
  // fraktor-added: bound of the children in one run of the model.
  pure val CHILDREN = Set(1, 2, 3)

  // fraktor-added: two supervisors, each on a node of its own.
  type Supervisor = West | East

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteDaemon.scala:165-193
  type Trust = Open | Listed | Untrusted

  // `Misplaced` asks for a path that does not begin with `remote`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteDaemon.scala:169-277
  type Request = ListedClass | OtherClass | Misplaced

  // What the last message came to.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteDaemon.scala:169-277
  type Outcome =
    Quiet | Created | Failed | Unwound | RefusedUntrusted | RefusedClass | RefusedPath | RefusedTerminating |
    Reached | Missed

  // How a creation ends. A child can have ended when it is watched (`Ended`). An exception is logged,
  // and a fatal error goes on to the sender.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteDaemon.scala:239-271
  type Ending = Made | Ended | Refused | Fatal

  // fraktor-added: the table of children, the actors behind it, and what the others have been told.
  type State = {
    trust: Trust,
    // The children in the table that nobody has told to stop.
    running: Set[int],
    // The children in the table that have been told to stop, and have not ended.
    stopping: Set[int],
    // The children that left the table with their supervisor, and have not ended.
    orphaned: Set[int],
    // The child that is being created, while the switch is held for it.
    creating: Set[int],
    // Whether a termination hook waits for the switch.
    hookWaits: bool,
    watched: Set[Supervisor],
    terminating: bool,
    hookDones: int,
    outcome: Outcome,
  }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: the first two children come from one node, the third one from another.
  pure def supervisorOf(child: int): Supervisor = if (child == 3) East else West

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteDaemon.scala:88
  pure def table(s: State): Set[int] = s.running.union(s.stopping)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteDaemon.scala:84-91
  pure def started(trust: Trust): State = {
    trust: trust, running: Set(), stopping: Set(), orphaned: Set(), creating: Set(),
    hookWaits: false, watched: Set(), terminating: false, hookDones: 0, outcome: Quiet,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteDaemon.scala:279-281
  pure def reported(s: State): State =
    if (s.terminating and table(s) == Set()) { ...s, hookDones: s.hookDones + 1 } else s

  // The refusals in the order in which the daemon looks for them.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteDaemon.scala:173-277
  pure def verdict(s: State, request: Request): Outcome =
    if (s.trust == Untrusted) RefusedUntrusted
    else if (s.trust == Listed and request == OtherClass) RefusedClass
    else if (request == Misplaced) RefusedPath
    else if (s.terminating) RefusedTerminating
    else Created

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteDaemon.scala:256-271
  pure def deployed(s: State, child: int): State = {
    ...s, running: s.running.union(Set(child)), watched: s.watched.union(Set(supervisorOf(child))), outcome: Created,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteDaemon.scala:243-277
  pure def asked(s: State, child: int, request: Request): State =
    if (verdict(s, request) == Created) deployed(s, child) else { ...s, outcome: verdict(s, request) }

  // The daemon watches a supervisor as long as the table has a child of it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteDaemon.scala:147-153
  pure def ended(s: State, child: int): State = {
    val left = {
      ...s, running: s.running.exclude(Set(child)), stopping: s.stopping.exclude(Set(child)),
      orphaned: s.orphaned.exclude(Set(child)), outcome: Quiet,
    }
    val watched =
      if (table(s).contains(child)) table(left).map(c => supervisorOf(c)) else s.watched
    reported({ ...left, watched: watched })
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteDaemon.scala:154-165
  pure def supervisorLost(s: State, supervisor: Supervisor): State = {
    val children = table(s).filter(c => supervisorOf(c) == supervisor)
    val left = {
      ...s, running: s.running.exclude(children), stopping: s.stopping.exclude(children),
      orphaned: s.orphaned.union(children), watched: s.watched.exclude(Set(supervisor)), outcome: Quiet,
    }
    if (children == Set()) left else reported(left)
  }

  // Only the first hook counts. It reports before it stops the children.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteDaemon.scala:224-228
  pure def hooked(s: State): State =
    if (s.terminating) { ...s, outcome: Quiet }
    else {
      val switched = reported({ ...s, terminating: true, outcome: Quiet })
      { ...switched, running: Set(), stopping: table(s) }
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteDaemon.scala:256-271
  pure def creationEnded(s: State, child: int, ending: Ending): State = {
    val free = { ...s, creating: Set(), hookWaits: false }
    val done = match ending {
      | Made => deployed(free, child)
      | Ended => { ...ended(deployed(free, child), child), outcome: Created }
      | Refused => { ...free, outcome: Failed }
      | Fatal => { ...free, outcome: Unwound }
    }
    if (s.hookWaits) { ...hooked(done), outcome: done.outcome } else done
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteDaemon.scala:230-234
  pure def addressLost(s: State, supervisor: Supervisor): State = {
    val children = s.running.filter(c => supervisorOf(c) == supervisor)
    { ...s, running: s.running.exclude(children), stopping: s.stopping.union(children), outcome: Quiet }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteDaemon.scala:195-220
  pure def selected(s: State, child: int): State =
    { ...s, outcome: if (table(s).contains(child)) Reached else Missed }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteDaemon.scala:73-91
  action init: bool = {
    nondet trust = Set(Open, Listed, Untrusted).oneOf()
    state' = started(trust)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteDaemon.scala:171-193
  action deploy: bool = {
    nondet child = CHILDREN.oneOf()
    nondet request = Set(ListedClass, OtherClass, Misplaced).oneOf()
    all {
      state.creating == Set(),
      not(table(state).union(state.orphaned).contains(child)),
      state' = asked(state, child, request),
    }
  }

  // The switch is taken for a deployment that nothing refuses.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteDaemon.scala:256-266
  action creationStarts: bool = {
    nondet child = CHILDREN.oneOf()
    all {
      state.creating == Set(),
      not(table(state).union(state.orphaned).contains(child)),
      verdict(state, ListedClass) == Created,
      state' = { ...state, creating: Set(child), outcome: Quiet },
    }
  }

  // The switch is free again however the creation ends, and a hook that waits for it runs.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteDaemon.scala:239-271
  action creationEnds: bool = {
    nondet child = CHILDREN.oneOf()
    nondet ending = Set(Made, Ended, Refused, Fatal).oneOf()
    all {
      state.creating == Set(child),
      state' = creationEnded(state, child, ending),
    }
  }

  // The notice of the end of a child, whether it was told to stop or not.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteDaemon.scala:147-153
  action childEnds: bool = {
    nondet child = CHILDREN.oneOf()
    all {
      state.creating == Set(),
      table(state).union(state.orphaned).contains(child),
      state' = ended(state, child),
    }
  }

  // The notice of the end of a supervisor on another node.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteDaemon.scala:154-165
  action supervisorEnds: bool = {
    nondet supervisor = Set(West, East).oneOf()
    all {
      state.creating == Set(),
      state' = supervisorLost(state, supervisor),
    }
  }

  // The hook takes the switch, so it waits for an open creation.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteDaemon.scala:224-228
  action terminationHook: bool =
    if (state.creating == Set()) state' = hooked(state)
    else state' = { ...state, hookWaits: true, outcome: Quiet }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteDaemon.scala:230-234
  action addressTerminates: bool = {
    nondet supervisor = Set(West, East).oneOf()
    state' = addressLost(state, supervisor)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteDaemon.scala:195-220
  action selectChild: bool = {
    nondet child = CHILDREN.oneOf()
    state' = selected(state, child)
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    deploy, creationStarts, creationEnds, childEnds, supervisorEnds, terminationHook, addressTerminates, selectChild,
  }

  // fraktor-added: negative control, a daemon that goes on watching a supervisor without children.
  action mutantKeepWatch: bool = {
    nondet child = CHILDREN.oneOf()
    all {
      table(state).contains(child),
      state' = { ...ended(state, child), watched: state.watched },
    }
  }

  // fraktor-added: next-state relation with `mutantKeepWatch`.
  action mutantKeepWatchStep: bool = any { deploy, mutantKeepWatch }

  // fraktor-added: negative control, a daemon that deploys what an untrusted node asks for.
  action mutantDeployUntrusted: bool = {
    nondet child = CHILDREN.oneOf()
    all {
      state.trust == Untrusted,
      not(table(state).contains(child)),
      state' = deployed(state, child),
    }
  }

  // fraktor-added: next-state relation with `mutantDeployUntrusted`.
  action mutantUntrustedStep: bool = any { selectChild, mutantDeployUntrusted }

  // fraktor-added: negative control, a daemon that deploys a child while it terminates.
  action mutantDeployTerminating: bool = {
    nondet child = CHILDREN.oneOf()
    all {
      state.trust != Untrusted,
      state.terminating,
      not(table(state).union(state.orphaned).contains(child)),
      state' = deployed(state, child),
    }
  }

  // fraktor-added: next-state relation with `mutantDeployTerminating`.
  action mutantTerminatingStep: bool = any { deploy, terminationHook, mutantDeployTerminating }

  // fraktor-added: negative control, a hook that is done while children are in the table.
  action mutantEarlyDone: bool = all {
    not(state.terminating),
    table(state) != Set(),
    state' = { ...hooked(state), hookDones: state.hookDones + 1 },
  }

  // fraktor-added: next-state relation with `mutantEarlyDone`.
  action mutantEarlyDoneStep: bool = any { deploy, childEnds, mutantEarlyDone }

  // fraktor-added: negative control, a hook that does not wait for an open creation.
  action mutantHookPassesCreation: bool = all {
    state.creating != Set(),
    state' = hooked(state),
  }

  // fraktor-added: next-state relation with `mutantHookPassesCreation`.
  action mutantHookPassesStep: bool = any { creationStarts, mutantHookPassesCreation }

  // fraktor-added: negative control, a supervisor that is watched after its only child has ended.
  action mutantWatchTooLate: bool = {
    nondet child = CHILDREN.oneOf()
    all {
      state.creating == Set(child),
      state' = { ...creationEnded(state, child, Ended), watched: state.watched.union(Set(supervisorOf(child))) },
    }
  }

  // fraktor-added: next-state relation with `mutantWatchTooLate`.
  action mutantWatchTooLateStep: bool = any { creationStarts, mutantWatchTooLate }

  // fraktor-added: negative control, a creation that unwinds and leaves the waiting hook behind.
  action mutantUnwindLosesHook: bool = all {
    state.hookWaits,
    state' = { ...state, creating: Set(), outcome: Unwound },
  }

  // fraktor-added: next-state relation with `mutantUnwindLosesHook`.
  action mutantUnwindStep: bool = any { creationStarts, terminationHook, mutantUnwindLosesHook }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteDaemon.scala:93-116
  val watchesSupervisorsOfItsChildren: bool = state.watched == table(state).map(c => supervisorOf(c))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteDaemon.scala:174-175
  val untrustedDeploysNothing: bool =
    state.trust == Untrusted implies table(state).union(state.orphaned) == Set()

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteDaemon.scala:177-190
  val deploysListedClassesOnly: bool = and {
    state.outcome == RefusedClass implies state.trust == Listed,
    state.outcome == Created implies state.trust != Untrusted,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteDaemon.scala:224-273
  val terminatingStopsEveryChild: bool = state.terminating implies state.running == Set()

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteDaemon.scala:279-281
  val hookDoneWithoutChildren: bool = and {
    state.hookDones > 0 implies state.terminating and table(state) == Set(),
    state.terminating and table(state) == Set() implies state.hookDones > 0,
  }

  // The switch is held during a creation, so no hook gets in, and none waits for anything else.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteDaemon.scala:224-271
  val creationExcludesTheHook: bool = and {
    state.creating != Set() implies not(state.terminating),
    state.hookWaits implies state.creating != Set(),
  }

  // fraktor-added: a child has one place.
  val placesAreDisjoint: bool = and {
    state.running.intersect(state.stopping) == Set(),
    table(state).intersect(state.orphaned) == Set(),
    state.creating.intersect(table(state).union(state.orphaned)) == Set(),
  }

  // fraktor-added: entry point for bounded verification.
  val invariant: bool = and {
    watchesSupervisorsOfItsChildren,
    untrustedDeploysNothing,
    deploysListedClassesOnly,
    terminatingStopsEveryChild,
    hookDoneWithoutChildren,
    creationExcludesTheHook,
    placesAreDisjoint,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteDaemon.scala:93-116
  run watchesFromTheFirstToTheLastChildTest = (state' = started(Open))
    .then(state' = asked(state, 1, ListedClass)).expect(state.watched == Set(West) and invariant)
    .then(state' = asked(state, 2, ListedClass)).expect(state.watched == Set(West) and invariant)
    .then(state' = ended(state, 1)).expect(state.watched == Set(West) and invariant)
    .then(state' = ended(state, 2)).expect(state.watched == Set() and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/classic/RemoteDeploymentAllowListSpec.scala:134-163
  run allowListRefusesOtherClassesTest = (state' = started(Listed))
    .then(state' = asked(state, 1, OtherClass)).expect(state.outcome == RefusedClass and table(state) == Set())
    .then(state' = selected(state, 1)).expect(state.outcome == Missed and invariant)
    .then(state' = asked(state, 1, ListedClass)).expect(state.outcome == Created and table(state) == Set(1))
    .then(state' = selected(state, 1)).expect(state.outcome == Reached and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteDaemon.scala:173-277
  run refusesInOrderTest = (state' = { ...started(Untrusted), terminating: true, hookDones: 1 })
    .then(state' = asked(state, 1, Misplaced)).expect(state.outcome == RefusedUntrusted)
    .then(state' = asked({ ...state, trust: Listed }, 1, Misplaced)).expect(state.outcome == RefusedPath)
    .then(state' = asked(state, 1, ListedClass)).expect(state.outcome == RefusedTerminating and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteDaemon.scala:224-281
  run hookWaitsForEveryChildTest = (state' = started(Open))
    .then(state' = asked(state, 1, ListedClass)).then(state' = asked(state, 3, ListedClass))
    .then(terminationHook).expect(state.stopping == Set(1, 3) and state.hookDones == 0 and invariant)
    .then(state' = ended(state, 1)).expect(state.hookDones == 0 and invariant)
    .then(state' = ended(state, 3)).expect(state.hookDones == 1 and invariant)
    .then(terminationHook).expect(state.hookDones == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteDaemon.scala:224-226
  run hookWithoutChildrenIsDoneAtOnceTest = init
    .then(terminationHook).expect(state.hookDones == 1 and invariant)

  // The hook finds the new child, or none when the creation has failed.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteDaemon.scala:224-271
  run hookWaitsForAnOpenCreationTest = (state' = { ...started(Open), creating: Set(1) })
    .then(terminationHook).expect(state.hookWaits and state.hookDones == 0 and invariant)
    .then(state' = creationEnded(state, 1, Made))
    .expect(state.stopping == Set(1) and state.hookDones == 0 and not(state.hookWaits) and invariant)
    .then(state' = ended(state, 1)).expect(state.hookDones == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteDaemon.scala:239-271
  run failedCreationFreesTheSwitchTest = (state' = { ...started(Open), creating: Set(1), hookWaits: true })
    .then(state' = creationEnded(state, 1, Fatal))
    .expect(state.hookDones == 1 and state.outcome == Unwound and invariant)
    .then(state' = creationEnded({ ...started(Open), creating: Set(1) }, 1, Refused))
    .expect(state.outcome == Failed and not(state.terminating) and table(state) == Set() and invariant)

  // The supervisor is watched and unwatched within the creation, unless another child is left.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteDaemon.scala:147-153
  run childThatHasEndedLeavesNoWatchTest = (state' = { ...started(Open), creating: Set(1), hookWaits: true })
    .then(state' = creationEnded(state, 1, Ended))
    .expect(state.watched == Set() and table(state) == Set() and state.hookDones == 1 and invariant)
    .then(state' = creationEnded({ ...deployed(started(Open), 2), creating: Set(1) }, 1, Ended))
    .expect(state.watched == Set(West) and table(state) == Set(2) and invariant)

  // The children have left the table, so the hook is done before they have ended, and again when they end.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteDaemon.scala:147-165
  run lostSupervisorEmptiesTheTableTest = (state' = started(Open))
    .then(state' = asked(state, 1, ListedClass)).then(state' = asked(state, 2, ListedClass)).then(terminationHook)
    .then(state' = supervisorLost(state, West))
    .expect(state.orphaned == Set(1, 2) and state.watched == Set() and state.hookDones == 1 and invariant)
    .then(state' = ended(state, 1)).expect(state.hookDones == 2 and invariant)

  // The children stay in the table until they have ended.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteDaemon.scala:230-234
  run lostAddressStopsItsChildrenTest = (state' = started(Open))
    .then(state' = asked(state, 1, ListedClass)).then(state' = asked(state, 3, ListedClass))
    .then(state' = addressLost(state, West))
    .expect(state.stopping == Set(1) and state.running == Set(3) and state.watched == Set(West, East) and invariant)

  // fraktor-added: the negative control breaks the invariant.
  run mutantKeepWatchTest = (state' = started(Open))
    .then(state' = asked(state, 1, ListedClass)).then(mutantKeepWatch).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantUntrustedTest = (state' = started(Untrusted)).then(mutantDeployUntrusted).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantTerminatingTest = (state' = started(Open))
    .then(terminationHook).then(mutantDeployTerminating).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantEarlyDoneTest = (state' = started(Open))
    .then(state' = asked(state, 1, ListedClass)).then(mutantEarlyDone).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantHookPassesTest = (state' = { ...started(Open), creating: Set(1) })
    .then(mutantHookPassesCreation).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantWatchTooLateTest = (state' = { ...started(Open), creating: Set(1) })
    .then(mutantWatchTooLate).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantUnwindTest = (state' = { ...started(Open), creating: Set(1) })
    .then(terminationHook).then(mutantUnwindLosesHook).expect(not(invariant))
}
