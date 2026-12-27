// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// Each of two deployed children has a supervisor. When a registered child
// terminates, its supervisor receives one extra notification.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: remote/src/main/scala/org/apache/pekko/remote/RemoteDeploymentWatcher.scala:25-44, remote/src/main/scala/org/apache/pekko/remote/RemoteDeploymentWatcher.scala:46-54
// spec: remote/src/test/scala/org/apache/pekko/remote/artery/RemoteDeploymentSpec.scala:143-153
// Differences: none.
module remote_deployment_watcher_contract {
  // fraktor-added: two child identities suffice to distinguish independent registrations.
  pure val CHILDREN = Set(1, 2)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteDeploymentWatcher.scala:46-52
  type Notice = Silent | Notified(int)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteDeploymentWatcher.scala:39-52
  type State = { watched: Set[int], notice: Notice }

  // fraktor-added: one state variable for the registrations and the last visible effect.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteDeploymentWatcher.scala:39-44
  pure def registered(s: State, child: int): State =
    { watched: s.watched.union(Set(child)), notice: Silent }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteDeploymentWatcher.scala:46-52
  pure def stopped(s: State, child: int): State = {
    watched: s.watched.exclude(Set(child)),
    notice: if (s.watched.contains(child)) Notified(child) else Silent,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteDeploymentWatcher.scala:39-40
  action init: bool = state' = { watched: Set(), notice: Silent }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteDeploymentWatcher.scala:42-44
  action watchRemote: bool = {
    nondet registeredChild = CHILDREN.oneOf()
    state' = registered(state, registeredChild)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteDeploymentWatcher.scala:46-52
  action terminated: bool = {
    nondet terminatedChild = CHILDREN.oneOf()
    state' = stopped(state, terminatedChild)
  }

  // fraktor-added: interleave watches and terminations in mailbox order.
  action step: bool = any { watchRemote, terminated }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteDeploymentWatcher.scala:46-52
  val extraNotificationMatchesSupervisedOnly: bool = and {
    match state.notice {
      | Silent => true
      | Notified(child) => CHILDREN.contains(child) and not(state.watched.contains(child))
    },
    CHILDREN.forall(child => (stopped(state, child).notice == Notified(child)) == state.watched.contains(child)),
  }

  // fraktor-added: entry point for bounded verification.
  val invariant: bool = extraNotificationMatchesSupervisedOnly

  // fraktor-added: terminating one child preserves its sibling and cannot notify twice.
  run independentChildrenTest = init
    .then(state' = registered(state, 1))
    .then(state' = registered(state, 2))
    .then(state' = stopped(state, 1))
    .expect(state.notice == Notified(1) and state.watched == Set(2))
    .then(state' = stopped(state, 1))
    .expect(state.notice == Silent and state.watched == Set(2))

  // fraktor-added: a repeated watch installs only one registration.
  run duplicateWatchTest = init
    .then(state' = registered(state, 1))
    .then(state' = registered(state, 1))
    .then(state' = stopped(state, 1))
    .expect(state.notice == Notified(1) and state.watched == Set())
}
