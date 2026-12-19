// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
module watcher_termination {
  // RemoteWatcher.scala:290-303. Actors a and b share a node, c lives on a second node.
  type Binding = {target: str, observer: str}
  type Notice = {binding: Binding, confirmed: bool, address: bool}

  var active: Set[Binding]
  var sent: Set[str]
  var notices: Set[Notice]

  action init = all {
    active' = Set(), sent' = Set(), notices' = Set(),
  }

  action watch(target: str, observer: str): bool = all {
    active' = active.union(Set({target: target, observer: observer})),
    sent' = if (active.exists(w => w.target == target)) Set() else Set(target),
    notices' = Set(),
  }

  action terminate(target: str, confirmed: bool, address: bool): bool = all {
    active' = active.filter(w => w.target != target),
    sent' = Set(),
    notices' = active.filter(w => w.target == target and not(address))
      .map(w => {binding: w, confirmed: confirmed, address: address}),
  }

  action watchA = watch("a", "x")
  action watchAgain = watch("a", "y")
  action watchB = watch("b", "x")
  action watchC = watch("c", "y")
  action confirmedA = terminate("a", true, false)
  action unconfirmedB = terminate("b", false, false)
  action lostA = terminate("a", false, true)
  action lostC = terminate("c", true, true)

  action step = any {
    watchA, watchAgain, watchB, watchC, confirmedA, unconfirmedB, lostA, lostC,
  }

  val invariant = all {
    notices.forall(n => not(n.address) and not(active.contains(n.binding))),
    notices.forall(n => notices.forall(m => n.binding.target == m.binding.target)),
    sent.forall(t => active.exists(w => w.target == t)),
  }

  run fanOutTest = init.then(watchAgain).then(watchA).then(watchA).then(watchB)
    .then(watchC).then(confirmedA).then(confirmedA).then(unconfirmedB).then(lostC)
  run addressLossTest = init.then(watchA).then(watchAgain).then(lostA)
    .then(confirmedA).then(watchA).then(confirmedA)
}
