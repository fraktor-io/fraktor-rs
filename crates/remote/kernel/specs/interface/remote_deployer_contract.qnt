// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What a deployment section makes of its keys `remote` and `target.nodes`, and how a pool with target nodes
// names its routees and places them on the nodes.
//
// The model has two nodes and one section at a time. A remote pool is known by its nodes. The pool inside
// it is any pool, because it decides nothing here. A new instance of a remote pool, which `copy` and the
// wire make, begins its names and its nodes again.
//
// The keys are read as a text and as a list of texts from the section over `reference.conf`, which has the empty
// text and the empty list. A key that is not written takes those. A key that holds another type is refused, and so
// is `target.nodes` when `target` is no object, because that value hides the object of `reference.conf`. An object
// whose keys are numbers is a list for the reader of lists.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: remote/src/main/scala/org/apache/pekko/remote/RemoteDeployer.scala:35-56, actor/src/main/scala/org/apache/pekko/actor/Deployer.scala:269-275, remote/src/main/resources/reference.conf:140-156, remote/src/main/scala/org/apache/pekko/remote/routing/RemoteRouterConfig.scala:47-95, remote/src/main/scala/org/apache/pekko/remote/serialization/MiscMessageSerializer.scala:269-274, remote/src/main/scala/org/apache/pekko/remote/serialization/MiscMessageSerializer.scala:638-643
// spec: remote/src/test/scala/org/apache/pekko/remote/RemoteDeployerSpec.scala:50-62, remote/src/test/scala/org/apache/pekko/remote/serialization/MiscMessageSerializerSpec.scala:145-147
// Differences: none.
//
// Left out: the creation of the routees (RemoteRouterConfig.scala:73-76), which is the work of the provider.
module remote_deployer_contract {
  // fraktor-added: bound of the routees of one instance: each of two nodes has its turn, and the first one again.
  pure val MAX_ROUTEES = 3

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteDeployer.scala:42
  type Node = Wallace | Gromit

  // `RemoteObject` is an object with a key, such as `remote { host = "wallace" }`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteDeployer.scala:41-44
  type RemoteKey = NoRemote | Blank | At(Node) | Unparseable | RemoteObject

  // `IndexedNodes` is an object whose keys are numbers, `NodesObject` one with another key, and `TargetText` a text
  // at `target`, above the key.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteDeployer.scala:45
  type TargetNodes =
    | NoTarget
    | Addresses(List[Node])
    | Malformed
    | IndexedNodes(List[Node])
    | NodesObject
    | TargetText

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteDeployer.scala:46-50
  type RouterKind = NoRouter | Pool | Group

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteDeployer.scala:37
  type Section = { remote: RemoteKey, nodes: TargetNodes, router: RouterKind }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteDeployer.scala:49
  type Router = Plain(RouterKind) | RemotePool(List[Node])

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteDeployer.scala:42
  type Scope = NoScope | RemoteScope(Node)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteDeployer.scala:39-54
  type Outcome =
    | NotRead
    | UnparseableNodeName
    | MalformedTargetNode
    | RemoteWrongType
    | TargetNodesWrongType
    | Deployed({ router: Router, scope: Scope })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/routing/RemoteRouterConfig.scala:64-68
  type Routee = NoRoutee | Child({ number: int, node: Node })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/routing/RemoteRouterConfig.scala:87-93
  type Fallback = PlainPool | RemoteOverPlain | RemoteOverRemote

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/routing/RemoteRouterConfig.scala:87-93
  type Layering = NotLayered | LayeredOver(Fallback) | NestedRefused

  // `section` is what was read last, `routees` the number that the current instance of the pool has made, and
  // `routee` the last of them.
  // fraktor-added: one record for the deployer and the pool it made.
  type State = { section: Section, outcome: Outcome, routees: int, routee: Routee, layering: Layering }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: nothing is read before the first section.
  pure val initial: State = {
    section: { remote: Blank, nodes: Addresses([]), router: NoRouter },
    outcome: NotRead, routees: 0, routee: NoRoutee, layering: NotLayered,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteDeployer.scala:45-51
  pure def routerFor(section: Section, nodes: List[Node]): Router =
    if (nodes != [] and section.router == Pool) RemotePool(nodes) else Plain(section.router)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteDeployer.scala:45-51
  pure def outcomeOfNodes(section: Section): Outcome = match section.nodes {
    | NoTarget => Deployed({ router: routerFor(section, []), scope: NoScope })
    | Addresses(nodes) => Deployed({ router: routerFor(section, nodes), scope: NoScope })
    | IndexedNodes(nodes) => Deployed({ router: routerFor(section, nodes), scope: NoScope })
    | Malformed => MalformedTargetNode
    | NodesObject => TargetNodesWrongType
    | TargetText => TargetNodesWrongType
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteDeployer.scala:39-54
  pure def outcomeOf(section: Section): Outcome = match section.remote {
    | At(node) => Deployed({ router: Plain(section.router), scope: RemoteScope(node) })
    | Unparseable => UnparseableNodeName
    | RemoteObject => RemoteWrongType
    | NoRemote => outcomeOfNodes(section)
    | Blank => outcomeOfNodes(section)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/routing/RemoteRouterConfig.scala:47-49
  pure def nodesOf(outcome: Outcome): List[Node] = match outcome {
    | Deployed(deploy) => match deploy.router {
        | RemotePool(nodes) => nodes
        | Plain(_) => []
      }
    | NotRead => []
    | UnparseableNodeName => []
    | MalformedTargetNode => []
    | RemoteWrongType => []
    | TargetNodesWrongType => []
  }

  // fraktor-added: a section that is read as if its keys were not written, for the negative controls.
  pure def readAsNotWritten(section: Section): State =
    readAs(section, Deployed({ router: Plain(section.router), scope: NoScope }))

  // fraktor-added: the state after the section was read with this outcome.
  pure def readAs(section: Section, outcome: Outcome): State =
    { section: section, outcome: outcome, routees: 0, routee: NoRoutee, layering: NotLayered }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/routing/RemoteRouterConfig.scala:54-57
  pure def turnOf(nodes: List[Node], number: int): Node = nodes[(number - 1) % nodes.length()]

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/routing/RemoteRouterConfig.scala:91-92
  pure def newInstance(s: State, layering: Layering): State =
    { ...s, routees: 0, routee: NoRoutee, layering: layering }

  // fraktor-added: nothing is read before the first section.
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteDeployer.scala:37-55
  action readSection(section: Section): bool = state' = readAs(section, outcomeOf(section))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteDeployer.scala:37-55
  action read: bool = {
    nondet remote = Set(NoRemote, Blank, At(Wallace), Unparseable).oneOf()
    nondet nodes = Set(NoTarget, Addresses([]), Addresses([Gromit, Wallace]), Malformed).oneOf()
    nondet router = Set(NoRouter, Pool, Group).oneOf()
    readSection({ remote: remote, nodes: nodes, router: router })
  }

  // The keys as objects, and a text above `target.nodes`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteDeployer.scala:41-45
  action readOtherShape: bool = {
    nondet remote = Set(NoRemote, At(Wallace), RemoteObject).oneOf()
    nondet nodes = Set(NoTarget, IndexedNodes([Gromit, Wallace]), NodesObject, TargetText).oneOf()
    nondet router = Set(NoRouter, Pool, Group).oneOf()
    readSection({ remote: remote, nodes: nodes, router: router })
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteDeployer.scala:49
  action readRemotePool: bool = {
    nondet targets = Set([Wallace], [Wallace, Gromit], [Gromit, Wallace]).oneOf()
    readSection({ remote: Blank, nodes: Addresses(targets), router: Pool })
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/routing/RemoteRouterConfig.scala:63-68
  action newRoutee: bool = {
    val nodes = nodesOf(state.outcome)
    val number = state.routees + 1
    all {
      nodes != [],
      state.routees < MAX_ROUTEES,
      state' = { ...state, routees: number, routee: Child({ number: number, node: turnOf(nodes, number) }) },
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/routing/RemoteRouterConfig.scala:87-93
  action layerOver(fallback: Fallback): bool = all {
    nodesOf(state.outcome) != [],
    state' = if (fallback == RemoteOverRemote) { ...state, layering: NestedRefused }
      else newInstance(state, LayeredOver(fallback)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/routing/RemoteRouterConfig.scala:87-93
  action layer: bool = {
    nondet fallback = Set(PlainPool, RemoteOverPlain, RemoteOverRemote).oneOf()
    layerOver(fallback)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/MiscMessageSerializer.scala:638-643
  action crossTheWire: bool = all {
    nodesOf(state.outcome) != [],
    state' = newInstance(state, NotLayered),
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { read, readOtherShape, readRemotePool, newRoutee, layer, crossTheWire }

  // fraktor-added: negative control, a group with target nodes becomes a remote pool.
  action mutantWrapGroupInRemoteRouter: bool = {
    val section = { remote: Blank, nodes: Addresses([Wallace]), router: Group }
    state' = readAs(section, Deployed({ router: RemotePool([Wallace]), scope: NoScope }))
  }

  // fraktor-added: negative control, a remote pool is layered over one that wraps a remote pool.
  action mutantAllowNestedRemoteRouter: bool = all {
    nodesOf(state.outcome) != [],
    state' = newInstance(state, LayeredOver(RemoteOverRemote)),
  }

  // fraktor-added: negative control, the second routee stays on the node of the first one.
  action mutantWrongNodeCycleOrder: bool = {
    val nodes = nodesOf(state.outcome)
    all {
      nodes.length() == 2,
      state.routees == 1,
      state' = { ...state, routees: 2, routee: Child({ number: 2, node: nodes[0] }) },
    }
  }

  // fraktor-added: negative control, an object at `remote` counts as a key that is not written.
  action mutantRemoteObjectIsNotWritten: bool =
    state' = readAsNotWritten({ remote: RemoteObject, nodes: NoTarget, router: Pool })

  // fraktor-added: negative control, an object at `target.nodes` counts as a key that is not written.
  action mutantNodesObjectIsNotWritten: bool =
    state' = readAsNotWritten({ remote: NoRemote, nodes: NodesObject, router: Pool })

  // fraktor-added: negative control, `target.nodes` below a text counts as a key that is not written.
  action mutantTargetTextIsNotWritten: bool =
    state' = readAsNotWritten({ remote: NoRemote, nodes: TargetText, router: Pool })

  // fraktor-added: next-state relation with the first negative control.
  action mutantWrapGroupInRemoteRouterStep: bool = any { step, mutantWrapGroupInRemoteRouter }

  // fraktor-added: next-state relation with the second negative control.
  action mutantAllowNestedRemoteRouterStep: bool = any { step, mutantAllowNestedRemoteRouter }

  // fraktor-added: next-state relation with the third negative control.
  action mutantWrongNodeCycleOrderStep: bool = any { step, mutantWrongNodeCycleOrder }

  // fraktor-added: next-state relation with the fourth negative control.
  action mutantRemoteObjectIsNotWrittenStep: bool = any { step, mutantRemoteObjectIsNotWritten }

  // fraktor-added: next-state relation with the fifth negative control.
  action mutantNodesObjectIsNotWrittenStep: bool = any { step, mutantNodesObjectIsNotWritten }

  // fraktor-added: next-state relation with the sixth negative control.
  action mutantTargetTextIsNotWrittenStep: bool = any { step, mutantTargetTextIsNotWritten }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteDeployer.scala:41-43
  val remoteKeyDecidesFirst: bool = state.outcome != NotRead implies match state.section.remote {
    | At(node) => state.outcome == Deployed({ router: Plain(state.section.router), scope: RemoteScope(node) })
    | Unparseable => state.outcome == UnparseableNodeName
    | RemoteObject => state.outcome == RemoteWrongType
    | NoRemote => not(state.outcome.in(Set(UnparseableNodeName, RemoteWrongType)))
    | Blank => not(state.outcome.in(Set(UnparseableNodeName, RemoteWrongType)))
  }

  // The addresses are read before the router is asked for.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteDeployer.scala:45-46
  val malformedNodesFailEveryRouter: bool =
    (state.outcome == MalformedTargetNode) iff
      (state.section.remote.in(Set(NoRemote, Blank)) and state.section.nodes == Malformed)

  // A value of another type is never taken for a key that is not written, whatever the router is.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteDeployer.scala:45
  val wrongTypedNodesAreRefused: bool =
    (state.outcome == TargetNodesWrongType) iff
      (state.section.remote.in(Set(NoRemote, Blank)) and state.section.nodes.in(Set(NodesObject, TargetText)))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteDeployer.scala:46-50
  val onlyPoolsGetTargetNodes: bool = nodesOf(state.outcome) != [] implies and {
    state.section.router == Pool,
    state.section.remote.in(Set(NoRemote, Blank)),
    state.section.nodes.in(Set(Addresses(nodesOf(state.outcome)), IndexedNodes(nodesOf(state.outcome)))),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/routing/RemoteRouterConfig.scala:54-68
  val routeesTakeTheNodesInTurn: bool = match state.routee {
    | NoRoutee => state.routees == 0
    | Child(child) => {
        val nodes = nodesOf(state.outcome)
        and {
          child.number == state.routees,
          nodes.length() == 1 implies child.node == nodes[0],
          nodes.length() == 2 implies child.node == (if (child.number == 2) nodes[1] else nodes[0]),
        }
      }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/routing/RemoteRouterConfig.scala:87-89
  val nestedPoolsAreRefused: bool = state.layering != LayeredOver(RemoteOverRemote)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteDeployer.scala:39-54
  val invariant: bool = and {
    remoteKeyDecidesFirst, malformedNodesFailEveryRouter, wrongTypedNodesAreRefused, onlyPoolsGetTargetNodes,
    routeesTakeTheNodesInTurn, nestedPoolsAreRefused,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/RemoteDeployerSpec.scala:50-62
  run parseRemoteNodeTest = init
    .then(readSection({ remote: At(Wallace), nodes: Addresses([]), router: Pool }))
    .expect(state.outcome == Deployed({ router: Plain(Pool), scope: RemoteScope(Wallace) }) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteDeployer.scala:42-49
  run remoteKeyWinsOverTargetNodesTest = init
    .then(readSection({ remote: At(Wallace), nodes: Malformed, router: Pool }))
    .expect(state.outcome == Deployed({ router: Plain(Pool), scope: RemoteScope(Wallace) }) and invariant)
    .then(readSection({ remote: Unparseable, nodes: Addresses([Gromit]), router: Pool }))
    .expect(state.outcome == UnparseableNodeName and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteDeployer.scala:45-50
  run targetNodesNeedAPoolTest = init
    .then(readSection({ remote: Blank, nodes: Addresses([Wallace]), router: Group }))
    .expect(state.outcome == Deployed({ router: Plain(Group), scope: NoScope }) and invariant)
    .then(readSection({ remote: Blank, nodes: Malformed, router: NoRouter }))
    .expect(state.outcome == MalformedTargetNode and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteDeployer.scala:41
  run remoteObjectIsRefusedTest = init
    .then(readSection({ remote: RemoteObject, nodes: Addresses([Wallace]), router: Pool }))
    .expect(state.outcome == RemoteWrongType and invariant)
    .then(readSection({ remote: RemoteObject, nodes: NodesObject, router: NoRouter }))
    .expect(state.outcome == RemoteWrongType and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteDeployer.scala:42-45
  run wrongTypedTargetNodesTest = init
    .then(readSection({ remote: NoRemote, nodes: NodesObject, router: Group }))
    .expect(state.outcome == TargetNodesWrongType and invariant)
    .then(readSection({ remote: Blank, nodes: TargetText, router: NoRouter }))
    .expect(state.outcome == TargetNodesWrongType and invariant)
    .then(readSection({ remote: At(Wallace), nodes: TargetText, router: Pool }))
    .expect(state.outcome == Deployed({ router: Plain(Pool), scope: RemoteScope(Wallace) }) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteDeployer.scala:45-49
  run indexedTargetNodesTest = init
    .then(readSection({ remote: NoRemote, nodes: IndexedNodes([Gromit, Wallace]), router: Pool }))
    .expect(state.outcome == Deployed({ router: RemotePool([Gromit, Wallace]), scope: NoScope }) and invariant)
    .then(readSection({ remote: NoRemote, nodes: NoTarget, router: Pool }))
    .expect(state.outcome == Deployed({ router: Plain(Pool), scope: NoScope }) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/routing/RemoteRouterConfig.scala:54-68
  run threeRouteesOnTwoNodesTest = init
    .then(readSection({ remote: Blank, nodes: Addresses([Wallace, Gromit]), router: Pool }))
    .then(newRoutee).expect(state.routee == Child({ number: 1, node: Wallace }) and invariant)
    .then(newRoutee).expect(state.routee == Child({ number: 2, node: Gromit }) and invariant)
    .then(newRoutee).expect(state.routee == Child({ number: 3, node: Wallace }) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/routing/RemoteRouterConfig.scala:87-93
  run layeringTest = init
    .then(readSection({ remote: Blank, nodes: Addresses([Wallace, Gromit]), router: Pool })).then(newRoutee)
    .then(layerOver(RemoteOverRemote)).expect(state.layering == NestedRefused and state.routees == 1 and invariant)
    .then(layerOver(RemoteOverPlain)).expect(state.layering == LayeredOver(RemoteOverPlain) and state.routees == 0 and invariant)
    .then(newRoutee).expect(state.routee == Child({ number: 1, node: Wallace }) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/MiscMessageSerializer.scala:269-274
  run crossTheWireTest = init
    .then(readSection({ remote: Blank, nodes: Addresses([Gromit, Wallace]), router: Pool })).then(newRoutee)
    .then(crossTheWire).then(newRoutee).expect(state.routee == Child({ number: 1, node: Gromit }) and invariant)

  // fraktor-added: the negative control breaks the invariant.
  run mutantWrapGroupInRemoteRouterTest = init
    .then(mutantWrapGroupInRemoteRouter).expect(not(onlyPoolsGetTargetNodes))

  // fraktor-added: the negative control breaks the invariant.
  run mutantAllowNestedRemoteRouterTest = init
    .then(readRemotePool).then(newRoutee).then(mutantAllowNestedRemoteRouter)
    .expect(not(nestedPoolsAreRefused))

  // fraktor-added: the negative control breaks the invariant.
  run mutantWrongNodeCycleOrderTest = init
    .then(readSection({ remote: Blank, nodes: Addresses([Wallace, Gromit]), router: Pool }))
    .then(newRoutee).then(mutantWrongNodeCycleOrder).expect(not(routeesTakeTheNodesInTurn))

  // fraktor-added: the negative control breaks the invariant.
  run mutantRemoteObjectIsNotWrittenTest = init
    .then(mutantRemoteObjectIsNotWritten).expect(not(remoteKeyDecidesFirst))

  // fraktor-added: the negative control breaks the invariant.
  run mutantNodesObjectIsNotWrittenTest = init
    .then(mutantNodesObjectIsNotWritten).expect(not(wrongTypedNodesAreRefused))

  // fraktor-added: the negative control breaks the invariant.
  run mutantTargetTextIsNotWrittenTest = init
    .then(mutantTargetTextIsNotWritten).expect(not(wrongTypedNodesAreRefused))
}
