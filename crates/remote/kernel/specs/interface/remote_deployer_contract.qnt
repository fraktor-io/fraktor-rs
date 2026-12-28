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
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: remote/src/main/scala/org/apache/pekko/remote/RemoteDeployer.scala:35-56, remote/src/main/scala/org/apache/pekko/remote/routing/RemoteRouterConfig.scala:47-95, remote/src/main/scala/org/apache/pekko/remote/serialization/MiscMessageSerializer.scala:269-274, remote/src/main/scala/org/apache/pekko/remote/serialization/MiscMessageSerializer.scala:638-643
// spec: remote/src/test/scala/org/apache/pekko/remote/RemoteDeployerSpec.scala:50-62, remote/src/test/scala/org/apache/pekko/remote/serialization/MiscMessageSerializerSpec.scala:145-147
// Differences: none.
//
// Left out: the creation of the routees (RemoteRouterConfig.scala:73-76), which is the work of the provider.
module remote_deployer_contract {
  // fraktor-added: bound of the routees of one instance: each of two nodes has its turn, and the first one again.
  pure val MAX_ROUTEES = 3

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteDeployer.scala:42
  type Node = Wallace | Gromit

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteDeployer.scala:41-44
  type RemoteKey = Blank | At(Node) | Unparseable

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteDeployer.scala:45
  type TargetNodes = Addresses(List[Node]) | Malformed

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

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteDeployer.scala:39-54
  pure def outcomeOf(section: Section): Outcome = match section.remote {
    | At(node) => Deployed({ router: Plain(section.router), scope: RemoteScope(node) })
    | Unparseable => UnparseableNodeName
    | Blank => match section.nodes {
        | Malformed => MalformedTargetNode
        | Addresses(nodes) => Deployed({ router: routerFor(section, nodes), scope: NoScope })
      }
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
  }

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
    nondet remote = Set(Blank, At(Wallace), Unparseable).oneOf()
    nondet nodes = Set(Addresses([]), Addresses([Gromit, Wallace]), Malformed).oneOf()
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
  action step: bool = any { read, readRemotePool, newRoutee, layer, crossTheWire }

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

  // fraktor-added: next-state relation with the first negative control.
  action mutantWrapGroupInRemoteRouterStep: bool = any { step, mutantWrapGroupInRemoteRouter }

  // fraktor-added: next-state relation with the second negative control.
  action mutantAllowNestedRemoteRouterStep: bool = any { step, mutantAllowNestedRemoteRouter }

  // fraktor-added: next-state relation with the third negative control.
  action mutantWrongNodeCycleOrderStep: bool = any { step, mutantWrongNodeCycleOrder }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteDeployer.scala:41-43
  val remoteKeyDecidesFirst: bool = state.outcome != NotRead implies match state.section.remote {
    | At(node) => state.outcome == Deployed({ router: Plain(state.section.router), scope: RemoteScope(node) })
    | Unparseable => state.outcome == UnparseableNodeName
    | Blank => state.outcome != UnparseableNodeName
  }

  // The addresses are read before the router is asked for.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteDeployer.scala:45-46
  val malformedNodesFailEveryRouter: bool =
    (state.outcome == MalformedTargetNode) iff
      (state.section.remote == Blank and state.section.nodes == Malformed)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteDeployer.scala:46-50
  val onlyPoolsGetTargetNodes: bool = nodesOf(state.outcome) != [] implies and {
    state.section.router == Pool,
    state.section.remote == Blank,
    state.section.nodes == Addresses(nodesOf(state.outcome)),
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
    remoteKeyDecidesFirst, malformedNodesFailEveryRouter, onlyPoolsGetTargetNodes, routeesTakeTheNodesInTurn,
    nestedPoolsAreRefused,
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
}
