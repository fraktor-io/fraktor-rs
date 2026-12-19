// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// CoordinatedShutdown phase DAG sorting, cycle detection, config defaults,
// pre-defined phases, and exit-code overrides (#2097), from Pekko v2.0.0:
// - GAP-LC-007: CoordinatedShutdownSpec.scala:72,104,124,502,523,529
//   and CoordinatedShutdown.scala:205-212, 310-363.
//
// `Normal` models Pekko v2.0.0 semantics. Broken modes (`AllowCycle`,
// `ReverseTopoOrder`, `MissingDefaultPhase`, `WrongConfigDefaults`,
// `WrongExitCode`) violate each leaf invariant as negative controls.
module coordinated_shutdown_dag {
  type Mode =
    | Normal
    | AllowCycle
    | ReverseTopoOrder
    | MissingDefaultPhase
    | WrongConfigDefaults
    | WrongExitCode

  type SortStatus = SortNotRun | SortOk | SortCycleError
  type ExitReason = ReasonNone | ReasonClusterDowning | ReasonOther

  // 3-node phase DAG (nodes 0, 1, 2 representing phases a, b, c).
  // Edge (u, v) in `edges` means phase `u` depends on phase `v` (v must precede u).
  type DagState = {
    mode: Mode,
    nodes: Set[int],
    edges: Set[(int, int)],
    sortStatus: SortStatus,
    // Dependency depth map (0..2) when SortOk: each node maps to the length of
    // its longest dependency chain (unadded nodes stay at 0). Independent phases
    // share the same depth; any topological order satisfies rank(v) < rank(u)
    // for every edge (u, v).
    rank: int -> int,
    defaultPhasesLoaded: bool,
    defaultPhaseCount: int,
    defaultOrderValid: bool,
    configParsed: bool,
    cfgATimeout: int,
    cfgARecover: bool,
    cfgAEnabled: bool,
    cfgBTimeout: int,
    cfgCRecover: bool,
    cfgCEnabled: bool,
    exitCodeResolved: bool,
    resolvedReason: ExitReason,
    exitCode: int,
  }

  var dag: DagState

  pure def hasSelfLoop(es: Set[(int, int)]): bool =
    Set(0, 1, 2).exists(u => es.contains((u, u)))

  pure def hasTwoCycle(es: Set[(int, int)]): bool =
    Set(0, 1, 2).exists(u => Set(0, 1, 2).exists(v =>
      es.contains((u, v)) and es.contains((v, u))
    ))

  pure def hasThreeCycle(es: Set[(int, int)]): bool =
    Set(0, 1, 2).exists(u => Set(0, 1, 2).exists(v => Set(0, 1, 2).exists(w =>
      es.contains((u, v)) and es.contains((v, w)) and es.contains((w, u))
    )))

  pure def graphHasCycle(es: Set[(int, int)]): bool =
    hasSelfLoop(es) or hasTwoCycle(es) or hasThreeCycle(es)

  // Longest dependency path depth for an acyclic 3-node graph:
  // if u depends on v, depth(u) > depth(v), giving a valid topological rank.
  pure def depDepth(es: Set[(int, int)], u: int): int = {
    val d1 = Set(0, 1, 2).filter(v => es.contains((u, v)))
    if (d1 == Set()) 0
    else {
      val d2 = Set(0, 1, 2).filter(w => d1.exists(v => es.contains((v, w))))
      if (d2 == Set()) 1 else 2
    }
  }

  pure def computeRanks(es: Set[(int, int)], reversed: bool): int -> int =
    if (reversed)
      Map(
        0 -> (2 - depDepth(es, 0)),
        1 -> (2 - depDepth(es, 1)),
        2 -> (2 - depDepth(es, 2))
      )
    else
      Map(
        0 -> depDepth(es, 0),
        1 -> depDepth(es, 1),
        2 -> depDepth(es, 2)
      )

  pure def initialDag(m: Mode): DagState = {
    mode: m,
    nodes: Set(),
    edges: Set(),
    sortStatus: SortNotRun,
    rank: Map(0 -> 0, 1 -> 0, 2 -> 0),
    defaultPhasesLoaded: false,
    defaultPhaseCount: 0,
    defaultOrderValid: false,
    configParsed: false,
    cfgATimeout: 0,
    cfgARecover: false,
    cfgAEnabled: false,
    cfgBTimeout: 0,
    cfgCRecover: true,
    cfgCEnabled: false,
    exitCodeResolved: false,
    resolvedReason: ReasonNone,
    exitCode: 0,
  }

  action initWith(m: Mode): bool = {
    dag' = initialDag(m)
  }

  action init = initWith(Normal)

  action initAllowCycle = initWith(AllowCycle)
  action initReverseTopoOrder = initWith(ReverseTopoOrder)
  action initMissingDefaultPhase = initWith(MissingDefaultPhase)
  action initWrongConfigDefaults = initWith(WrongConfigDefaults)
  action initWrongExitCode = initWith(WrongExitCode)

  // Add an isolated phase node.
  action addNode(u: int): bool = all {
    dag.sortStatus == SortNotRun,
    not(dag.nodes.contains(u)),
    dag' = {
      ...dag,
      nodes: dag.nodes.union(Set(u)),
    },
  }

  // Add dependency edge: phase `u` depends on phase `v`.
  action addDependency(u: int, v: int): bool = all {
    dag.sortStatus == SortNotRun,
    not(dag.edges.contains((u, v))),
    dag' = {
      ...dag,
      nodes: dag.nodes.union(Set(u, v)),
      edges: dag.edges.union(Set((u, v))),
    },
  }

  // Run topological sort over the configured phase graph.
  action sortPhases = all {
    dag.sortStatus == SortNotRun,
    val cyc = graphHasCycle(dag.edges)
    dag' = if (cyc and dag.mode != AllowCycle) {
      ...dag,
      sortStatus: SortCycleError,
    } else {
      ...dag,
      sortStatus: SortOk,
      rank: computeRanks(dag.edges, dag.mode == ReverseTopoOrder),
    },
  }

  // Load the 12 pre-defined default phases from reference config.
  action loadDefaultPhases = all {
    not(dag.defaultPhasesLoaded),
    dag' = if (dag.mode == MissingDefaultPhase) {
      ...dag,
      defaultPhasesLoaded: true,
      defaultPhaseCount: 11,
      defaultOrderValid: false,
    } else {
      ...dag,
      defaultPhasesLoaded: true,
      defaultPhaseCount: 12,
      defaultOrderValid: true,
    },
  }

  // Parse phases from config with default-phase-timeout=10s and per-phase overrides.
  action parseConfigPhases = all {
    not(dag.configParsed),
    dag' = if (dag.mode == WrongConfigDefaults) {
      ...dag,
      configParsed: true,
      cfgATimeout: 5,
      cfgARecover: false,
      cfgAEnabled: true,
      cfgBTimeout: 10,
      cfgCRecover: true,
      cfgCEnabled: true,
    } else {
      ...dag,
      configParsed: true,
      cfgATimeout: 10,
      cfgARecover: true,
      cfgAEnabled: true,
      cfgBTimeout: 15,
      cfgCRecover: false,
      cfgCEnabled: true,
    },
  }

  // Resolve exit-code from config with reason-specific overrides.
  action resolveExitCode(reason: ExitReason): bool = all {
    not(dag.exitCodeResolved),
    dag' = if (dag.mode == WrongExitCode) {
      ...dag,
      exitCodeResolved: true,
      resolvedReason: reason,
      exitCode: if (reason == ReasonClusterDowning) 0 else -1,
    } else {
      ...dag,
      exitCodeResolved: true,
      resolvedReason: reason,
      exitCode: if (reason == ReasonClusterDowning) -1 else 0,
    },
  }

  action idle = all {
    dag.sortStatus != SortNotRun,
    dag.defaultPhasesLoaded,
    dag.configParsed,
    dag.exitCodeResolved,
    dag' = dag,
  }

  action step = any {
    nondet u = oneOf(Set(0, 1, 2))
    addNode(u),
    nondet u = oneOf(Set(0, 1, 2))
    nondet v = oneOf(Set(0, 1, 2))
    addDependency(u, v),
    sortPhases,
    loadDefaultPhases,
    parseConfigPhases,
    nondet r = oneOf(Set(ReasonNone, ReasonClusterDowning, ReasonOther))
    resolveExitCode(r),
    idle,
  }

  val cycleRejectedBySort =
    (dag.sortStatus != SortNotRun and graphHasCycle(dag.edges)) implies (dag.sortStatus == SortCycleError)

  val acyclicSortedInTopoOrder =
    (dag.sortStatus != SortNotRun and not(graphHasCycle(dag.edges))) implies all {
      dag.sortStatus == SortOk,
      dag.edges.forall(e => dag.rank.get(e._2) < dag.rank.get(e._1)),
    }

  val defaultPhasesCanonical =
    dag.defaultPhasesLoaded implies (dag.defaultPhaseCount == 12 and dag.defaultOrderValid)

  val configDefaultsApplied =
    dag.configParsed implies all {
      dag.cfgATimeout == 10,
      dag.cfgARecover,
      dag.cfgAEnabled,
      dag.cfgBTimeout == 15,
      not(dag.cfgCRecover),
      dag.cfgCEnabled,
    }

  val exitCodeMatchesReason =
    dag.exitCodeResolved implies (
      if (dag.resolvedReason == ReasonClusterDowning) dag.exitCode == -1
      else dag.exitCode == 0
    )

  val invariant = all {
    cycleRejectedBySort,
    acyclicSortedInTopoOrder,
    defaultPhasesCanonical,
    configDefaultsApplied,
    exitCodeMatchesReason,
  }

  // Positive witness runs.
  run topologicalSortDiamondTest =
    init
      .then(addDependency(1, 0))
      .then(addDependency(2, 0))
      .then(addDependency(2, 1))
      .then(sortPhases).expect(
        dag.sortStatus == SortOk
          and dag.rank.get(0) < dag.rank.get(1)
          and dag.rank.get(1) < dag.rank.get(2)
          and invariant
      )

  run detectSelfCycleTest =
    init
      .then(addDependency(0, 0))
      .then(sortPhases).expect(dag.sortStatus == SortCycleError and invariant)

  run detectTwoCycleTest =
    init
      .then(addDependency(1, 0))
      .then(addDependency(0, 1))
      .then(sortPhases).expect(dag.sortStatus == SortCycleError and invariant)

  run detectThreeCycleTest =
    init
      .then(addDependency(2, 1))
      .then(addDependency(1, 0))
      .then(addDependency(0, 2))
      .then(sortPhases).expect(dag.sortStatus == SortCycleError and invariant)

  run defaultPhasesAndConfigTest =
    init
      .then(loadDefaultPhases).expect(dag.defaultPhaseCount == 12 and dag.defaultOrderValid and invariant)
      .then(parseConfigPhases).expect(configDefaultsApplied and invariant)

  run defaultExitCodeNoneTest =
    init
      .then(resolveExitCode(ReasonNone)).expect(dag.exitCode == 0 and invariant)

  run clusterDowningExitCodeTest =
    init
      .then(resolveExitCode(ReasonClusterDowning)).expect(dag.exitCode == -1 and invariant)

  // Negative control runs (each breaks its target leaf invariant and `invariant`).
  run allowCycleBreaksInvariantTest =
    initAllowCycle
      .then(addDependency(1, 0))
      .then(addDependency(0, 1))
      .then(sortPhases).expect(not(cycleRejectedBySort) and not(invariant))

  run reverseTopoOrderBreaksInvariantTest =
    initReverseTopoOrder
      .then(addDependency(1, 0))
      .then(sortPhases).expect(not(acyclicSortedInTopoOrder) and not(invariant))

  run missingDefaultPhaseBreaksInvariantTest =
    initMissingDefaultPhase
      .then(loadDefaultPhases).expect(not(defaultPhasesCanonical) and not(invariant))

  run wrongConfigDefaultsBreaksInvariantTest =
    initWrongConfigDefaults
      .then(parseConfigPhases).expect(not(configDefaultsApplied) and not(invariant))

  run wrongExitCodeBreaksInvariantTest =
    initWrongExitCode
      .then(resolveExitCode(ReasonClusterDowning)).expect(not(exitCodeMatchesReason) and not(invariant))
}
