// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// How `xtask cluster-boundary` judges the name of a package and its dependencies from and into the
// cluster family (#884). The crates and the directions are those of the crate map and the diagram in
// docs/design/cluster-port-plan.md section 2.
//
// Pekko: no counterpart.
module cluster_family_rules {
  // fraktor-added: the table of `cargo metadata` that declares a dependency.
  type Kind = Normal | Build | Dev

  // fraktor-added: what the command says about the name of a package.
  type Family = Registered | Unregistered | NotInFamily

  // fraktor-added: one package that declares every dependency of the model in one table, and the
  // dependencies that the command reports, by their reason.
  type Contract = {
    package: str, kind: Kind, family: Family,
    wrong: Set[str], facades: Set[str], external: Set[str],
  }

  // fraktor-added: the edges that the diagram draws, and the bundles over the kernels of their layer.
  pure val ARROWS: str -> Set[str] = Map(
    "fraktor-coordination" -> Set("fraktor-actor-kernel", "fraktor-coordination-kernel-domain"),
    "fraktor-coordination-kernel-domain" -> Set(),
    "fraktor-cluster-kernel-domain" -> Set(),
    "fraktor-cluster-kernel" ->
      Set("fraktor-cluster-kernel-domain", "fraktor-remote-kernel", "fraktor-coordination", "fraktor-config-kernel"),
    "fraktor-cluster" -> Set("fraktor-cluster-kernel", "fraktor-remote"),
    "fraktor-cluster-tools" -> Set("fraktor-cluster-kernel", "fraktor-coordination"),
    "fraktor-cluster-typed" -> Set("fraktor-actor-typed", "fraktor-cluster-kernel", "fraktor-cluster-tools",
      "fraktor-distributed-data-kernel"),
    "fraktor-distributed-data-kernel-domain" -> Set(),
    "fraktor-distributed-data-port" -> Set(),
    "fraktor-distributed-data-kernel" -> Set("fraktor-cluster-kernel", "fraktor-distributed-data-kernel-domain",
      "fraktor-distributed-data-port"),
    "fraktor-distributed-data-adaptor-lmdb" -> Set("fraktor-distributed-data-port"),
    "fraktor-distributed-data" -> Set("fraktor-distributed-data-kernel", "fraktor-distributed-data-adaptor-lmdb",
      "fraktor-cluster"),
    "fraktor-cluster-sharding-kernel-domain" -> Set(),
    "fraktor-cluster-sharding-kernel" -> Set("fraktor-cluster-kernel", "fraktor-distributed-data-kernel",
      "fraktor-cluster-tools", "fraktor-cluster-sharding-kernel-domain"),
    "fraktor-cluster-sharding" -> Set("fraktor-cluster-sharding-kernel", "fraktor-cluster",
      "fraktor-distributed-data"),
    "fraktor-cluster-sharding-typed" -> Set("fraktor-cluster-typed", "fraktor-cluster-sharding-kernel")
  )

  // fraktor-added: the height of a crate in the diagram. Every drawn edge goes down.
  pure val HEIGHTS: str -> int = Map(
    "fraktor-actor-port" -> 0,
    "fraktor-actor-kernel-domain" -> 0,
    "fraktor-config-kernel" -> 0,
    "fraktor-coordination-kernel-domain" -> 0,
    "fraktor-cluster-kernel-domain" -> 0,
    "fraktor-distributed-data-kernel-domain" -> 0,
    "fraktor-distributed-data-port" -> 0,
    "fraktor-cluster-sharding-kernel-domain" -> 0,
    "fraktor-actor-kernel" -> 1,
    "fraktor-distributed-data-adaptor-lmdb" -> 1,
    "fraktor-actor" -> 2,
    "fraktor-actor-typed" -> 2,
    "fraktor-remote-kernel" -> 2,
    "fraktor-coordination" -> 2,
    "fraktor-remote" -> 3,
    "fraktor-cluster-kernel" -> 3,
    "fraktor-cluster" -> 4,
    "fraktor-cluster-tools" -> 4,
    "fraktor-distributed-data-kernel" -> 4,
    "fraktor-distributed-data" -> 5,
    "fraktor-cluster-typed" -> 5,
    "fraktor-cluster-sharding-kernel" -> 5,
    "fraktor-cluster-sharding" -> 6,
    "fraktor-cluster-sharding-typed" -> 6
  )

  // fraktor-added: names that begin like the family, one for each prefix, and that nobody registered.
  pure val STRANGERS = Set("fraktor-coordination-lease", "fraktor-cluster-gossip", "fraktor-distributed-data-lmdb")

  // fraktor-added: the crates that are translated to Lean.
  pure val DOMAINS = Set("fraktor-coordination-kernel-domain", "fraktor-cluster-kernel-domain",
    "fraktor-distributed-data-kernel-domain", "fraktor-cluster-sharding-kernel-domain")

  // fraktor-added: the crates without any dependency.
  pure val LEAVES = DOMAINS.union(Set("fraktor-distributed-data-port"))

  // fraktor-added: the crates that wire a kernel to its adaptors.
  pure val BUNDLES = Set("fraktor-cluster", "fraktor-distributed-data", "fraktor-cluster-sharding")

  // fraktor-added: the crate that only its own pull request may give an external crate (D8).
  pure val LMDB = "fraktor-distributed-data-adaptor-lmdb"

  // fraktor-added: a logging facade, and any other crate from outside the repository.
  pure val OUTSIDE = Set("tracing", "serde")

  // fraktor-added: what no crate of the family may use. The plan names none of these crates of the
  // repository, and the last name is one that only its path shows to be of the repository.
  pure val UNNAMED =
    STRANGERS.union(Set("parking_lot", "fraktor-persistence-kernel", "fraktor-stream-kernel", "workspace-helper"))

  // fraktor-added: every dependency that a package of the model declares.
  pure val DEPENDENCIES = HEIGHTS.keys().union(UNNAMED).union(OUTSIDE)

  // fraktor-added: every package of the model.
  pure val PACKAGES = ARROWS.keys().union(STRANGERS)
    .union(Set("fraktor-persistence-kernel", "fraktor-stream-kernel", "workspace-helper"))

  // fraktor-added: the dependencies that the command lets through.
  pure def passed(c: Contract): Set[str] =
    DEPENDENCIES.exclude(c.wrong).exclude(c.facades).exclude(c.external)

  // fraktor-added: what holds for the edges inside the repository of a registered crate.
  pure def goesDown(c: Contract): bool = and {
    ARROWS.get(c.package).subseteq(passed(c)),
    HEIGHTS.keys().intersect(passed(c)).forall(d => HEIGHTS.get(d) < HEIGHTS.get(c.package)),
    UNNAMED.subseteq(c.wrong),
    LEAVES.contains(c.package) implies c.wrong == DEPENDENCIES,
    not(BUNDLES.contains(c.package)) implies BUNDLES.subseteq(c.wrong),
    passed(c).contains("fraktor-config-kernel") iff
      (BUNDLES.contains(c.package) or c.package == "fraktor-cluster-kernel"),
    passed(c).contains("fraktor-coordination-kernel-domain") iff c.package == "fraktor-coordination",
  }

  // fraktor-added: what holds for the edges of a registered crate that leave the repository.
  pure def leavesByTheRules(c: Contract): bool = and {
    c.facades == Set("tracing") iff
      not(LEAVES.contains(c.package) or BUNDLES.contains(c.package) or c.package == LMDB),
    c.facades == Set("tracing") or c.facades == Set(),
    c.external == OUTSIDE iff (c.package == LMDB and c.kind != Dev),
    c.external == OUTSIDE or c.external == Set(),
    OUTSIDE.intersect(c.wrong) == Set() or LEAVES.contains(c.package),
  }

  // fraktor-added: what holds for the edges of every other package into the family.
  pure def reachesNoDomain(c: Contract): bool = and {
    c.facades == Set(),
    c.external == Set(),
    DOMAINS.subseteq(c.wrong),
    c.wrong.subseteq(ARROWS.keys()),
    c.package == "fraktor-persistence-kernel" implies c.wrong == ARROWS.keys(),
    c.package != "fraktor-persistence-kernel" implies c.wrong == DOMAINS,
  }

  // fraktor-added: the registration and the directions of section 2 of the plan.
  pure def contractHolds(c: Contract): bool = and {
    c.family == Registered iff ARROWS.keys().contains(c.package),
    c.family == Unregistered iff STRANGERS.contains(c.package),
    if (ARROWS.keys().contains(c.package)) (goesDown(c) and leavesByTheRules(c)) else reachesNoDomain(c),
  }
}

module cluster_family_boundary {
  import cluster_family_rules.*

  // fraktor-added: the layers of the actor kernel, which come as one.
  pure val ACTOR_LAYERS = Set("fraktor-actor-port", "fraktor-actor-kernel-domain", "fraktor-actor-kernel")

  // fraktor-added: the classic crates that the typed crates and sharding build on.
  pure val CLASSIC = Set("fraktor-cluster-kernel-domain", "fraktor-cluster-kernel", "fraktor-cluster-tools",
    "fraktor-distributed-data-kernel-domain", "fraktor-distributed-data-kernel").union(ACTOR_LAYERS)

  // fraktor-added: the table `directs_to`, which names every dependency that a registered crate may have.
  pure val DIRECTS: str -> Set[str] = Map(
    "fraktor-coordination" -> ACTOR_LAYERS.union(Set("fraktor-coordination-kernel-domain")),
    "fraktor-coordination-kernel-domain" -> Set(),
    "fraktor-cluster-kernel-domain" -> Set(),
    "fraktor-cluster-kernel" -> ACTOR_LAYERS.union(Set("fraktor-remote-kernel", "fraktor-config-kernel",
      "fraktor-cluster-kernel-domain", "fraktor-coordination")),
    "fraktor-cluster" -> Set("fraktor-actor-kernel", "fraktor-actor", "fraktor-remote-kernel", "fraktor-remote",
      "fraktor-config-kernel", "fraktor-cluster-kernel", "fraktor-coordination"),
    "fraktor-cluster-tools" -> ACTOR_LAYERS.union(Set("fraktor-remote-kernel", "fraktor-cluster-kernel-domain",
      "fraktor-cluster-kernel", "fraktor-coordination")),
    "fraktor-cluster-typed" ->
      CLASSIC.union(Set("fraktor-actor-typed", "fraktor-remote-kernel", "fraktor-coordination")),
    "fraktor-distributed-data-kernel-domain" -> Set(),
    "fraktor-distributed-data-port" -> Set(),
    "fraktor-distributed-data-kernel" -> ACTOR_LAYERS.union(Set("fraktor-remote-kernel", "fraktor-cluster-kernel-domain",
      "fraktor-cluster-kernel", "fraktor-distributed-data-kernel-domain", "fraktor-distributed-data-port")),
    "fraktor-distributed-data-adaptor-lmdb" -> Set("fraktor-distributed-data-port"),
    "fraktor-distributed-data" -> Set("fraktor-actor-kernel", "fraktor-config-kernel",
      "fraktor-distributed-data-kernel", "fraktor-distributed-data-port", "fraktor-distributed-data-adaptor-lmdb",
      "fraktor-cluster-kernel", "fraktor-cluster"),
    "fraktor-cluster-sharding-kernel-domain" -> Set(),
    "fraktor-cluster-sharding-kernel" ->
      CLASSIC.union(Set("fraktor-remote-kernel", "fraktor-coordination", "fraktor-cluster-sharding-kernel-domain")),
    "fraktor-cluster-sharding" -> Set("fraktor-actor-kernel", "fraktor-config-kernel",
      "fraktor-cluster-sharding-kernel", "fraktor-cluster-tools", "fraktor-cluster-kernel", "fraktor-cluster",
      "fraktor-distributed-data-kernel", "fraktor-distributed-data"),
    "fraktor-cluster-sharding-typed" -> CLASSIC.union(Set("fraktor-actor-typed", "fraktor-cluster-typed",
      "fraktor-cluster-sharding-kernel-domain", "fraktor-cluster-sharding-kernel"))
  )

  // fraktor-added: one record, whose contract holds the input and the answer of the command.
  type State = { seen: Contract }

  // fraktor-added: the package and the table that a call of the command gets.
  type Call = { package: str, kind: Kind }

  // fraktor-added: the call that a replay makes. A mutant makes the same call and expects another answer.
  type Action =
    | Init(Call)
    | Judge(Call)
    | MutantUnregisteredPasses(Call)
    | MutantToolsUseDistributedData(Call)
    | MutantFacadeInKernel(Call)
    | MutantLmdbCrateApproved(Call)
    | MutantPersistenceUsesCluster(Call)

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the call for the replay.
  var lastAction: Action

  // fraktor-added: `source_of` and `edge_verdict` for a registered crate.
  pure def judgedInside(package: str, kind: Kind): Contract = {
    val isLeaf = LEAVES.contains(package)
    val isLmdb = package == LMDB
    {
      package: package, kind: kind, family: Registered,
      wrong: DEPENDENCIES.exclude(DIRECTS.get(package)).exclude(if (isLeaf) Set() else OUTSIDE),
      facades: if (isLeaf or isLmdb or BUNDLES.contains(package)) Set() else Set("tracing"),
      external: if (isLmdb and kind != Dev) OUTSIDE else Set(),
    }
  }

  // fraktor-added: `source_of` and `edge_verdict` for every other package.
  pure def judgedOutside(package: str, kind: Kind): Contract = {
    package: package, kind: kind,
    family: if (STRANGERS.contains(package)) Unregistered else NotInFamily,
    wrong: if (package == "fraktor-persistence-kernel") DIRECTS.keys() else DOMAINS,
    facades: Set(), external: Set(),
  }

  // fraktor-added: the answer of the command.
  pure def judged(package: str, kind: Kind): Contract =
    if (DIRECTS.keys().contains(package)) judgedInside(package, kind) else judgedOutside(package, kind)

  // fraktor-added: starts with a package that has nothing to do with the family.
  action init: bool = all {
    state' = { seen: judged("fraktor-stream-kernel", Normal) },
    lastAction' = Init({ package: "fraktor-stream-kernel", kind: Normal }),
  }

  // fraktor-added: one call of the command.
  action judge(package: str, kind: Kind): bool = all {
    state' = { seen: judged(package, kind) },
    lastAction' = Judge({ package: package, kind: kind }),
  }

  // fraktor-added: every package in every table.
  action step: bool = {
    nondet package = PACKAGES.oneOf()
    nondet kind = Set(Normal, Build, Dev).oneOf()
    judge(package, kind)
  }

  // fraktor-added: negative control, a name of the family that passes although nobody registered it.
  action mutantUnregisteredPasses: bool = all {
    state' = { seen: { ...judged("fraktor-cluster-gossip", Normal), family: NotInFamily } },
    lastAction' = MutantUnregisteredPasses({ package: "fraktor-cluster-gossip", kind: Normal }),
  }

  // fraktor-added: negative control, a direction that the diagram does not have.
  action mutantToolsUseDistributedData: bool = {
    val real = judged("fraktor-cluster-tools", Normal)
    all {
      state' = { seen: { ...real, wrong: real.wrong.exclude(Set("fraktor-distributed-data-kernel")) } },
      lastAction' = MutantToolsUseDistributedData({ package: "fraktor-cluster-tools", kind: Normal }),
    }
  }

  // fraktor-added: negative control, a kernel that may write log records.
  action mutantFacadeInKernel: bool = all {
    state' = { seen: { ...judged("fraktor-cluster-kernel", Normal), facades: Set() } },
    lastAction' = MutantFacadeInKernel({ package: "fraktor-cluster-kernel", kind: Normal }),
  }

  // fraktor-added: negative control, an adaptor that takes any external crate before D8 is decided.
  action mutantLmdbCrateApproved: bool = all {
    state' = { seen: { ...judged(LMDB, Normal), external: Set() } },
    lastAction' = MutantLmdbCrateApproved({ package: LMDB, kind: Normal }),
  }

  // fraktor-added: negative control, a persistence crate that counts as any other package.
  action mutantPersistenceUsesCluster: bool = all {
    state' = { seen: { ...judged("fraktor-persistence-kernel", Normal), wrong: DOMAINS } },
    lastAction' = MutantPersistenceUsesCluster({ package: "fraktor-persistence-kernel", kind: Normal }),
  }

  // fraktor-added: the contract at every step.
  val invariant: bool = contractHolds(state.seen)

  // fraktor-added: a registered name, one unregistered name for each prefix, and names outside the family.
  run registrationTest = init
    .expect(state.seen.family == NotInFamily and invariant)
    .then(judge("fraktor-cluster", Normal)).expect(state.seen.family == Registered and invariant)
    .then(judge("fraktor-cluster-gossip", Normal)).expect(state.seen.family == Unregistered and invariant)
    .then(judge("fraktor-coordination-lease", Build)).expect(state.seen.family == Unregistered and invariant)
    .then(judge("fraktor-distributed-data-lmdb", Dev)).expect(state.seen.family == Unregistered and invariant)
    .then(judge("fraktor-persistence-kernel", Normal)).expect(state.seen.family == NotInFamily and invariant)

  // fraktor-added: directions of each layer, and the exceptions of the plan.
  run directionTest = init
    .then(judge("fraktor-cluster-kernel-domain", Dev)).expect(passed(state.seen) == Set() and invariant)
    .then(judge("fraktor-cluster-kernel", Normal))
    .expect(passed(state.seen).contains("fraktor-config-kernel") and invariant)
    .then(judge("fraktor-cluster-tools", Normal))
    .expect(state.seen.wrong.contains("fraktor-distributed-data-kernel") and invariant)
    .then(judge("fraktor-distributed-data-kernel", Normal))
    .expect(state.seen.wrong.contains("fraktor-coordination") and invariant)
    .then(judge("fraktor-cluster-sharding", Normal))
    .expect(passed(state.seen).contains("fraktor-distributed-data") and invariant)
    .then(judge("fraktor-persistence-kernel", Normal))
    .expect(state.seen.wrong.contains("fraktor-cluster") and invariant)

  // fraktor-added: crates from outside the repository, for each table where the table counts.
  run externalTest = init
    .then(judge("fraktor-cluster-kernel", Normal)).expect(state.seen.facades == Set("tracing") and invariant)
    .then(judge("fraktor-cluster", Normal)).expect(OUTSIDE.subseteq(passed(state.seen)) and invariant)
    .then(judge(LMDB, Normal)).expect(state.seen.external == OUTSIDE and invariant)
    .then(judge(LMDB, Build)).expect(state.seen.external == OUTSIDE and invariant)
    .then(judge(LMDB, Dev)).expect(state.seen.external == Set() and invariant)

  // fraktor-added: this negative control breaks the contract.
  run mutantUnregisteredPassesTest = init.then(mutantUnregisteredPasses).expect(not(invariant))

  // fraktor-added: this negative control breaks the contract.
  run mutantToolsUseDistributedDataTest = init.then(mutantToolsUseDistributedData).expect(not(invariant))

  // fraktor-added: this negative control breaks the contract.
  run mutantFacadeInKernelTest = init.then(mutantFacadeInKernel).expect(not(invariant))

  // fraktor-added: this negative control breaks the contract.
  run mutantLmdbCrateApprovedTest = init.then(mutantLmdbCrateApproved).expect(not(invariant))

  // fraktor-added: this negative control breaks the contract.
  run mutantPersistenceUsesClusterTest = init.then(mutantPersistenceUsesCluster).expect(not(invariant))
}
