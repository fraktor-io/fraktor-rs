// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// The config crate-family boundary that `xtask crate-boundary` enforces over
// `cargo metadata --no-deps` (docs/design/config-hocon-architecture.md sections 2.2 and 9.1).
// Each `declare` adds one dependency to the workspace; `violations` and `passes`
// are what the command reports for the workspace declared so far.
module crate_boundary {
  type Edge = { package: str, dependency: str, kind: str, optional: bool, path: bool }
  type Violation = { package: str, dependency: str, kind: str, reason: str }

  pure val CONFIG = Set("fraktor-config-domain", "fraktor-config-port", "fraktor-config-kernel",
    "fraktor-config-adaptor-std", "fraktor-config")
  pure val ENTRIES = Set("fraktor-config-kernel", "fraktor-config")
  pure val FACADES = Set("fraktor-actor", "fraktor-actor-typed", "fraktor-stream", "fraktor-remote",
    "fraktor-persistence")
  pure val OTHERS = Set("fraktor-actor-kernel", "fraktor-stream-port", "fraktor-remote-domain",
    "fraktor-actor-adaptor-std", "fraktor-remote-kernel")
  pure val PACKAGES = CONFIG.union(FACADES).union(OTHERS)
  pure val EXTERNAL = "serde"
  pure val KINDS = Set("normal", "build", "dev")

  var edges: Set[Edge]
  var violations: Set[Violation]
  var passes: bool

  // A config crate is named by the family, whether it is a path, registry, or git dependency.
  pure def reachesConfig(e: Edge): bool = CONFIG.contains(e.dependency)

  // The one approved exception (2026-12-27, #3101): the remote kernel reads the `Config` values that
  // arrive in messages with the HOCON parser, as Pekko's MiscMessageSerializer.scala:553-556 does.
  pure def approved(e: Edge): bool = and {
    e.package == "fraktor-remote-kernel",
    e.dependency == "fraktor-config-kernel",
    e.kind == "normal",
  }

  pure def verdict(e: Edge): str =
    if (CONFIG.contains(e.package))
      (if (reachesConfig(e)) "allowed" else if (not(e.path)) "external-crate" else "leaves-family")
    else if (FACADES.contains(e.package) and ENTRIES.contains(e.dependency))
      (if (e.kind == "normal" and e.optional) "allowed" else "facade-not-optional")
    else if (approved(e)) "allowed"
    else if (reachesConfig(e)) "reaches-config"
    else "allowed"

  pure def found(es: Set[Edge]): Set[Violation] =
    es.filter(e => verdict(e) != "allowed")
      .map(e => { package: e.package, dependency: e.dependency, kind: e.kind, reason: verdict(e) })

  pure def reported(e: Edge, reason: str, vs: Set[Violation]): bool =
    vs.contains({ package: e.package, dependency: e.dependency, kind: e.kind, reason: reason })

  pure def clean(e: Edge, vs: Set[Violation]): bool =
    vs.forall(v => not(v.package == e.package and v.dependency == e.dependency and v.kind == e.kind))

  action init = all { edges' = Set(), violations' = Set(), passes' = true }

  action declare(e: Edge): bool = all {
    // Cargo holds one declaration per dependency and table, so a redeclaration replaces it.
    val declared = edges.filter(x => not(x.package == e.package and x.dependency == e.dependency
      and x.kind == e.kind)).union(Set(e))
    all { edges' = declared, violations' = found(declared), passes' = found(declared) == Set() }
  }

  action step = {
    nondet package = PACKAGES.oneOf()
    nondet dependency = PACKAGES.union(Set(EXTERNAL)).oneOf()
    nondet kind = KINDS.oneOf()
    nondet optional = Bool.oneOf()
    nondet viaPath = Bool.oneOf()
    all {
      package != dependency,
      declare({ package: package, dependency: dependency, kind: kind, optional: optional and kind != "dev",
        path: viaPath and dependency != EXTERNAL }),
    }
  }

  // A walk over the config edges of two kernels, dense enough to meet the approved exception and
  // each of its neighbours: the same edge in another table, another config crate, another kernel.
  action remoteKernelEdge = {
    nondet dependency = CONFIG.oneOf()
    nondet kind = KINDS.oneOf()
    declare({ package: "fraktor-remote-kernel", dependency: dependency, kind: kind, optional: false, path: true })
  }

  action actorKernelEdge = {
    nondet dependency = CONFIG.oneOf()
    nondet kind = KINDS.oneOf()
    declare({ package: "fraktor-actor-kernel", dependency: dependency, kind: kind, optional: false, path: true })
  }

  action kernelStep = any { remoteKernelEdge, actorKernelEdge }

  // What a check that waves `e` through would report after it is declared.
  action declareWaved(e: Edge): bool = {
    val declared = edges.union(Set(e))
    val left = found(declared).filter(v => not(v.package == e.package and v.dependency == e.dependency
      and v.kind == e.kind))
    all { edges' = declared, violations' = left, passes' = left == Set() }
  }

  // Negative control: the exception covers every kernel.
  action mutantAnyKernel = declareWaved({ package: "fraktor-actor-kernel", dependency: "fraktor-config-kernel",
    kind: "normal", optional: false, path: true })

  // Negative control: the exception covers every config entry crate.
  action mutantAnyEntry = declareWaved({ package: "fraktor-remote-kernel", dependency: "fraktor-config",
    kind: "normal", optional: false, path: true })

  // Negative control: the exception covers every dependency table.
  action mutantAnyKind = declareWaved({ package: "fraktor-remote-kernel", dependency: "fraktor-config-kernel",
    kind: "build", optional: false, path: true })

  action kernelStepAnyKernel = any { kernelStep, mutantAnyKernel }
  action kernelStepAnyEntry = any { kernelStep, mutantAnyEntry }
  action kernelStepAnyKind = any { kernelStep, mutantAnyKind }

  // A config crate never depends on a workspace crate outside the family.
  val outboundFamilyClosed = edges.forall(e =>
    (CONFIG.contains(e.package) and e.path and not(CONFIG.contains(e.dependency)))
      implies reported(e, "leaves-family", violations))
  // A config crate never depends on a crate from outside the workspace.
  val externalCratesRejected = edges.forall(e =>
    (CONFIG.contains(e.package) and not(e.path) and not(reachesConfig(e)))
      implies reported(e, "external-crate", violations))
  // No kernel, domain, port, or other non-facade package reaches config outside the approved exception.
  val inboundKernelFree = edges.forall(e =>
    (OTHERS.contains(e.package) and reachesConfig(e) and not(approved(e)))
      implies reported(e, "reaches-config", violations))
  // The remote kernel reaches config only through a normal dependency on the config kernel.
  val remoteKernelExceptionOnly = edges.forall(e =>
    (e.package == "fraktor-remote-kernel" and reachesConfig(e))
      implies (clean(e, violations) iff (e.dependency == "fraktor-config-kernel" and e.kind == "normal")))
  // A facade reaches config only through an optional normal dependency on an entry crate.
  val facadeOptionalOnly = edges.forall(e =>
    (FACADES.contains(e.package) and reachesConfig(e))
      implies (clean(e, violations) iff (ENTRIES.contains(e.dependency) and e.kind == "normal" and e.optional)))
  // The command fails exactly when it reports a violation, and reports only declared edges.
  val passesIffClean = and {
    passes == (violations == Set()),
    violations.forall(v => edges.exists(e => e.package == v.package and e.dependency == v.dependency
      and e.kind == v.kind)),
  }
  val invariant = and {
    outboundFamilyClosed,
    externalCratesRejected,
    inboundKernelFree,
    remoteKernelExceptionOnly,
    facadeOptionalOnly,
    passesIffClean,
  }

  run cleanTest =
    init
      .then(declare({ package: "fraktor-config-kernel", dependency: "fraktor-config-domain", kind: "normal",
        optional: false, path: true }))
      .then(declare({ package: "fraktor-config", dependency: "fraktor-config-adaptor-std", kind: "normal",
        optional: true, path: true }))
      .then(declare({ package: "fraktor-actor", dependency: "fraktor-config", kind: "normal", optional: true,
        path: true }))
      .then(declare({ package: "fraktor-stream", dependency: "fraktor-config-kernel", kind: "normal",
        optional: true, path: true }))
      .then(declare({ package: "fraktor-actor-kernel", dependency: EXTERNAL, kind: "normal", optional: false,
        path: false }))
      .expect(passes and invariant)

  run outboundTest =
    init
      .then(declare({ package: "fraktor-config-kernel", dependency: "fraktor-actor-kernel", kind: "normal",
        optional: false, path: true }))
      .then(declare({ package: "fraktor-config-domain", dependency: "fraktor-stream-port", kind: "dev",
        optional: false, path: true }))
      .expect(not(passes) and invariant)

  run externalTest =
    init
      .then(declare({ package: "fraktor-config-port", dependency: EXTERNAL, kind: "normal", optional: false,
        path: false }))
      .then(declare({ package: "fraktor-config", dependency: EXTERNAL, kind: "build", optional: true,
        path: false }))
      .expect(not(passes) and invariant)

  run inboundTest =
    init
      .then(declare({ package: "fraktor-actor-kernel", dependency: "fraktor-config-kernel", kind: "normal",
        optional: true, path: true }))
      .then(declare({ package: "fraktor-stream-port", dependency: "fraktor-config-domain", kind: "dev",
        optional: false, path: true }))
      .then(declare({ package: "fraktor-actor-adaptor-std", dependency: "fraktor-config", kind: "build",
        optional: false, path: true }))
      .then(declare({ package: "fraktor-remote-domain", dependency: "fraktor-config-kernel", kind: "normal",
        optional: false, path: false }))
      .expect(not(passes) and invariant)

  run approvedExceptionTest =
    init
      .then(declare({ package: "fraktor-remote-kernel", dependency: "fraktor-config-kernel", kind: "normal",
        optional: false, path: true }))
      .expect(passes and invariant)

  run exceptionNeighboursTest =
    init
      .then(declare({ package: "fraktor-remote-kernel", dependency: "fraktor-config", kind: "normal",
        optional: false, path: true }))
      .then(declare({ package: "fraktor-remote-kernel", dependency: "fraktor-config-kernel", kind: "dev",
        optional: false, path: true }))
      .then(declare({ package: "fraktor-actor-kernel", dependency: "fraktor-config-kernel", kind: "normal",
        optional: false, path: true }))
      .expect(violations.size() == 3 and invariant)

  run facadeTest =
    init
      .then(declare({ package: "fraktor-actor", dependency: "fraktor-config", kind: "normal", optional: false,
        path: true }))
      .then(declare({ package: "fraktor-stream", dependency: "fraktor-config-kernel", kind: "build",
        optional: true, path: true }))
      .then(declare({ package: "fraktor-remote", dependency: "fraktor-config-domain", kind: "normal",
        optional: true, path: true }))
      .then(declare({ package: "fraktor-actor-typed", dependency: "fraktor-config", kind: "dev", optional: false,
        path: true }))
      .expect(not(passes) and invariant)
}
