// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// Models the fail-closed affected-crate + transitive reverse-dependency scope
// selection for merge_group Stage 2 tests (#2070).
module merge_group_scope {
  type ScopeInput = {
    diffReadable: bool,
    hasChanges: bool,
    allCratePaths: bool,
    // 4-crate DAG: port (0) <- kernel (1) <- actor (2) <- typed (3)
    touchedPort: bool,
    touchedKernel: bool,
    touchedActor: bool,
    touchedTyped: bool
  }

  var stepIndex: int
  var lastMode: str
  var selPort: bool
  var selKernel: bool
  var selActor: bool
  var selTyped: bool
  var lastReadable: bool
  var lastHasChanges: bool
  var lastAllCrate: bool

  pure def scopeDecision(diffReadable: bool, hasChanges: bool, allCratePaths: bool): str =
    if (diffReadable and hasChanges and allCratePaths) "selected" else "full"

  pure def propagateReverseDep(pkgSelected: bool, depSelected: bool): bool =
    pkgSelected or depSelected

  pure def isReverseDepClosed(pkgSelected: bool, depSelected: bool): bool =
    not(depSelected) or pkgSelected

  pure val cases: List[ScopeInput] = [
    // 0: leaf crate typed changed -> only typed selected
    { diffReadable: true, hasChanges: true, allCratePaths: true,
      touchedPort: false, touchedKernel: false, touchedActor: false, touchedTyped: true },
    // 1: kernel changed -> kernel, actor, typed selected (transitive reverse dependents)
    { diffReadable: true, hasChanges: true, allCratePaths: true,
      touchedPort: false, touchedKernel: true, touchedActor: false, touchedTyped: false },
    // 2: port changed -> all 4 crates selected
    { diffReadable: true, hasChanges: true, allCratePaths: true,
      touchedPort: true, touchedKernel: false, touchedActor: false, touchedTyped: false },
    // 3: root Cargo.toml / workflow / tools changed -> fail-closed full workspace
    { diffReadable: true, hasChanges: true, allCratePaths: false,
      touchedPort: false, touchedKernel: false, touchedActor: true, touchedTyped: false },
    // 4: empty diff -> fail-closed full workspace
    { diffReadable: true, hasChanges: false, allCratePaths: true,
      touchedPort: false, touchedKernel: false, touchedActor: false, touchedTyped: false },
    // 5: unreadable diff -> fail-closed full workspace
    { diffReadable: false, hasChanges: false, allCratePaths: false,
      touchedPort: false, touchedKernel: false, touchedActor: false, touchedTyped: false }
  ]

  action init = all {
    stepIndex' = 0,
    lastMode' = "full",
    selPort' = false,
    selKernel' = false,
    selActor' = false,
    selTyped' = false,
    lastReadable' = false,
    lastHasChanges' = false,
    lastAllCrate' = false,
  }

  action apply(c: ScopeInput): bool = {
    val mode = scopeDecision(c.diffReadable, c.hasChanges, c.allCratePaths)
    val p = if (mode == "selected") c.touchedPort else false
    val k = if (mode == "selected") propagateReverseDep(c.touchedKernel, p) else false
    val a = if (mode == "selected") propagateReverseDep(c.touchedActor, k) else false
    val t = if (mode == "selected") propagateReverseDep(c.touchedTyped, a) else false
    all {
      stepIndex' = stepIndex + 1,
      lastMode' = mode,
      selPort' = p,
      selKernel' = k,
      selActor' = a,
      selTyped' = t,
      lastReadable' = c.diffReadable,
      lastHasChanges' = c.hasChanges,
      lastAllCrate' = c.allCratePaths,
    }
  }

  action step = {
    nondet idx = 0.to(cases.length() - 1).oneOf()
    apply(cases[idx])
  }

  action replay = apply(cases[stepIndex % cases.length()])

  val safe = and {
    (not(lastReadable) or not(lastHasChanges) or not(lastAllCrate)) implies (lastMode == "full"),
    (lastReadable and lastHasChanges and lastAllCrate) implies (lastMode == "selected"),
    lastMode == "selected" implies and {
      isReverseDepClosed(selKernel, selPort),
      isReverseDepClosed(selActor, selKernel),
      isReverseDepClosed(selTyped, selActor),
    },
  }

  run leafOnlyTest =
    init.then(apply(cases[0])).expect(lastMode == "selected" and not(selPort) and not(selKernel) and not(selActor) and selTyped)

  run kernelTransitiveTest =
    init.then(apply(cases[1])).expect(lastMode == "selected" and not(selPort) and selKernel and selActor and selTyped)

  run globalTriggerFailClosedTest =
    init.then(apply(cases[3])).expect(lastMode == "full")

  run emptyDiffFailClosedTest =
    init.then(apply(cases[4])).expect(lastMode == "full")

  run unreadableDiffFailClosedTest =
    init.then(apply(cases[5])).expect(lastMode == "full")
}
