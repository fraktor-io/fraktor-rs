// -*- mode: Bluespec; -*-
// spec-kind: interface
//
// Specification of Pekko v2.0.0 built-in dispatchers
// (`pekko.actor.internal-dispatcher`, `pekko.actor.default-blocking-io-dispatcher`)
// and parent dispatcher inheritance (`..`, `Deploy.DispatcherSameAsParent`)
// (Issue #1511).
//
// Pekko v2.0.0 references:
// - `Dispatchers.scala:65-77, 136`
// - `reference.conf:638-676`
// - `Deployer.scala:36`
// - `ActorRefProvider.scala:574, 686-709`

module dispatcher_inheritance {

  // Dispatcher reference tags:
  // "none" | ".." | "default" | "internal" | "blocking" | "custom" | "missing"

  type Verdict = {
    configured: bool,
    resolved: str,
    throughput: int
  }

  type ResolutionState = {
    guardianDisp: str,
    parentDisp: str,
    childDisp: str,
    grandchildDisp: str,
    lastAction: str,
    lastParentAtSpawn: str,
    lastHasDeploy: bool,
    lastDeployInput: str,
    lastPropsInput: str,
    lastConfigured: bool,
    lastResolved: str,
    lastThroughput: int
  }

  pure def isBuiltin(d: str): bool =
    d == "none" or d == "default" or d == "internal" or d == "blocking"

  pure def verifyDispatcher(d: str, customRegistered: bool): Verdict =
    if (d == "none" or d == "default" or d == "internal") {
      { configured: true, resolved: if (d == "none") "default" else d, throughput: 5 }
    } else if (d == "blocking") {
      { configured: true, resolved: "blocking", throughput: 1 }
    } else if (d == "..") {
      { configured: false, resolved: "..", throughput: 0 }
    } else if (d == "custom" and customRegistered) {
      { configured: true, resolved: "custom", throughput: 5 }
    } else {
      { configured: false, resolved: d, throughput: 0 }
    }

  pure def resolveForUserGuardian(propsDisp: str): str =
    if (propsDisp == "..") "default"
    else if (propsDisp == "none") "default"
    else propsDisp

  pure def resolveForActor(hasDeploy: bool, deployDisp: str, propsDisp: str, parentDisp: str): str =
    if (hasDeploy) {
      if (deployDisp == "none") {
        if (propsDisp == "none") "default" else propsDisp
      } else if (deployDisp == "..") {
        if (parentDisp == "none" or parentDisp == "..") "default" else parentDisp
      } else {
        deployDisp
      }
    } else if (propsDisp == "..") {
      if (parentDisp == "none" or parentDisp == "..") "default" else parentDisp
    } else if (propsDisp == "none") {
      "default"
    } else {
      propsDisp
    }

  var state: ResolutionState

  action init: bool = {
    state' = {
      guardianDisp: "default",
      parentDisp: "none",
      childDisp: "none",
      grandchildDisp: "none",
      lastAction: "init",
      lastParentAtSpawn: "default",
      lastHasDeploy: false,
      lastDeployInput: "none",
      lastPropsInput: "default",
      lastConfigured: true,
      lastResolved: "default",
      lastThroughput: 5
    }
  }

  action setUserGuardian(propsDisp: str): bool = {
    val resolved = resolveForUserGuardian(propsDisp)
    val v = verifyDispatcher(resolved, true)
    state' = {
      ...state,
      guardianDisp: if (v.configured) v.resolved else state.guardianDisp,
      lastAction: "setUserGuardian",
      lastParentAtSpawn: "default",
      lastHasDeploy: false,
      lastDeployInput: "none",
      lastPropsInput: propsDisp,
      lastConfigured: v.configured,
      lastResolved: v.resolved,
      lastThroughput: v.throughput
    }
  }

  action spawnParent(hasDeploy: bool, deployDisp: str, propsDisp: str): bool = {
    val parentAtSpawn = state.guardianDisp
    val resolved = resolveForActor(hasDeploy, deployDisp, propsDisp, parentAtSpawn)
    val v = verifyDispatcher(resolved, true)
    state' = {
      ...state,
      parentDisp: if (v.configured) v.resolved else state.parentDisp,
      lastAction: "spawnParent",
      lastParentAtSpawn: parentAtSpawn,
      lastHasDeploy: hasDeploy,
      lastDeployInput: deployDisp,
      lastPropsInput: propsDisp,
      lastConfigured: v.configured,
      lastResolved: v.resolved,
      lastThroughput: v.throughput
    }
  }

  action spawnChild(hasDeploy: bool, deployDisp: str, propsDisp: str): bool = {
    val parentAtSpawn = state.parentDisp
    val resolved = resolveForActor(hasDeploy, deployDisp, propsDisp, parentAtSpawn)
    val v = verifyDispatcher(resolved, true)
    state' = {
      ...state,
      childDisp: if (v.configured) v.resolved else state.childDisp,
      lastAction: "spawnChild",
      lastParentAtSpawn: parentAtSpawn,
      lastHasDeploy: hasDeploy,
      lastDeployInput: deployDisp,
      lastPropsInput: propsDisp,
      lastConfigured: v.configured,
      lastResolved: v.resolved,
      lastThroughput: v.throughput
    }
  }

  action spawnGrandchild(hasDeploy: bool, deployDisp: str, propsDisp: str): bool = {
    val parentAtSpawn = state.childDisp
    val resolved = resolveForActor(hasDeploy, deployDisp, propsDisp, parentAtSpawn)
    val v = verifyDispatcher(resolved, true)
    state' = {
      ...state,
      grandchildDisp: if (v.configured) v.resolved else state.grandchildDisp,
      lastAction: "spawnGrandchild",
      lastParentAtSpawn: parentAtSpawn,
      lastHasDeploy: hasDeploy,
      lastDeployInput: deployDisp,
      lastPropsInput: propsDisp,
      lastConfigured: v.configured,
      lastResolved: v.resolved,
      lastThroughput: v.throughput
    }
  }

  action step: bool = any {
    nondet d = oneOf(Set("none", "..", "default", "internal", "blocking", "custom"))
    setUserGuardian(d),
    nondet hasD = oneOf(Set(false, true))
    nondet dd = oneOf(Set("none", "..", "internal", "blocking", "custom"))
    nondet pd = oneOf(Set("none", "..", "default", "internal", "blocking", "custom", "missing"))
    spawnParent(hasD, dd, pd),
    nondet hasD = oneOf(Set(false, true))
    nondet dd = oneOf(Set("none", "..", "internal", "blocking", "custom"))
    nondet pd = oneOf(Set("none", "..", "default", "internal", "blocking", "custom", "missing"))
    spawnChild(hasD, dd, pd),
    nondet hasD = oneOf(Set(false, true))
    nondet dd = oneOf(Set("none", "..", "internal", "blocking", "custom"))
    nondet pd = oneOf(Set("none", "..", "default", "internal", "blocking", "custom", "missing"))
    spawnGrandchild(hasD, dd, pd),
  }

  // --- Invariants ---

  val builtinsAlwaysConfigured: bool =
    verifyDispatcher("default", false).configured and
    verifyDispatcher("internal", false).configured and
    verifyDispatcher("blocking", false).configured

  val blockingIoThroughputIsOne: bool =
    verifyDispatcher("blocking", false).throughput == 1 and
    verifyDispatcher("internal", false).throughput == 5 and
    verifyDispatcher("default", false).throughput == 5

  val unexpandedSameAsParentRejected: bool =
    not(verifyDispatcher("..", true).configured) and
    not(verifyDispatcher("missing", false).configured)

  val userGuardianNeverSameAsParent: bool =
    state.guardianDisp != ".." and state.guardianDisp != "missing"

  val inheritedNeverUnexpanded: bool =
    state.parentDisp != ".." and
    state.childDisp != ".." and
    state.grandchildDisp != ".." and
    if (state.lastAction == "spawnParent" or state.lastAction == "spawnChild" or state.lastAction == "spawnGrandchild") {
      val expectedParent =
        if (state.lastParentAtSpawn == "none" or state.lastParentAtSpawn == "..") "default"
        else state.lastParentAtSpawn
      if (state.lastHasDeploy and state.lastDeployInput == "..") {
        state.lastResolved == expectedParent
      } else if (state.lastHasDeploy and state.lastDeployInput != "none") {
        state.lastResolved == state.lastDeployInput
      } else if (not(state.lastHasDeploy) and state.lastPropsInput == "..") {
        state.lastResolved == expectedParent
      } else {
        true
      }
    } else {
      true
    }

  val lastThroughputConsistent: bool =
    if (not(state.lastConfigured)) state.lastThroughput == 0
    else if (state.lastResolved == "blocking") state.lastThroughput == 1
    else state.lastThroughput == 5

  val invariant: bool =
    builtinsAlwaysConfigured and
    blockingIoThroughputIsOne and
    unexpandedSameAsParentRejected and
    userGuardianNeverSameAsParent and
    inheritedNeverUnexpanded and
    lastThroughputConsistent

  // --- Positive runs (replayed 1:1 in Rust MBT) ---

  run builtinInternalAndBlockingTest =
    init
      .then(spawnParent(false, "none", "internal"))
      .then(spawnChild(false, "none", "blocking"))
      .then(spawnGrandchild(false, "none", ".."))

  run transitiveParentInheritanceTest =
    init
      .then(spawnParent(false, "none", "custom"))
      .then(spawnChild(false, "none", ".."))
      .then(spawnGrandchild(false, "none", ".."))

  run deploySameAsParentOverridesPropsTest =
    init
      .then(spawnParent(false, "none", "internal"))
      .then(spawnChild(true, "..", "custom"))
      .then(spawnGrandchild(true, "blocking", ".."))

  run deployWithoutDispatcherLeavesPropsSameAsParentUnexpandedTest =
    init
      .then(spawnParent(false, "none", "custom"))
      .then(spawnChild(true, "none", ".."))

  run userGuardianSameAsParentUsesDefaultTest =
    init
      .then(setUserGuardian(".."))
      .then(spawnParent(false, "none", ".."))

  run missingDispatcherRejectedTest =
    init
      .then(spawnParent(false, "none", "missing"))

  // --- Negative-control mutant runs ---

  action bugMissingBuiltinsSpawn(propsDisp: str): bool = {
    state' = {
      ...state,
      lastAction: "spawnParent",
      lastParentAtSpawn: state.guardianDisp,
      lastHasDeploy: false,
      lastDeployInput: "none",
      lastPropsInput: propsDisp,
      lastConfigured: false,
      lastResolved: propsDisp,
      lastThroughput: 0
    }
  }

  run bugMissingBuiltinsTest =
    init.then(bugMissingBuiltinsSpawn("internal"))

  action bugWrongBlockingThroughputSpawn: bool = {
    state' = {
      ...state,
      parentDisp: "blocking",
      lastAction: "spawnParent",
      lastParentAtSpawn: state.guardianDisp,
      lastHasDeploy: false,
      lastDeployInput: "none",
      lastPropsInput: "blocking",
      lastConfigured: true,
      lastResolved: "blocking",
      lastThroughput: 5
    }
  }

  run bugWrongBlockingThroughputTest =
    init.then(bugWrongBlockingThroughputSpawn)

  action bugIgnoresParentInheritanceSpawn: bool = {
    state' = {
      ...state,
      lastAction: "spawnChild",
      lastParentAtSpawn: state.parentDisp,
      lastHasDeploy: false,
      lastDeployInput: "none",
      lastPropsInput: "..",
      lastConfigured: false,
      lastResolved: "..",
      lastThroughput: 0
    }
  }

  run bugIgnoresParentInheritanceTest =
    init
      .then(spawnParent(false, "none", "custom"))
      .then(bugIgnoresParentInheritanceSpawn)

  action bugDeploySameAsParentIgnoredSpawn: bool = {
    state' = {
      ...state,
      childDisp: "custom",
      lastAction: "spawnChild",
      lastParentAtSpawn: state.parentDisp,
      lastHasDeploy: true,
      lastDeployInput: "..",
      lastPropsInput: "custom",
      lastConfigured: true,
      lastResolved: "custom",
      lastThroughput: 5
    }
  }

  run bugDeploySameAsParentIgnoredTest =
    init
      .then(spawnParent(false, "none", "internal"))
      .then(bugDeploySameAsParentIgnoredSpawn)
}
