// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Typed actor system extension registry model (Issue #431).
module typed_extensions {
  pure val KEYS: Set[int] = Set(1, 2)
  var status: int -> str
  var hasOverride: int -> bool
  var source: int -> str
  var createCount: int -> int
  var startupFailed: bool
  var lastOutcome: str

  action initWith(overrides: int -> bool): bool = all {
    status' = KEYS.mapBy(_ => "absent"), hasOverride' = overrides, source' = KEYS.mapBy(_ => "none"),
    createCount' = KEYS.mapBy(_ => 0), startupFailed' = false, lastOutcome' = "none",
  }
  action init: bool = {
    nondet ov1 = oneOf(Set(false, true))
    nondet ov2 = oneOf(Set(false, true))
    initWith(Map(1 -> ov1, 2 -> ov2))
  }
  action beginCreate(k: int): bool = all {
    not(startupFailed), status.get(k) == "absent",
    status' = status.set(k, "creating"), hasOverride' = hasOverride, source' = source,
    createCount' = createCount, startupFailed' = startupFailed, lastOutcome' = "creating",
  }
  action finishCreateOk(k: int): bool = all {
    not(startupFailed), status.get(k) == "creating",
    status' = status.set(k, "created"), hasOverride' = hasOverride,
    source' = source.set(k, if (hasOverride.get(k)) "override" else "default"),
    createCount' = createCount.set(k, createCount.get(k) + 1), startupFailed' = startupFailed,
    lastOutcome' = if (hasOverride.get(k)) "created_override" else "created_default",
  }
  action finishCreateErr(k: int): bool = all {
    not(startupFailed), status.get(k) == "creating",
    status' = status.set(k, "failed"), hasOverride' = hasOverride, source' = source,
    createCount' = createCount.set(k, createCount.get(k) + 1), startupFailed' = startupFailed, lastOutcome' = "failed",
  }
  action registerCreated(k: int): bool = all {
    not(startupFailed), status.get(k) == "created",
    status' = status, hasOverride' = hasOverride, source' = source,
    createCount' = createCount, startupFailed' = startupFailed, lastOutcome' = "cached",
  }
  action registerFailed(k: int): bool = all {
    not(startupFailed), status.get(k) == "failed",
    status' = status, hasOverride' = hasOverride, source' = source,
    createCount' = createCount, startupFailed' = startupFailed, lastOutcome' = "failed",
  }
  action registerReentry(k: int): bool = all {
    not(startupFailed), status.get(k) == "creating",
    status' = status, hasOverride' = hasOverride, source' = source,
    createCount' = createCount, startupFailed' = startupFailed, lastOutcome' = "reentry_rejected",
  }
  action lookupExtension(k: int): bool = all {
    not(startupFailed), status.get(k) != "creating",
    status' = status, hasOverride' = hasOverride, source' = source, createCount' = createCount, startupFailed' = startupFailed,
    lastOutcome' = if (status.get(k) == "created") "cached" else if (status.get(k) == "failed") "failed" else "not_registered",
  }
  action hasExtension(k: int): bool = all {
    not(startupFailed), status.get(k) != "creating",
    status' = status, hasOverride' = hasOverride, source' = source, createCount' = createCount, startupFailed' = startupFailed,
    lastOutcome' = if (status.get(k) == "created") "has_true" else "has_false",
  }
  action startupResolveMissing(isLibrary: bool): bool = all {
    not(startupFailed), status' = status, hasOverride' = hasOverride, source' = source, createCount' = createCount,
    startupFailed' = (if (isLibrary) true else startupFailed),
    lastOutcome' = if (isLibrary) "startup_failed" else "startup_skipped",
  }
  action stutter: bool = all {
    status' = status, hasOverride' = hasOverride, source' = source,
    createCount' = createCount, startupFailed' = startupFailed, lastOutcome' = lastOutcome,
  }
  action step: bool = any {
    nondet k = oneOf(KEYS)
    any {
      beginCreate(k), finishCreateOk(k), finishCreateErr(k),
      registerCreated(k), registerFailed(k), registerReentry(k), lookupExtension(k), hasExtension(k),
    },
    nondet isLib = oneOf(Set(false, true))
    startupResolveMissing(isLib),
    stutter,
  }
  val createAtMostOnce: bool = KEYS.forall(k => createCount.get(k) <= 1)
  val createdHasSource: bool = KEYS.forall(k =>
    (status.get(k) == "created") implies (createCount.get(k) == 1 and source.get(k) == (if (hasOverride.get(k)) "override" else "default"))
  )
  val failedNeverRetries: bool = KEYS.forall(k => (status.get(k) == "failed") implies (createCount.get(k) == 1 and source.get(k) == "none"))
  val creatingHasZeroCreations: bool = KEYS.forall(k => (status.get(k) == "creating") implies (createCount.get(k) == 0))
  val invariant: bool = all { createAtMostOnce, createdHasSource, failedNeverRetries, creatingHasZeroCreations }

  run idempotentRegisterTest =
    initWith(Map(1 -> false, 2 -> false)).then(hasExtension(1)).then(beginCreate(1)).then(registerReentry(1))
      .then(finishCreateOk(1)).then(registerCreated(1)).then(hasExtension(1)).then(lookupExtension(1))
      .then(all { assert(invariant), assert(createCount.get(1) == 1), assert(lastOutcome == "cached"), stutter })
  run overrideSetupTest =
    initWith(Map(1 -> true, 2 -> false)).then(beginCreate(1)).then(finishCreateOk(1)).then(beginCreate(2))
      .then(finishCreateOk(2)).then(registerCreated(1))
      .then(all { assert(invariant), assert(source.get(1) == "override"), assert(source.get(2) == "default"), stutter })
  run failedCreationNoRetryTest =
    initWith(Map(1 -> false, 2 -> false)).then(beginCreate(1)).then(finishCreateErr(1)).then(registerFailed(1))
      .then(hasExtension(1)).then(lookupExtension(1))
      .then(all { assert(invariant), assert(createCount.get(1) == 1), assert(lastOutcome == "failed"), stutter })
  run startupMissingTest =
    initWith(Map(1 -> false, 2 -> false)).then(startupResolveMissing(false)).then(beginCreate(1)).then(finishCreateOk(1))
      .then(startupResolveMissing(true))
      .then(all { assert(invariant), assert(startupFailed), assert(lastOutcome == "startup_failed"), stutter })
}
