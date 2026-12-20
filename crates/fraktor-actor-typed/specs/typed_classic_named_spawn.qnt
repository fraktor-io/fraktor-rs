// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Pekko v2.0.0 adapter/package.scala, TypedActorContextOps.
// Models a typed actor starting named classic children via actor_of_named
// and inspecting its own classic context via to_classic.
module typed_classic_named_spawn {
  var hasAlpha: bool
  var hasBeta: bool
  var lastOutcome: str
  var classicSelfMatched: bool
  var classicObserved: List[str]

  action init = all {
    hasAlpha' = false,
    hasBeta' = false,
    lastOutcome' = "init",
    classicSelfMatched' = false,
    classicObserved' = [],
  }

  action spawnAlpha = all {
    hasAlpha' = true,
    hasBeta' = hasBeta,
    lastOutcome' = if (hasAlpha) "duplicate:alpha" else "started:alpha",
    classicSelfMatched' = classicSelfMatched,
    classicObserved' = classicObserved,
  }

  action spawnBeta = all {
    hasAlpha' = hasAlpha,
    hasBeta' = true,
    lastOutcome' = if (hasBeta) "duplicate:beta" else "started:beta",
    classicSelfMatched' = classicSelfMatched,
    classicObserved' = classicObserved,
  }

  action inspectClassic = all {
    hasAlpha' = hasAlpha,
    hasBeta' = hasBeta,
    lastOutcome' = "classic:self",
    classicSelfMatched' = true,
    classicObserved' =
      if (hasAlpha and hasBeta) ["alpha", "beta"]
      else if (hasAlpha) ["alpha"]
      else if (hasBeta) ["beta"]
      else [],
  }

  action step = any { spawnAlpha, spawnBeta, inspectClassic }

  val invariant = and {
    (lastOutcome == "started:alpha" or lastOutcome == "duplicate:alpha") implies hasAlpha,
    (lastOutcome == "started:beta" or lastOutcome == "duplicate:beta") implies hasBeta,
    (lastOutcome == "classic:self") implies classicSelfMatched,
    classicObserved == [] or classicSelfMatched,
  }

  run namedSpawnAndDuplicateTest = init
    .then(spawnAlpha)
    .then(spawnAlpha)
    .then(spawnBeta)
    .then(inspectClassic)
    .expect(
      hasAlpha and hasBeta and lastOutcome == "classic:self"
        and classicSelfMatched and classicObserved == ["alpha", "beta"]
    )

  run inspectBeforeAndAfterSpawnTest = init
    .then(inspectClassic)
    .then(spawnBeta)
    .then(spawnBeta)
    .then(inspectClassic)
    .expect(
      not(hasAlpha) and hasBeta and lastOutcome == "classic:self"
        and classicSelfMatched and classicObserved == ["beta"]
    )
}
