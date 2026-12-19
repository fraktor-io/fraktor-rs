// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// Formal state-machine model of the lockstep topological release
// pipeline for fraktor-rs (Issue #280, Part of #241).
//
// Models the five-stage pipeline:
//   precheck -> package -> sha256_manifest -> publish_no_verify -> confirm
// across all publishable crates,
// including partial-failure idempotent resume, tag/version lockstep guard,
// SHA-256 manifest tamper guard, and the PUSH_RELEASE_TAG kill switch.
//
// Broken modes (negative controls):
//   IgnoreKillSwitch    : permits release progression when PUSH_RELEASE_TAG is false
//   IgnoreTagMismatch   : permits advancing past precheck on tag/version mismatch
//   SkipDependencyOrder : permits publishing a crate before its dependencies are confirmed
//   SkipManifestVerify  : permits publishing without a sealed untampered SHA-256 manifest
//   RepublishConfirmed  : permits re-publishing an already confirmed crate on resume
module release_path {
  type Stage =
    | Idle
    | Prechecked
    | Packaged
    | ManifestSealed
    | Publishing
    | ReleaseConfirmed
    | Aborted

  type CrateStatus =
    | Pending
    | Published
    | Confirmed

  type Mode =
    | Fixed
    | IgnoreKillSwitch
    | IgnoreTagMismatch
    | SkipDependencyOrder
    | SkipManifestVerify
    | RepublishConfirmed

  // Standalone runs model independent prerequisites and a dependent.
  // The workflow shape test instantiates this graph with Cargo metadata.
  pure val dependencies: str -> Set[str] = Map(
    "left" -> Set(),
    "right" -> Set(),
    "dependent" -> Set("left", "right")
  )
  pure val ALL_CRATES: Set[str] = dependencies.keys()

  pure def depsOf(c: str): Set[str] = dependencies.get(c)

  pure def depsConfirmed(c: str, st: str -> CrateStatus): bool =
    depsOf(c).forall(d => st.get(d) == Confirmed)

  pure def allCratesConfirmed(st: str -> CrateStatus): bool =
    ALL_CRATES.forall(c => st.get(c) == Confirmed)

  pure def anyCratePublished(st: str -> CrateStatus): bool =
    ALL_CRATES.exists(c => st.get(c) != Pending)

  type State = {
    mode: Mode,
    stage: Stage,
    pushReleaseTagEnabled: bool,
    tagMatchesVersion: bool,
    manifestTampered: bool,
    manifestSealed: bool,
    runActive: bool,
    resumeCount: int,
    status: str -> CrateStatus,
    publishCount: str -> int,
  }

  var s: State

  action initWith(
    mode: Mode,
    pushEnabled: bool,
    tagMatches: bool,
    tampered: bool
  ): bool =
    s' = {
      mode: mode,
      stage: Idle,
      pushReleaseTagEnabled: pushEnabled,
      tagMatchesVersion: tagMatches,
      manifestTampered: tampered,
      manifestSealed: false,
      runActive: true,
      resumeCount: 0,
      status: ALL_CRATES.mapBy(_ => Pending),
      publishCount: ALL_CRATES.mapBy(_ => 0),
    }

  action init: bool = {
    nondet pushEnabled = Set(true, false).oneOf()
    nondet tagMatches = Set(true, false).oneOf()
    nondet tampered = Set(true, false).oneOf()
    initWith(Fixed, pushEnabled, tagMatches, tampered)
  }

  // Stage 1: precheck verifies PUSH_RELEASE_TAG kill switch and lockstep tag/version match.
  action precheck: bool = all {
    s.runActive,
    s.stage == Idle,
    s.pushReleaseTagEnabled or s.mode == IgnoreKillSwitch,
    s.tagMatchesVersion or s.mode == IgnoreTagMismatch,
    s' = { ...s, stage: Prechecked },
  }

  // Fail-closed guard abort when kill switch is off, tag/version mismatches, or manifest is tampered.
  action abortOnGuard: bool = all {
    s.runActive,
    s.stage == Idle or s.stage == Prechecked or s.stage == Packaged or s.stage == ManifestSealed,
    not(s.pushReleaseTagEnabled) or not(s.tagMatchesVersion) or (s.stage == Packaged and s.manifestTampered),
    s' = { ...s, stage: Aborted, runActive: false },
  }

  // Stage 2: unprivileged package job builds .crate tarballs for all publishable crates.
  action packageCrates: bool = all {
    s.runActive,
    s.stage == Prechecked,
    s' = { ...s, stage: Packaged },
  }

  // Stage 3: sha256_manifest seals digests of all packaged tarballs before OIDC publish.
  action sealManifest: bool = all {
    s.runActive,
    s.stage == Packaged,
    not(s.manifestTampered) or s.mode == SkipManifestVerify,
    s' = { ...s, stage: ManifestSealed, manifestSealed: not(s.manifestTampered) },
  }

  // Enter isolated OIDC publish job after SHA-256 manifest verification.
  action beginPublish: bool = all {
    s.runActive,
    s.stage == ManifestSealed,
    (s.manifestSealed and not(s.manifestTampered)) or s.mode == SkipManifestVerify,
    s' = { ...s, stage: Publishing },
  }

  // Stage 4: publish_no_verify uploads one crate whose internal dependencies are all confirmed.
  action publishCrate(c: str): bool = all {
    s.runActive,
    s.stage == Publishing,
    ALL_CRATES.contains(c),
    s.status.get(c) == Pending or (s.mode == RepublishConfirmed and s.status.get(c) == Confirmed),
    depsConfirmed(c, s.status) or s.mode == SkipDependencyOrder,
    (s.manifestSealed and not(s.manifestTampered)) or s.mode == SkipManifestVerify,
    s' = {
      ...s,
      status: s.status.put(c, Published),
      publishCount: s.publishCount.put(c, s.publishCount.get(c) + 1),
    },
  }

  // Stage 5: confirm polls the crates.io sparse index until the published crate is visible.
  action confirmCrate(c: str): bool = all {
    s.runActive,
    s.stage == Publishing,
    ALL_CRATES.contains(c),
    s.status.get(c) == Published,
    s' = { ...s, status: s.status.put(c, Confirmed) },
  }

  // Complete release once all publishable crates are confirmed in the sparse index.
  action completeRelease: bool = all {
    s.runActive,
    s.stage == Publishing,
    allCratesConfirmed(s.status),
    s' = { ...s, stage: ReleaseConfirmed, runActive: false },
  }

  // Partial failure: runner crash or transient network failure mid-publish.
  action crashDuringPublish: bool = all {
    s.runActive,
    s.stage == Publishing,
    not(allCratesConfirmed(s.status)),
    s.resumeCount < 3,
    s' = { ...s, runActive: false },
  }

  // Idempotent resume: re-checks guards and continues without re-publishing confirmed crates.
  action resumeRelease: bool = all {
    not(s.runActive),
    s.stage == Publishing,
    s.resumeCount < 3,
    s.pushReleaseTagEnabled or s.mode == IgnoreKillSwitch,
    s.tagMatchesVersion or s.mode == IgnoreTagMismatch,
    (s.manifestSealed and not(s.manifestTampered)) or s.mode == SkipManifestVerify,
    s' = { ...s, runActive: true, resumeCount: s.resumeCount + 1 },
  }

  action idle: bool = s' = s

  action publishAnyReady: bool = {
    nondet c = ALL_CRATES.oneOf()
    publishCrate(c)
  }

  action confirmAnyPublished: bool = {
    nondet c = ALL_CRATES.oneOf()
    confirmCrate(c)
  }

  action step: bool = any {
    precheck,
    abortOnGuard,
    packageCrates,
    sealManifest,
    beginPublish,
    publishAnyReady,
    confirmAnyPublished,
    completeRelease,
    crashDuringPublish,
    resumeRelease,
    idle,
  }

  // Safety invariants.
  val killSwitchFailClosed: bool =
    not(s.pushReleaseTagEnabled) implies (
      not(anyCratePublished(s.status))
      and s.stage != Prechecked
      and s.stage != Packaged
      and s.stage != ManifestSealed
      and s.stage != Publishing
      and s.stage != ReleaseConfirmed
    )

  val tagMismatchFailClosed: bool =
    not(s.tagMatchesVersion) implies (
      not(anyCratePublished(s.status))
      and s.stage != Prechecked
      and s.stage != Packaged
      and s.stage != ManifestSealed
      and s.stage != Publishing
      and s.stage != ReleaseConfirmed
    )

  val manifestSealedBeforePublish: bool =
    (anyCratePublished(s.status) or s.stage == Publishing or s.stage == ReleaseConfirmed) implies (
      s.manifestSealed and not(s.manifestTampered)
    )

  val topologicalOrderRespected: bool =
    ALL_CRATES.forall(c =>
      s.status.get(c) != Pending implies depsConfirmed(c, s.status)
    )

  val confirmedImpliesPublished: bool =
    ALL_CRATES.forall(c =>
      s.status.get(c) == Confirmed implies s.publishCount.get(c) >= 1
    )

  val idempotentNoDuplicatePublish: bool =
    ALL_CRATES.forall(c => s.publishCount.get(c) <= 1)

  val releaseConfirmedImpliesAllConfirmed: bool =
    s.stage == ReleaseConfirmed implies allCratesConfirmed(s.status)

  val allInvariants: bool = and {
    killSwitchFailClosed,
    tagMismatchFailClosed,
    manifestSealedBeforePublish,
    topologicalOrderRespected,
    confirmedImpliesPublished,
    idempotentNoDuplicatePublish,
    releaseConfirmedImpliesAllConfirmed,
  }

  // Helper action to publish and confirm a single crate in order.
  action publishAndConfirm(c: str): bool =
    publishCrate(c).then(confirmCrate(c))

  run dagTopologySanityTest =
    initWith(Fixed, true, true, false)
      .expect(
        ALL_CRATES.size() > 0 and
        ALL_CRATES.forall(c => depsOf(c).forall(d => ALL_CRATES.contains(d) and d != c))
      )

  run fullLockstepReleaseTest =
    initWith(Fixed, true, true, false)
      .then(precheck)
      .then(packageCrates)
      .then(sealManifest)
      .then(beginPublish)
      .then(publishAndConfirm("left"))
      .then(publishAndConfirm("right"))
      .then(publishAndConfirm("dependent"))
      .then(completeRelease)
      .expect(
        s.stage == ReleaseConfirmed
        and allCratesConfirmed(s.status)
        and ALL_CRATES.forall(c => s.publishCount.get(c) == 1)
        and allInvariants
      )

  // Partial-failure idempotent resume: crash after publishing a crate before confirm, resume, and finish.
  run partialFailureIdempotentResumeTest =
    initWith(Fixed, true, true, false)
      .then(precheck)
      .then(packageCrates)
      .then(sealManifest)
      .then(beginPublish)
      .then(publishAndConfirm("left"))
      .then(publishCrate("right"))
      .then(crashDuringPublish)
      .expect(not(s.runActive) and s.status.get("right") == Published and allInvariants)
      .then(resumeRelease)
      .expect(s.runActive and s.resumeCount == 1 and allInvariants)
      .then(confirmCrate("right"))
      .then(publishAndConfirm("dependent"))
      .expect(
        s.status.get("dependent") == Confirmed
        and s.publishCount.get("right") == 1
        and s.publishCount.get("dependent") == 1
        and allInvariants
      )

  // Guard tests: kill switch, tag/version mismatch, and tampered manifest all fail closed.
  run killSwitchFailClosedTest =
    initWith(Fixed, false, true, false)
      .then(abortOnGuard)
      .expect(s.stage == Aborted and not(anyCratePublished(s.status)) and allInvariants)

  run tagMismatchFailClosedTest =
    initWith(Fixed, true, false, false)
      .then(abortOnGuard)
      .expect(s.stage == Aborted and not(anyCratePublished(s.status)) and allInvariants)

  run manifestTamperFailClosedTest =
    initWith(Fixed, true, true, true)
      .then(precheck)
      .then(packageCrates)
      .then(abortOnGuard)
      .expect(s.stage == Aborted and not(s.manifestSealed) and not(anyCratePublished(s.status)) and allInvariants)

  // Negative controls: each broken mode must violate its corresponding safety invariant.
  run negKillSwitchBypassViolatesInvariantTest =
    initWith(IgnoreKillSwitch, false, true, false)
      .then(precheck)
      .expect(not(killSwitchFailClosed) and not(allInvariants))

  run negTagMismatchBypassViolatesInvariantTest =
    initWith(IgnoreTagMismatch, true, false, false)
      .then(precheck)
      .expect(not(tagMismatchFailClosed) and not(allInvariants))

  run negOutOfOrderPublishViolatesInvariantTest =
    initWith(SkipDependencyOrder, true, true, false)
      .then(precheck)
      .then(packageCrates)
      .then(sealManifest)
      .then(beginPublish)
      .then(publishCrate("dependent"))
      .expect(not(topologicalOrderRespected) and not(allInvariants))

  run negUnsealedManifestPublishViolatesInvariantTest =
    initWith(SkipManifestVerify, true, true, true)
      .then(precheck)
      .then(packageCrates)
      .then(sealManifest)
      .then(beginPublish)
      .then(publishCrate("right"))
      .expect(not(manifestSealedBeforePublish) and not(allInvariants))

  run negDuplicatePublishOnResumeViolatesInvariantTest =
    initWith(RepublishConfirmed, true, true, false)
      .then(precheck)
      .then(packageCrates)
      .then(sealManifest)
      .then(beginPublish)
      .then(publishAndConfirm("right"))
      .then(crashDuringPublish)
      .then(resumeRelease)
      .then(publishCrate("right"))
      .expect(not(idempotentNoDuplicatePublish) and not(allInvariants))
}
