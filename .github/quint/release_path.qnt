// SPDX-License-Identifier: Apache-2.0
// Formal state-machine model of the 22-crate lockstep topological release
// pipeline for fraktor-rs (Issue #280, Part of #241).
//
// Models the five-stage pipeline:
//   precheck -> package -> sha256_manifest -> publish_no_verify -> confirm
// across the 22 library crates partitioned into 5 dependency layers (7/7/3/4/1),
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

  pure val LAYER_0: Set[str] = Set(
    "fraktor-actor-kernel-domain",
    "fraktor-actor-port",
    "fraktor-actor-typed-domain",
    "fraktor-remote-kernel-domain",
    "fraktor-remote-port",
    "fraktor-stream-kernel-domain",
    "fraktor-stream-port"
  )

  pure val LAYER_1: Set[str] = Set(
    "fraktor-actor-adaptor-std",
    "fraktor-actor-adaptor-tokio",
    "fraktor-actor-kernel",
    "fraktor-remote-kernel",
    "fraktor-stream-adaptor-deflate",
    "fraktor-stream-adaptor-std",
    "fraktor-stream-adaptor-zstd"
  )

  pure val LAYER_2: Set[str] = Set(
    "fraktor-actor",
    "fraktor-actor-typed",
    "fraktor-stream-kernel"
  )

  pure val LAYER_3: Set[str] = Set(
    "fraktor-stream",
    "fraktor-stream-testkit",
    "fraktor-stream-typed",
    "fraktor-testkit"
  )

  pure val LAYER_4: Set[str] = Set(
    "fraktor-testkit-typed"
  )

  pure val ALL_CRATES: Set[str] =
    LAYER_0.union(LAYER_1).union(LAYER_2).union(LAYER_3).union(LAYER_4)

  pure def layerOf(c: str): int =
    if (LAYER_0.contains(c)) 0
    else if (LAYER_1.contains(c)) 1
    else if (LAYER_2.contains(c)) 2
    else if (LAYER_3.contains(c)) 3
    else 4

  pure def depsOf(c: str): Set[str] =
    if (c == "fraktor-actor-adaptor-std") Set("fraktor-actor-port")
    else if (c == "fraktor-actor-adaptor-tokio") Set("fraktor-actor-port")
    else if (c == "fraktor-actor-kernel") Set("fraktor-actor-kernel-domain", "fraktor-actor-port")
    else if (c == "fraktor-remote-kernel") Set(
      "fraktor-actor-kernel-domain",
      "fraktor-remote-kernel-domain",
      "fraktor-remote-port"
    )
    else if (c == "fraktor-stream-adaptor-deflate") Set("fraktor-stream-port")
    else if (c == "fraktor-stream-adaptor-std") Set("fraktor-stream-port")
    else if (c == "fraktor-stream-adaptor-zstd") Set("fraktor-stream-port")
    else if (c == "fraktor-actor") Set(
      "fraktor-actor-adaptor-std",
      "fraktor-actor-adaptor-tokio",
      "fraktor-actor-kernel",
      "fraktor-actor-port"
    )
    else if (c == "fraktor-actor-typed") Set(
      "fraktor-actor-kernel",
      "fraktor-actor-kernel-domain",
      "fraktor-actor-port",
      "fraktor-actor-typed-domain"
    )
    else if (c == "fraktor-stream-kernel") Set(
      "fraktor-actor-kernel",
      "fraktor-actor-port",
      "fraktor-stream-kernel-domain",
      "fraktor-stream-port"
    )
    else if (c == "fraktor-stream") Set(
      "fraktor-actor-kernel",
      "fraktor-stream-adaptor-deflate",
      "fraktor-stream-adaptor-std",
      "fraktor-stream-adaptor-zstd",
      "fraktor-stream-kernel",
      "fraktor-stream-kernel-domain",
      "fraktor-stream-port"
    )
    else if (c == "fraktor-stream-testkit") Set("fraktor-actor", "fraktor-stream-kernel")
    else if (c == "fraktor-stream-typed") Set(
      "fraktor-actor-kernel",
      "fraktor-actor-typed",
      "fraktor-stream-kernel"
    )
    else if (c == "fraktor-testkit") Set(
      "fraktor-actor",
      "fraktor-actor-adaptor-std",
      "fraktor-actor-kernel",
      "fraktor-actor-port"
    )
    else if (c == "fraktor-testkit-typed") Set(
      "fraktor-actor",
      "fraktor-actor-kernel",
      "fraktor-actor-kernel-domain",
      "fraktor-actor-typed",
      "fraktor-testkit"
    )
    else Set()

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

  // Stage 2: unprivileged package job builds .crate tarballs for all 22 crates.
  action packageCrates: bool = all {
    s.runActive,
    s.stage == Prechecked,
    s' = { ...s, stage: Packaged },
  }

  // Stage 3: sha256_manifest seals digests of all 22 packaged tarballs before OIDC publish.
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

  // Complete release once all 22 crates are confirmed in the sparse index.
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

  // Structural sanity test: 22 crates across 5 layers (7/7/3/4/1) with strictly lower-layer deps.
  run dagTopologySanityTest =
    initWith(Fixed, true, true, false)
      .expect(
        ALL_CRATES.size() == 22
        and LAYER_0.size() == 7
        and LAYER_1.size() == 7
        and LAYER_2.size() == 3
        and LAYER_3.size() == 4
        and LAYER_4.size() == 1
        and ALL_CRATES.forall(c => depsOf(c).forall(d => ALL_CRATES.contains(d) and layerOf(d) < layerOf(c)))
      )

  // Happy path: full 22-crate lockstep release across Layers 0 -> 4.
  run full22CrateLockstepReleaseTest =
    initWith(Fixed, true, true, false)
      .then(precheck)
      .then(packageCrates)
      .then(sealManifest)
      .then(beginPublish)
      // Layer 0 (7 crates)
      .then(publishAndConfirm("fraktor-actor-kernel-domain"))
      .then(publishAndConfirm("fraktor-actor-port"))
      .then(publishAndConfirm("fraktor-actor-typed-domain"))
      .then(publishAndConfirm("fraktor-remote-kernel-domain"))
      .then(publishAndConfirm("fraktor-remote-port"))
      .then(publishAndConfirm("fraktor-stream-kernel-domain"))
      .then(publishAndConfirm("fraktor-stream-port"))
      // Layer 1 (7 crates)
      .then(publishAndConfirm("fraktor-actor-adaptor-std"))
      .then(publishAndConfirm("fraktor-actor-adaptor-tokio"))
      .then(publishAndConfirm("fraktor-actor-kernel"))
      .then(publishAndConfirm("fraktor-remote-kernel"))
      .then(publishAndConfirm("fraktor-stream-adaptor-deflate"))
      .then(publishAndConfirm("fraktor-stream-adaptor-std"))
      .then(publishAndConfirm("fraktor-stream-adaptor-zstd"))
      // Layer 2 (3 crates)
      .then(publishAndConfirm("fraktor-actor"))
      .then(publishAndConfirm("fraktor-actor-typed"))
      .then(publishAndConfirm("fraktor-stream-kernel"))
      // Layer 3 (4 crates)
      .then(publishAndConfirm("fraktor-stream"))
      .then(publishAndConfirm("fraktor-stream-testkit"))
      .then(publishAndConfirm("fraktor-stream-typed"))
      .then(publishAndConfirm("fraktor-testkit"))
      // Layer 4 (1 crate)
      .then(publishAndConfirm("fraktor-testkit-typed"))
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
      .then(publishAndConfirm("fraktor-actor-kernel-domain"))
      .then(publishCrate("fraktor-actor-port"))
      .then(crashDuringPublish)
      .expect(not(s.runActive) and s.status.get("fraktor-actor-port") == Published and allInvariants)
      .then(resumeRelease)
      .expect(s.runActive and s.resumeCount == 1 and allInvariants)
      .then(confirmCrate("fraktor-actor-port"))
      .then(publishAndConfirm("fraktor-actor-kernel"))
      .expect(
        s.status.get("fraktor-actor-kernel") == Confirmed
        and s.publishCount.get("fraktor-actor-port") == 1
        and s.publishCount.get("fraktor-actor-kernel") == 1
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
      .then(publishCrate("fraktor-testkit-typed"))
      .expect(not(topologicalOrderRespected) and not(allInvariants))

  run negUnsealedManifestPublishViolatesInvariantTest =
    initWith(SkipManifestVerify, true, true, true)
      .then(precheck)
      .then(packageCrates)
      .then(sealManifest)
      .then(beginPublish)
      .then(publishCrate("fraktor-actor-port"))
      .expect(not(manifestSealedBeforePublish) and not(allInvariants))

  run negDuplicatePublishOnResumeViolatesInvariantTest =
    initWith(RepublishConfirmed, true, true, false)
      .then(precheck)
      .then(packageCrates)
      .then(sealManifest)
      .then(beginPublish)
      .then(publishAndConfirm("fraktor-actor-port"))
      .then(crashDuringPublish)
      .then(resumeRelease)
      .then(publishCrate("fraktor-actor-port"))
      .expect(not(idempotentNoDuplicatePublish) and not(allInvariants))
}
