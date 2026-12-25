// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
//
// Owning-crate `specs/{interface,boundary,impl}/` layout, filename convention, and
// `docs/verification/spec-layout.lock` ratchet decisions for `xtask spec-kind` (#2782, #2846).
// The command is repository tooling with no Apache Pekko v2.0.0 counterpart.
module spec_layout {
  type Event =
    | Started
    | EvalLayout({
        k: str,
        subdir: str,
        suffix: str,
        role: str,
        siblingKernel: bool,
        matchesSrc: bool,
        target: str,
      })
    | EvalLockOrder({ seen: bool, less: bool })
    | EvalLockFile({
        force: bool,
        hasL: bool,
        baseHasL: bool,
        emptyL: bool,
        baseEp: int,
        hereEp: int,
      })
    | EvalRowAdd({
        baseHasL: bool,
        inBase: bool,
        inHere: bool,
        baseEp: int,
        hereEp: int,
        existed: bool,
        matched: bool,
      })
    | EvalRatchet({
        inHere: bool,
        modified: bool,
      })

  pure val CURRENT_LOCK_EPOCH = 2
  pure val KINDS = Set("interface", "boundary", "impl")
  pure val SUBDIRS = Set("interface", "boundary", "impl", "other")
  pure val SUFFIXES = Set("contract", "boundary", "impl", "other")
  pure val ROLES = Set("bundle", "kernel", "other")
  pure val TARGETS = Set("none_or_multiple", "same_crate", "sibling_bundle", "other_product_crate", "unknown_crate")
  pure val EPOCHS = Set(0, 1, 2, 3)

  pure def computeSubdirOk(k: str, subdir: str): bool =
    (k == "interface" and subdir == "interface")
      or (k == "boundary" and subdir == "boundary")
      or (k == "impl" and subdir == "impl")

  pure def computeSuffixOk(k: str, suffix: str): bool =
    (k == "interface" and suffix == "contract")
      or (k == "boundary" and suffix == "boundary")
      or (k == "impl" and suffix == "impl")

  pure def computeOwningCrate(
    k: str,
    role: str,
    siblingKernel: bool,
    matchesSrc: bool,
    target: str
  ): str =
    if (role == "bundle")
      if (Set("other_product_crate", "unknown_crate", "sibling_bundle").contains(target))
        "bundle_replay_targets_other"
      else if (siblingKernel and not(matchesSrc))
        "bundle_missing_src_module"
      else
        "allowed"
    else if (role == "kernel")
      if (k == "impl" and target == "other_product_crate")
        "replay_targets_other_crate"
      else if (k == "boundary" and Set("other_product_crate", "sibling_bundle").contains(target))
        "replay_targets_other_crate"
      else
        "allowed"
    else
      if (Set("impl", "boundary").contains(k) and Set("other_product_crate", "sibling_bundle").contains(target))
        "replay_targets_other_crate"
      else
        "allowed"

  pure def computeHasViolation(subOk: bool, sufOk: bool, ownVerdict: str): bool =
    not(subOk) or not(sufOk) or ownVerdict != "allowed"

  pure def computeShouldEvaluate(force: bool, hasL: bool, baseHasL: bool): bool =
    force or hasL or baseHasL

  pure def computeLockRowOrder(seen: bool, less: bool): str =
    if (seen) "duplicate"
    else if (less) "unsorted"
    else "ok"

  pure def computeEpochUpgrade(baseEp: int, hereEp: int): bool =
    baseEp > 0 and baseEp < CURRENT_LOCK_EPOCH and hereEp == CURRENT_LOCK_EPOCH

  pure def computeLockFileVerdict(hasL: bool, baseHasL: bool, baseEp: int, hereEp: int): str =
    if (baseHasL and not(hasL)) "lock_gone"
    else if (hasL and baseEp > 0 and hereEp < baseEp) "epoch_downgrade"
    else "ok"

  pure def computeWarnsEmptyLock(hasL: bool, emptyL: bool): bool =
    hasL and emptyL

  pure def computeRowAdditionVerdict(
    baseHasL: bool,
    inBase: bool,
    inHere: bool,
    up: bool,
    existed: bool,
    matched: bool
  ): str =
    if (baseHasL and inHere and not(inBase))
      if (up and existed and not(matched)) "allowed" else "row_added"
    else
      "allowed"

  pure def computeSpecRatchetVerdict(viol: bool, inHere: bool, modified: bool): str =
    if (not(viol) and not(inHere)) "clear"
    else if (not(viol) and inHere) "row_unused"
    else if (viol and not(inHere)) "unlisted_violation"
    else if (modified) "touched"
    else "grandfathered"

  var kind: str
  var observedSubdir: str
  var observedSuffix: str
  var crateRole: str
  var hasSiblingKernel: bool
  var matchesBundleSrc: bool
  var replayTarget: str

  var forceCheck: bool
  var hasLock: bool
  var baseHasLock: bool
  var hereLockEmpty: bool
  var baseEpoch: int
  var hereEpoch: int
  var alreadySeen: bool
  var lessThanPrev: bool
  var inBaseLock: bool
  var inHereLock: bool
  var existedInBase: bool
  var matchedInBase: bool
  var modifiedSinceBase: bool

  var subdirOk: bool
  var suffixOk: bool
  var owningCrateVerdict: str
  var hasViolation: bool
  var shouldEvaluate: bool
  var lockRowOrder: str
  var epochUpgrade: bool
  var lockFileVerdict: str
  var warnsEmptyLock: bool
  var rowAdditionVerdict: str
  var specRatchetVerdict: str
  var event: Event

  action init = all {
    kind' = "interface",
    observedSubdir' = "interface",
    observedSuffix' = "contract",
    crateRole' = "kernel",
    hasSiblingKernel' = false,
    matchesBundleSrc' = false,
    replayTarget' = "same_crate",
    forceCheck' = true,
    hasLock' = true,
    baseHasLock' = true,
    hereLockEmpty' = false,
    baseEpoch' = 2,
    hereEpoch' = 2,
    alreadySeen' = false,
    lessThanPrev' = false,
    inBaseLock' = false,
    inHereLock' = false,
    existedInBase' = true,
    matchedInBase' = false,
    modifiedSinceBase' = false,
    subdirOk' = true,
    suffixOk' = true,
    owningCrateVerdict' = "allowed",
    hasViolation' = false,
    shouldEvaluate' = true,
    lockRowOrder' = "ok",
    epochUpgrade' = false,
    lockFileVerdict' = "ok",
    warnsEmptyLock' = false,
    rowAdditionVerdict' = "allowed",
    specRatchetVerdict' = "clear",
    event' = Started,
  }

  action evalLayout(
    k: str,
    subdir: str,
    suffix: str,
    role: str,
    siblingKernel: bool,
    matchesSrc: bool,
    target: str
  ): bool = {
    val subOk = computeSubdirOk(k, subdir)
    val sufOk = computeSuffixOk(k, suffix)
    val own = computeOwningCrate(k, role, siblingKernel, matchesSrc, target)
    val viol = computeHasViolation(subOk, sufOk, own)
    all {
      kind' = k,
      observedSubdir' = subdir,
      observedSuffix' = suffix,
      crateRole' = role,
      hasSiblingKernel' = siblingKernel,
      matchesBundleSrc' = matchesSrc,
      replayTarget' = target,
      forceCheck' = forceCheck,
      hasLock' = hasLock,
      baseHasLock' = baseHasLock,
      hereLockEmpty' = hereLockEmpty,
      baseEpoch' = baseEpoch,
      hereEpoch' = hereEpoch,
      alreadySeen' = alreadySeen,
      lessThanPrev' = lessThanPrev,
      inBaseLock' = inBaseLock,
      inHereLock' = inHereLock,
      existedInBase' = existedInBase,
      matchedInBase' = matchedInBase,
      modifiedSinceBase' = modifiedSinceBase,
      subdirOk' = subOk,
      suffixOk' = sufOk,
      owningCrateVerdict' = own,
      hasViolation' = viol,
      shouldEvaluate' = shouldEvaluate,
      lockRowOrder' = lockRowOrder,
      epochUpgrade' = epochUpgrade,
      lockFileVerdict' = lockFileVerdict,
      warnsEmptyLock' = warnsEmptyLock,
      rowAdditionVerdict' = rowAdditionVerdict,
      specRatchetVerdict' = computeSpecRatchetVerdict(viol, inHereLock, modifiedSinceBase),
      event' = EvalLayout({
        k: k,
        subdir: subdir,
        suffix: suffix,
        role: role,
        siblingKernel: siblingKernel,
        matchesSrc: matchesSrc,
        target: target,
      }),
    }
  }

  action evalLockOrder(seen: bool, less: bool): bool = all {
    kind' = kind,
    observedSubdir' = observedSubdir,
    observedSuffix' = observedSuffix,
    crateRole' = crateRole,
    hasSiblingKernel' = hasSiblingKernel,
    matchesBundleSrc' = matchesBundleSrc,
    replayTarget' = replayTarget,
    forceCheck' = forceCheck,
    hasLock' = hasLock,
    baseHasLock' = baseHasLock,
    hereLockEmpty' = hereLockEmpty,
    baseEpoch' = baseEpoch,
    hereEpoch' = hereEpoch,
    alreadySeen' = seen,
    lessThanPrev' = less,
    inBaseLock' = inBaseLock,
    inHereLock' = inHereLock,
    existedInBase' = existedInBase,
    matchedInBase' = matchedInBase,
    modifiedSinceBase' = modifiedSinceBase,
    subdirOk' = subdirOk,
    suffixOk' = suffixOk,
    owningCrateVerdict' = owningCrateVerdict,
    hasViolation' = hasViolation,
    shouldEvaluate' = shouldEvaluate,
    lockRowOrder' = computeLockRowOrder(seen, less),
    epochUpgrade' = epochUpgrade,
    lockFileVerdict' = lockFileVerdict,
    warnsEmptyLock' = warnsEmptyLock,
    rowAdditionVerdict' = rowAdditionVerdict,
    specRatchetVerdict' = specRatchetVerdict,
    event' = EvalLockOrder({ seen: seen, less: less }),
  }

  action evalLockFile(
    force: bool,
    hasL: bool,
    baseHasL: bool,
    emptyL: bool,
    baseEp: int,
    hereEp: int
  ): bool = {
    val up = computeEpochUpgrade(baseEp, hereEp)
    all {
      kind' = kind,
      observedSubdir' = observedSubdir,
      observedSuffix' = observedSuffix,
      crateRole' = crateRole,
      hasSiblingKernel' = hasSiblingKernel,
      matchesBundleSrc' = matchesBundleSrc,
      replayTarget' = replayTarget,
      forceCheck' = force,
      hasLock' = hasL,
      baseHasLock' = baseHasL,
      hereLockEmpty' = emptyL,
      baseEpoch' = baseEp,
      hereEpoch' = hereEp,
      alreadySeen' = alreadySeen,
      lessThanPrev' = lessThanPrev,
      inBaseLock' = inBaseLock,
      inHereLock' = inHereLock,
      existedInBase' = existedInBase,
      matchedInBase' = matchedInBase,
      modifiedSinceBase' = modifiedSinceBase,
      subdirOk' = subdirOk,
      suffixOk' = suffixOk,
      owningCrateVerdict' = owningCrateVerdict,
      hasViolation' = hasViolation,
      shouldEvaluate' = computeShouldEvaluate(force, hasL, baseHasL),
      lockRowOrder' = lockRowOrder,
      epochUpgrade' = up,
      lockFileVerdict' = computeLockFileVerdict(hasL, baseHasL, baseEp, hereEp),
      warnsEmptyLock' = computeWarnsEmptyLock(hasL, emptyL),
      rowAdditionVerdict' = computeRowAdditionVerdict(baseHasL, inBaseLock, inHereLock, up, existedInBase, matchedInBase),
      specRatchetVerdict' = specRatchetVerdict,
      event' = EvalLockFile({
        force: force,
        hasL: hasL,
        baseHasL: baseHasL,
        emptyL: emptyL,
        baseEp: baseEp,
        hereEp: hereEp,
      }),
    }
  }

  action evalRowAdd(
    baseHasL: bool,
    inBase: bool,
    inHere: bool,
    baseEp: int,
    hereEp: int,
    existed: bool,
    matched: bool
  ): bool = {
    val up = computeEpochUpgrade(baseEp, hereEp)
    all {
      kind' = kind,
      observedSubdir' = observedSubdir,
      observedSuffix' = observedSuffix,
      crateRole' = crateRole,
      hasSiblingKernel' = hasSiblingKernel,
      matchesBundleSrc' = matchesBundleSrc,
      replayTarget' = replayTarget,
      forceCheck' = forceCheck,
      hasLock' = hasLock,
      baseHasLock' = baseHasL,
      hereLockEmpty' = hereLockEmpty,
      baseEpoch' = baseEp,
      hereEpoch' = hereEp,
      alreadySeen' = alreadySeen,
      lessThanPrev' = lessThanPrev,
      inBaseLock' = inBase,
      inHereLock' = inHere,
      existedInBase' = existed,
      matchedInBase' = matched,
      modifiedSinceBase' = modifiedSinceBase,
      subdirOk' = subdirOk,
      suffixOk' = suffixOk,
      owningCrateVerdict' = owningCrateVerdict,
      hasViolation' = hasViolation,
      shouldEvaluate' = computeShouldEvaluate(forceCheck, hasLock, baseHasL),
      lockRowOrder' = lockRowOrder,
      epochUpgrade' = up,
      lockFileVerdict' = computeLockFileVerdict(hasLock, baseHasL, baseEp, hereEp),
      warnsEmptyLock' = warnsEmptyLock,
      rowAdditionVerdict' = computeRowAdditionVerdict(baseHasL, inBase, inHere, up, existed, matched),
      specRatchetVerdict' = computeSpecRatchetVerdict(hasViolation, inHere, modifiedSinceBase),
      event' = EvalRowAdd({
        baseHasL: baseHasL,
        inBase: inBase,
        inHere: inHere,
        baseEp: baseEp,
        hereEp: hereEp,
        existed: existed,
        matched: matched,
      }),
    }
  }

  action evalRatchet(inHere: bool, modified: bool): bool = all {
    kind' = kind,
    observedSubdir' = observedSubdir,
    observedSuffix' = observedSuffix,
    crateRole' = crateRole,
    hasSiblingKernel' = hasSiblingKernel,
    matchesBundleSrc' = matchesBundleSrc,
    replayTarget' = replayTarget,
    forceCheck' = forceCheck,
    hasLock' = hasLock,
    baseHasLock' = baseHasLock,
    hereLockEmpty' = hereLockEmpty,
    baseEpoch' = baseEpoch,
    hereEpoch' = hereEpoch,
    alreadySeen' = alreadySeen,
    lessThanPrev' = lessThanPrev,
    inBaseLock' = inBaseLock,
    inHereLock' = inHere,
    existedInBase' = existedInBase,
    matchedInBase' = matchedInBase,
    modifiedSinceBase' = modified,
    subdirOk' = subdirOk,
    suffixOk' = suffixOk,
    owningCrateVerdict' = owningCrateVerdict,
    hasViolation' = hasViolation,
    shouldEvaluate' = shouldEvaluate,
    lockRowOrder' = lockRowOrder,
    epochUpgrade' = epochUpgrade,
    lockFileVerdict' = lockFileVerdict,
    warnsEmptyLock' = warnsEmptyLock,
    rowAdditionVerdict' = computeRowAdditionVerdict(baseHasLock, inBaseLock, inHere, epochUpgrade, existedInBase, matchedInBase),
    specRatchetVerdict' = computeSpecRatchetVerdict(hasViolation, inHere, modified),
    event' = EvalRatchet({ inHere: inHere, modified: modified }),
  }

  action step = {
    nondet k = KINDS.oneOf()
    nondet subdir = SUBDIRS.oneOf()
    nondet suffix = SUFFIXES.oneOf()
    nondet role = ROLES.oneOf()
    nondet siblingKernel = Set(true, false).oneOf()
    nondet matchesSrc = Set(true, false).oneOf()
    nondet target = TARGETS.oneOf()
    nondet seen = Set(true, false).oneOf()
    nondet less = Set(true, false).oneOf()
    nondet force = Set(true, false).oneOf()
    nondet hasL = Set(true, false).oneOf()
    nondet baseHasL = Set(true, false).oneOf()
    nondet emptyL = Set(true, false).oneOf()
    nondet baseEp = EPOCHS.oneOf()
    nondet hereEp = EPOCHS.oneOf()
    nondet inBase = Set(true, false).oneOf()
    nondet inHere = Set(true, false).oneOf()
    nondet existed = Set(true, false).oneOf()
    nondet matched = Set(true, false).oneOf()
    nondet modified = Set(true, false).oneOf()
    any {
      evalLayout(k, subdir, suffix, role, siblingKernel, matchesSrc, target),
      evalLockOrder(seen, less),
      evalLockFile(force, hasL, baseHasL, emptyL, baseEp, hereEp),
      evalRowAdd(baseHasL, inBase, inHere, baseEp, hereEp, existed, matched),
      evalRatchet(inHere, modified),
    }
  }

  val subdirMatchesKind =
    subdirOk iff computeSubdirOk(kind, observedSubdir)

  val suffixMatchesKind =
    suffixOk iff computeSuffixOk(kind, observedSuffix)

  val kernelImplSiblingBundleAllowed =
    (crateRole == "kernel" and kind == "impl" and replayTarget == "sibling_bundle")
      implies owningCrateVerdict == "allowed"

  val bundleMissingSrcRejected =
    (crateRole == "bundle"
      and Set("none_or_multiple", "same_crate").contains(replayTarget)
      and hasSiblingKernel
      and not(matchesBundleSrc))
      implies owningCrateVerdict == "bundle_missing_src_module"

  val hasViolationSound =
    hasViolation iff (not(subdirOk) or not(suffixOk) or owningCrateVerdict != "allowed")

  val duplicateDominatesUnsorted =
    alreadySeen implies lockRowOrder == "duplicate"

  val lockGoneRejectsDeletedLock =
    (baseHasLock and not(hasLock)) implies lockFileVerdict == "lock_gone"

  val epochDowngradeRejected =
    (hasLock and baseEpoch > 0 and hereEpoch < baseEpoch) implies lockFileVerdict == "epoch_downgrade"

  val noUnseededRowAdded =
    (baseHasLock and inHereLock and not(inBaseLock) and not(epochUpgrade and existedInBase and not(matchedInBase)))
      iff rowAdditionVerdict == "row_added"

  val ratchetPartitionSound = and {
    (not(hasViolation) and not(inHereLock)) iff specRatchetVerdict == "clear",
    (not(hasViolation) and inHereLock) iff specRatchetVerdict == "row_unused",
    (hasViolation and not(inHereLock)) iff specRatchetVerdict == "unlisted_violation",
    (hasViolation and inHereLock and modifiedSinceBase) iff specRatchetVerdict == "touched",
    (hasViolation and inHereLock and not(modifiedSinceBase)) iff specRatchetVerdict == "grandfathered",
  }

  val invariant = and {
    subdirMatchesKind,
    suffixMatchesKind,
    kernelImplSiblingBundleAllowed,
    bundleMissingSrcRejected,
    hasViolationSound,
    duplicateDominatesUnsorted,
    lockGoneRejectsDeletedLock,
    epochDowngradeRejected,
    noUnseededRowAdded,
    ratchetPartitionSound,
  }

  run layoutRulesTest =
    init
      .then(evalLayout("interface", "other", "other", "kernel", false, false, "same_crate"))
      .then(evalLayout("boundary", "boundary", "boundary", "kernel", false, false, "same_crate"))
      .then(evalLayout("impl", "impl", "other", "kernel", false, false, "same_crate"))
      .then(evalLayout("impl", "impl", "impl", "kernel", false, false, "same_crate"))
      .expect(not(hasViolation) and invariant)

  run owningCrateTest =
    init
      .then(evalLayout("interface", "interface", "contract", "bundle", true, false, "other_product_crate"))
      .then(evalLayout("interface", "interface", "contract", "bundle", true, false, "none_or_multiple"))
      .then(evalLayout("interface", "interface", "contract", "bundle", true, true, "same_crate"))
      .then(evalLayout("impl", "impl", "impl", "kernel", false, false, "sibling_bundle"))
      .then(evalLayout("boundary", "boundary", "boundary", "kernel", false, false, "sibling_bundle"))
      .then(evalLayout("impl", "impl", "impl", "other", false, false, "other_product_crate"))
      .then(evalLayout("interface", "interface", "contract", "kernel", false, false, "other_product_crate"))
      .expect(owningCrateVerdict == "allowed" and invariant)

  run lockOrderTest =
    init
      .then(evalLockOrder(false, false))
      .then(evalLockOrder(false, true))
      .then(evalLockOrder(true, false))
      .then(evalLockOrder(true, true))
      .expect(lockRowOrder == "duplicate" and invariant)

  run epochUpgradeTest =
    init
      .then(evalLockFile(false, false, false, false, 0, 0))
      .then(evalLockFile(true, false, true, false, 2, 0))
      .then(evalLockFile(true, true, true, true, 2, 1))
      .then(evalLockFile(true, true, true, false, 1, 2))
      .then(evalRowAdd(true, false, true, 1, 2, true, false))
      .then(evalRowAdd(true, false, true, 1, 2, false, false))
      .then(evalRowAdd(true, false, true, 1, 2, true, true))
      .then(evalRowAdd(true, false, true, 2, 2, true, false))
      .expect(rowAdditionVerdict == "row_added" and invariant)

  run ratchetLifecycleTest =
    init
      .then(evalLayout("interface", "other", "other", "bundle", true, false, "none_or_multiple"))
      .then(evalRatchet(false, false))
      .then(evalRatchet(true, false))
      .then(evalRatchet(true, true))
      .then(evalLayout("interface", "interface", "contract", "kernel", false, false, "same_crate"))
      .then(evalRatchet(true, false))
      .then(evalRatchet(false, false))
      .expect(specRatchetVerdict == "clear" and invariant)
}
