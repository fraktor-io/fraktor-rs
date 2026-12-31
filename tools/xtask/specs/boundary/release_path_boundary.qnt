// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// What `lib-release.yml` does for a release tag under its two switches (#280, #3295).
//
// `PUSH_RELEASE_TAG` allows sealed archives and a GitHub Release. `PUBLISH_CRATES_IO` also allows the
// uploads to crates.io, and the GitHub Release then waits for their confirmation. The publish job gets its
// tokens from Trusted Publishing. crates.io ends such a token after 30 minutes, and a publish can take longer.
//
// Pekko: no counterpart.
module release_path_rules {
  // fraktor-added: two crates without a dependency and one that needs both. A test puts the graph of the
  // workspace here.
  pure val DEPENDENCIES: str -> Set[str] = Map(
    "left" -> Set(),
    "right" -> Set(),
    "dependent" -> Set("left", "right")
  )

  // fraktor-added: every crate of the release.
  pure val ALL_CRATES: Set[str] = DEPENDENCIES.keys()

  // fraktor-added: the two switches, whether the tag names the version of the workspace, whether that
  // version is `0.x`, and whether an archive changes after its digest is recorded.
  type Setup = { pushTag: bool, cratesIo: bool, matches: bool, beforeOne: bool, tampered: bool }

  // fraktor-added: a job of the workflow. A failed job can run again.
  type Job = Waiting | Skipped | Running | Succeeded | Failed

  // fraktor-added: the GitHub Release. `Refused` means that its job is skipped.
  type Release = Undecided | Refused | Prerelease | FullRelease

  // fraktor-added: the newest crates.io token that the publish job got for its OIDC identity. `Due` means
  // that half of its 30 minutes are over, and `Expired` all of them.
  type Token = NoToken | Fresh | Due | Expired | Revoked

  // fraktor-added: what a run of the workflow shows. `sealed` is a verified manifest that later jobs use,
  // `accepted` the number of tokens that crates.io still accepts, `repeated` the crates uploaded more than
  // once, and `refused` the crates whose upload crates.io refused because of the token.
  type Contract = {
    setup: Setup, sealed: bool, token: Token, accepted: int,
    package: Job, publish: Job, confirm: Job, release: Release,
    uploaded: Set[str], confirmed: Set[str], repeated: Set[str], refused: Set[str],
  }

  // fraktor-added: there is a GitHub Release.
  pure def isReleased(c: Contract): bool = c.release == Prerelease or c.release == FullRelease

  // fraktor-added: without `PUSH_RELEASE_TAG` nothing is sealed, uploaded or released.
  pure def tagSwitchHolds(c: Contract): bool =
    not(c.setup.pushTag) implies not(c.sealed or c.token != NoToken or c.uploaded != Set() or isReleased(c))

  // fraktor-added: without `PUBLISH_CRATES_IO` neither crates.io job runs, and no token is asked for.
  pure def cratesIoSwitchHolds(c: Contract): bool =
    not(c.setup.cratesIo) implies and {
      c.token == NoToken,
      c.uploaded == Set(),
      Set(Waiting, Skipped).contains(c.publish),
      Set(Waiting, Skipped).contains(c.confirm),
    }

  // fraktor-added: only the archives that the digests describe, of the version in the tag, go further.
  pure def sealHolds(c: Contract): bool = and {
    c.sealed implies c.setup.matches and not(c.setup.tampered),
    (c.token != NoToken or c.uploaded != Set() or isReleased(c)) implies c.sealed,
  }

  // fraktor-added: a release needs the seal, and with crates.io switched on also the confirmation. It is
  // made whenever it has them, so also when crates.io is switched off.
  pure def releaseHolds(c: Contract): bool = and {
    c.release != Undecided implies
      (isReleased(c) iff c.sealed and (c.setup.cratesIo implies c.confirm == Succeeded)),
    isReleased(c) implies (c.release == Prerelease iff c.setup.beforeOne),
  }

  // fraktor-added: a crate follows its dependencies, goes up once, and all are there at the end.
  pure def uploadsHold(c: Contract): bool = and {
    c.uploaded.forall(crate => DEPENDENCIES.get(crate).subseteq(c.confirmed)),
    c.confirmed.subseteq(c.uploaded),
    c.repeated == Set(),
    (c.publish == Succeeded or c.confirm == Succeeded) implies c.confirmed == ALL_CRATES,
  }

  // fraktor-added: no upload fails because its token is too old, crates.io never accepts two tokens of the
  // job, and none after the job has ended, however it ended.
  pure def tokensHold(c: Contract): bool = and {
    c.refused == Set(),
    c.accepted <= 1,
    c.publish != Running implies c.accepted == 0,
  }

  // fraktor-added: every rule of the release path.
  pure def contractHolds(c: Contract): bool = and {
    tagSwitchHolds(c), cratesIoSwitchHolds(c), sealHolds(c), releaseHolds(c), uploadsHold(c),
    tokensHold(c),
  }
}

module release_path_boundary {
  import release_path_rules.*

  // fraktor-added: bound of the reruns of a failed publish job.
  pure val MAX_RERUNS = 2

  // fraktor-added: both switches on, and nothing wrong.
  pure val FULL: Setup = { pushTag: true, cratesIo: true, matches: true, beforeOne: true, tampered: false }

  // fraktor-added: crates.io switched off.
  pure val TAG_ONLY: Setup = { ...FULL, cratesIo: false }

  // fraktor-added: the visible run, and how often the publish job ran again.
  type State = { run_: Contract, reruns: int }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Init(Setup)
    | Package
    | StartPublish
    | UploadCrate({ name: str })
    | ConfirmCrate({ name: str })
    | PassTime
    | CrashPublish
    | FinishPublish
    | RunConfirm
    | CreateRelease
    | Mutant

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // fraktor-added: a run in which no job has started.
  pure def fresh(setup: Setup): State = {
    run_: {
      setup: setup, sealed: false, token: NoToken, accepted: 0,
      package: Waiting, publish: Waiting, confirm: Waiting, release: Undecided,
      uploaded: Set(), confirmed: Set(), repeated: Set(), refused: Set(),
    },
    reruns: 0,
  }

  // fraktor-added: the kind of the release that a tag asks for.
  pure def releaseOf(setup: Setup): Release = if (setup.beforeOne) Prerelease else FullRelease

  // fraktor-added: the publish job ends with this result, and revokes the token that it has left.
  pure def ended(c: Contract, result: Job): Contract = {
    ...c, publish: result, token: if (c.token == NoToken) NoToken else Revoked, accepted: 0,
  }

  // fraktor-added: starts with these switches and this tag.
  action start(setup: Setup): bool = all { state' = fresh(setup), lastAction' = Init(setup) }

  // fraktor-added: every pair of switches, with every tag.
  action init: bool = {
    nondet pushTag = Set(true, false).oneOf()
    nondet cratesIo = Set(true, false).oneOf()
    nondet matches = Set(true, false).oneOf()
    nondet beforeOne = Set(true, false).oneOf()
    nondet tampered = Set(true, false).oneOf()
    start({ pushTag: pushTag, cratesIo: cratesIo, matches: matches, beforeOne: beforeOne, tampered: tampered })
  }

  // fraktor-added: the package job rehearses without a live tag. With one it checks the tag, seals the
  // archives, and verifies them.
  action package: bool = {
    val setup = state.run_.setup
    val fails = setup.pushTag and (not(setup.matches) or setup.tampered)
    all {
      state.run_.package == Waiting,
      state' = { ...state, run_: {
        ...state.run_, package: if (fails) Failed else Succeeded, sealed: setup.pushTag and not(fails),
      } },
      lastAction' = Package,
    }
  }

  // fraktor-added: the publish job, also as a rerun after a crash. A rerun lets the later jobs decide again.
  action startPublish: bool = {
    val rerun = state.run_.publish == Failed
    val runs = state.run_.sealed and state.run_.setup.cratesIo
    all {
      state.run_.package != Waiting,
      state.run_.publish == Waiting or (rerun and state.reruns < MAX_RERUNS),
      state' = {
        run_: {
          ...state.run_, publish: if (runs) Running else Skipped, confirm: Waiting, release: Undecided,
        },
        reruns: if (rerun) state.reruns + 1 else state.reruns,
      },
      lastAction' = StartPublish,
    }
  }

  // fraktor-added: one upload, after its dependencies are confirmed. The first one gets a token, and a later
  // one replaces a token that is not fresh.
  action uploadCrate(crate: { name: str }): bool = all {
    state.run_.publish == Running,
    not(state.run_.uploaded.contains(crate.name)),
    DEPENDENCIES.get(crate.name).subseteq(state.run_.confirmed),
    state' = { ...state, run_: {
      ...state.run_, uploaded: state.run_.uploaded.union(Set(crate.name)), token: Fresh, accepted: 1,
    } },
    lastAction' = UploadCrate(crate),
  }

  // fraktor-added: the index of crates.io shows an uploaded crate.
  action confirmCrate(crate: { name: str }): bool = all {
    state.run_.publish == Running,
    state.run_.uploaded.contains(crate.name),
    not(state.run_.confirmed.contains(crate.name)),
    state' = { ...state, run_: { ...state.run_, confirmed: state.run_.confirmed.union(Set(crate.name)) } },
    lastAction' = ConfirmCrate(crate),
  }

  // fraktor-added: 15 minutes pass in the publish job, for example while crates.io answers slowly.
  action passTime: bool = all {
    state.run_.publish == Running,
    Set(Fresh, Due).contains(state.run_.token),
    state' = { ...state, run_: {
      ...state.run_, token: if (state.run_.token == Fresh) Due else Expired,
      accepted: if (state.run_.token == Fresh) 1 else 0,
    } },
    lastAction' = PassTime,
  }

  // fraktor-added: the runner or the network fails in the middle of the publish job.
  action crashPublish: bool = all {
    state.run_.publish == Running,
    state.run_.confirmed != ALL_CRATES,
    state' = { ...state, run_: ended(state.run_, Failed) },
    lastAction' = CrashPublish,
  }

  // fraktor-added: the publish job ends with every crate confirmed.
  action finishPublish: bool = all {
    state.run_.publish == Running,
    state.run_.confirmed == ALL_CRATES,
    state' = { ...state, run_: ended(state.run_, Succeeded) },
    lastAction' = FinishPublish,
  }

  // fraktor-added: the confirm job runs only after a publish job that succeeded.
  action runConfirm: bool = all {
    Set(Skipped, Succeeded, Failed).contains(state.run_.publish),
    state.run_.confirm == Waiting,
    state' = { ...state, run_: {
      ...state.run_, confirm: if (state.run_.publish == Succeeded) Succeeded else Skipped,
    } },
    lastAction' = RunConfirm,
  }

  // fraktor-added: the github-release job, once the jobs that it needs have ended.
  action createRelease: bool = {
    val setup = state.run_.setup
    val allowed = state.run_.sealed and (setup.cratesIo implies state.run_.confirm == Succeeded)
    all {
      state.run_.confirm != Waiting,
      state.run_.release == Undecided,
      state' = { ...state, run_: { ...state.run_, release: if (allowed) releaseOf(setup) else Refused } },
      lastAction' = CreateRelease,
    }
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = {
    nondet name = ALL_CRATES.oneOf()
    any {
      package, startPublish, uploadCrate({ name: name }), confirmCrate({ name: name }),
      passTime, crashPublish, finishPublish, runConfirm, createRelease,
    }
  }

  // fraktor-added: negative control, `PUSH_RELEASE_TAG`, the tag and the digests are not looked at.
  action mutantSeal: bool = all {
    state.run_.package == Waiting,
    state' = { ...state, run_: { ...state.run_, package: Succeeded, sealed: true } },
    lastAction' = Mutant,
  }

  // fraktor-added: negative control, the publish job does not look at `PUBLISH_CRATES_IO`.
  action mutantPublish: bool = all {
    state.run_.sealed,
    state' = { ...state, run_: { ...state.run_, publish: Running } },
    lastAction' = Mutant,
  }

  // fraktor-added: negative control, the release does not look at the confirm job.
  action mutantRelease: bool = all {
    state.run_.sealed,
    state' = { ...state, run_: { ...state.run_, release: releaseOf(state.run_.setup) } },
    lastAction' = Mutant,
  }

  // fraktor-added: negative control, the release always waits for a confirmation.
  action mutantRefuse: bool = all {
    state.run_.confirm == Skipped,
    state' = { ...state, run_: { ...state.run_, release: Refused } },
    lastAction' = Mutant,
  }

  // fraktor-added: negative control, an upload looks neither at the dependencies nor at earlier uploads.
  action mutantUpload(name: str): bool = all {
    state.run_.publish == Running,
    state' = { ...state, run_: {
      ...state.run_, uploaded: state.run_.uploaded.union(Set(name)),
      repeated: state.run_.repeated.union(state.run_.uploaded.intersect(Set(name))),
    } },
    lastAction' = Mutant,
  }

  // fraktor-added: negative control, an upload uses the token that the job has, however old it is.
  action mutantOldToken(name: str): bool = all {
    state.run_.publish == Running,
    state.run_.accepted == 0,
    state' = { ...state, run_: { ...state.run_, refused: state.run_.refused.union(Set(name)) } },
    lastAction' = Mutant,
  }

  // fraktor-added: negative control, the job replaces a token and does not revoke the old one.
  action mutantForgetToken: bool = all {
    state.run_.token == Due,
    state' = { ...state, run_: { ...state.run_, token: Fresh, accepted: state.run_.accepted + 1 } },
    lastAction' = Mutant,
  }

  // fraktor-added: negative control, a job that fails does not revoke its token.
  action mutantLeaveToken: bool = all {
    state.run_.publish == Running,
    state' = { ...state, run_: { ...state.run_, publish: Failed } },
    lastAction' = Mutant,
  }

  // fraktor-added: the contract at every step.
  val invariant: bool = contractHolds(state.run_)

  // fraktor-added: with crates.io off, a `0.x` tag gets its archives and a pre-release, and no token.
  run tagOnlyTest = start(TAG_ONLY)
    .then(package).expect(state.run_.sealed and invariant)
    .then(startPublish).expect(state.run_.publish == Skipped and state.run_.token == NoToken and invariant)
    .then(runConfirm).expect(state.run_.confirm == Skipped and invariant)
    .then(createRelease).expect(state.run_.release == Prerelease and invariant)

  // fraktor-added: from `1.0.0` on, the release is no pre-release.
  run tagOnlyFromOneTest = start({ ...TAG_ONLY, beforeOne: false })
    .then(package).then(startPublish).then(runConfirm).then(createRelease)
    .expect(state.run_.release == FullRelease and invariant)

  // fraktor-added: with both switches on, the release follows the confirmation of every crate.
  run fullReleaseTest = start(FULL)
    .then(package)
    .then(startPublish)
    .expect(state.run_.token == NoToken and state.run_.publish == Running and invariant)
    .then(uploadCrate({ name: "left" })).then(confirmCrate({ name: "left" }))
    .then(uploadCrate({ name: "right" })).then(confirmCrate({ name: "right" }))
    .then(uploadCrate({ name: "dependent" })).then(confirmCrate({ name: "dependent" }))
    .then(finishPublish)
    .expect(state.run_.release == Undecided and invariant)
    .then(runConfirm)
    .then(createRelease)
    .expect(state.run_.confirm == Succeeded and state.run_.release == Prerelease and invariant)

  // fraktor-added: a publish that is longer than the life of a token replaces it before the next upload.
  run slowReleaseTest = start(FULL)
    .then(package).then(startPublish)
    .then(uploadCrate({ name: "left" })).then(confirmCrate({ name: "left" }))
    .then(passTime).expect(state.run_.token == Due and state.run_.accepted == 1 and invariant)
    .then(passTime).expect(state.run_.token == Expired and state.run_.accepted == 0 and invariant)
    .then(uploadCrate({ name: "right" })).expect(state.run_.token == Fresh and state.run_.accepted == 1 and invariant)
    .then(confirmCrate({ name: "right" })).then(passTime)
    .then(uploadCrate({ name: "dependent" })).expect(state.run_.token == Fresh and state.run_.accepted == 1 and invariant)
    .then(confirmCrate({ name: "dependent" }))
    .then(finishPublish).expect(state.run_.token == Revoked and state.run_.accepted == 0 and invariant)
    .then(runConfirm).then(createRelease).expect(state.run_.release == Prerelease and invariant)

  // fraktor-added: a crash refuses the release, and the rerun uploads only what is missing.
  run crashAndRerunTest = start(FULL)
    .then(package).then(startPublish)
    .then(uploadCrate({ name: "left" })).then(confirmCrate({ name: "left" }))
    .then(uploadCrate({ name: "right" }))
    .then(crashPublish).expect(state.run_.token == Revoked and invariant)
    .then(runConfirm).expect(state.run_.confirm == Skipped and invariant)
    .then(createRelease).expect(state.run_.release == Refused and invariant)
    .then(startPublish).expect(state.run_.publish == Running and state.reruns == 1 and invariant)
    .then(confirmCrate({ name: "right" }))
    .then(uploadCrate({ name: "dependent" })).then(confirmCrate({ name: "dependent" }))
    .then(finishPublish).then(runConfirm).then(createRelease)
    .expect(state.run_.release == Prerelease and state.run_.repeated == Set() and invariant)

  // fraktor-added: without `PUSH_RELEASE_TAG` the package job only rehearses.
  run allOffTest = start({ ...TAG_ONLY, pushTag: false })
    .then(package).expect(state.run_.package == Succeeded and not(state.run_.sealed) and invariant)
    .then(startPublish).then(runConfirm).then(createRelease)
    .expect(state.run_.publish == Skipped and state.run_.release == Refused and invariant)

  // fraktor-added: `PUBLISH_CRATES_IO` alone does nothing.
  run cratesIoAloneTest = start({ ...FULL, pushTag: false })
    .then(package).then(startPublish).then(runConfirm).then(createRelease)
    .expect(state.run_.publish == Skipped and state.run_.token == NoToken and state.run_.release == Refused and invariant)

  // fraktor-added: a tag that names another version stops at the package job.
  run wrongTagTest = start({ ...FULL, matches: false })
    .then(package).expect(state.run_.package == Failed and invariant)
    .then(startPublish).then(runConfirm).then(createRelease)
    .expect(state.run_.publish == Skipped and state.run_.release == Refused and invariant)

  // fraktor-added: an archive that changed stops at the package job, also with crates.io off.
  run tamperedTest = start({ ...TAG_ONLY, tampered: true })
    .then(package).expect(state.run_.package == Failed and invariant)
    .then(startPublish).then(runConfirm).then(createRelease)
    .expect(state.run_.release == Refused and invariant)

  // fraktor-added: a seal without `PUSH_RELEASE_TAG`.
  run mutantSealWithoutSwitchTest = start({ ...FULL, pushTag: false })
    .then(mutantSeal).expect(not(tagSwitchHolds(state.run_)) and not(invariant))

  // fraktor-added: a seal for a tag that names another version.
  run mutantSealWrongTagTest = start({ ...FULL, matches: false })
    .then(mutantSeal).expect(not(sealHolds(state.run_)) and not(invariant))

  // fraktor-added: a seal over a changed archive.
  run mutantSealTamperedTest = start({ ...FULL, tampered: true })
    .then(mutantSeal).expect(not(sealHolds(state.run_)) and not(invariant))

  // fraktor-added: a publish job with crates.io off.
  run mutantPublishTest = start(TAG_ONLY)
    .then(package).then(mutantPublish).expect(not(cratesIoSwitchHolds(state.run_)) and not(invariant))

  // fraktor-added: a release before the confirmation with crates.io on.
  run mutantReleaseTest = start(FULL)
    .then(package).then(startPublish).then(mutantRelease)
    .expect(not(releaseHolds(state.run_)) and not(invariant))

  // fraktor-added: no release with crates.io off.
  run mutantRefuseTest = start(TAG_ONLY)
    .then(package).then(startPublish).then(runConfirm).then(mutantRefuse)
    .expect(not(releaseHolds(state.run_)) and not(invariant))

  // fraktor-added: an upload before its dependencies.
  run mutantUploadOrderTest = start(FULL)
    .then(package).then(startPublish).then(mutantUpload("dependent"))
    .expect(not(uploadsHold(state.run_)) and not(invariant))

  // fraktor-added: a second upload of a confirmed crate.
  run mutantUploadAgainTest = start(FULL)
    .then(package).then(startPublish)
    .then(uploadCrate({ name: "left" })).then(confirmCrate({ name: "left" }))
    .then(mutantUpload("left")).expect(not(uploadsHold(state.run_)) and not(invariant))

  // fraktor-added: an upload with a token that crates.io has ended.
  run mutantOldTokenTest = start(FULL)
    .then(package).then(startPublish).then(uploadCrate({ name: "left" })).then(passTime).then(passTime)
    .then(mutantOldToken("right")).expect(not(tokensHold(state.run_)) and not(invariant))

  // fraktor-added: two tokens at once.
  run mutantForgetTokenTest = start(FULL)
    .then(package).then(startPublish).then(uploadCrate({ name: "left" })).then(passTime)
    .then(mutantForgetToken).expect(not(tokensHold(state.run_)) and not(invariant))

  // fraktor-added: a token that outlives its job.
  run mutantLeaveTokenTest = start(FULL)
    .then(package).then(startPublish).then(uploadCrate({ name: "left" }))
    .then(mutantLeaveToken).expect(not(tokensHold(state.run_)) and not(invariant))
}
