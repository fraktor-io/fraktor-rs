// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// What `lib-release.yml` does for a release tag under its two switches (#280, #3295).
//
// `PUSH_RELEASE_TAG` allows sealed archives and a GitHub Release. `PUBLISH_CRATES_IO` also allows the
// uploads to crates.io, and the GitHub Release then waits for their confirmation. The publish job gets its
// tokens from Trusted Publishing. crates.io ends such a token after 30 minutes, and a publish can take longer.
// crates.io can also refuse to revoke a token, for a moment or until the job is over.
//
// Outside the model: an exchange whose answer is lost. crates.io may then accept a token that no job ever got, so
// no job can use or revoke it, and it ends by itself.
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

  // fraktor-added: how often the publish job, and then its last step, ask crates.io to revoke a token.
  pure val ATTEMPTS = 4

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

  // fraktor-added: the last step of the publish job, which runs however the job ended. It leaves no token that
  // is not revoked, or crates.io did not confirm that.
  type Cleanup = NoCleanup | Cleaned | Unconfirmed

  // fraktor-added: what a run of the workflow shows. `sealed` is a verified manifest that later jobs use,
  // `accepted` the number of tokens of the newest publish job that crates.io still accepts, `leftover` the number
  // of those that earlier publish jobs had to leave, `denied` how often crates.io refused to revoke a token of the
  // newest job, `repeated` the crates uploaded more than once, and `refused` the crates whose upload crates.io
  // refused because of the token.
  type Contract = {
    setup: Setup, sealed: bool, token: Token, accepted: int, leftover: int, denied: int, cleanup: Cleanup,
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

  // fraktor-added: no upload fails because its token is too old, and crates.io never accepts two tokens of one
  // publish job, also when it refuses to revoke the old one. The rule is for one job: a rerun cannot revoke the
  // `leftover` of a job before it, and gets a token of its own beside it.
  pure def oneTokenHolds(c: Contract): bool = c.refused == Set() and c.accepted <= 1

  // fraktor-added: every publish job tries to revoke its token at the end. A token is left only when crates.io
  // refused every attempt, and the job says so.
  pure def cleanupHolds(c: Contract): bool = and {
    Set(Succeeded, Failed).contains(c.publish) iff c.cleanup != NoCleanup,
    c.cleanup == Cleaned implies c.accepted == 0,
    c.cleanup == Unconfirmed implies c.denied >= ATTEMPTS,
  }

  // fraktor-added: every rule of the release path.
  pure def contractHolds(c: Contract): bool = and {
    tagSwitchHolds(c), cratesIoSwitchHolds(c), sealHolds(c), releaseHolds(c), uploadsHold(c),
    oneTokenHolds(c), cleanupHolds(c),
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

  // fraktor-added: the visible run, how often the publish job ran again, and how many of the next revocations
  // crates.io refuses, and how many leftover tokens are in the second half of their life.
  type State = { run_: Contract, reruns: int, outage: int, leftoverDue: int }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Init(Setup)
    | Package
    | StartPublish
    | UploadCrate({ name: str })
    | ConfirmCrate({ name: str })
    | PassTime
    | RefuseRevocations({ count: int })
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
      setup: setup, sealed: false, token: NoToken, accepted: 0, leftover: 0, denied: 0, cleanup: NoCleanup,
      package: Waiting, publish: Waiting, confirm: Waiting, release: Undecided,
      uploaded: Set(), confirmed: Set(), repeated: Set(), refused: Set(),
    },
    reruns: 0,
    outage: 0,
    leftoverDue: 0,
  }

  // fraktor-added: the kind of the release that a tag asks for.
  pure def releaseOf(setup: Setup): Release = if (setup.beforeOne) Prerelease else FullRelease

  // fraktor-added: the attempts to revoke the newest token, up to the first one that crates.io confirms.
  pure def revoke(s: State): State = {
    val refusals = if (s.outage < ATTEMPTS) s.outage else ATTEMPTS
    val kept = refusals == ATTEMPTS
    if (Set(NoToken, Revoked).contains(s.run_.token)) s else {
      ...s, outage: s.outage - refusals, run_: {
        ...s.run_, denied: s.run_.denied + refusals, token: if (kept) s.run_.token else Revoked,
        accepted: if (kept) s.run_.accepted else 0,
      },
    }
  }

  // fraktor-added: the publish job ends with this result, and its last step revokes the token that is left.
  pure def ended(s: State, result: Job): State = {
    val after = revoke(s)
    val cleaned = Set(NoToken, Revoked).contains(after.run_.token)
    { ...after, run_: { ...after.run_, publish: result, cleanup: if (cleaned) Cleaned else Unconfirmed } }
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

  // fraktor-added: the publish job, also as a rerun after a failure. A rerun lets the later jobs decide again. It
  // cannot revoke a token that the failed job had to leave, and that token ends by itself.
  action startPublish: bool = {
    val rerun = state.run_.publish == Failed
    val runs = state.run_.sealed and state.run_.setup.cratesIo
    all {
      state.run_.package != Waiting,
      state.run_.publish == Waiting or (rerun and state.reruns < MAX_RERUNS),
      state' = {
        ...state,
        run_: {
          ...state.run_, publish: if (runs) Running else Skipped, confirm: Waiting, release: Undecided,
          token: NoToken, accepted: 0, denied: 0, cleanup: NoCleanup,
          leftover: state.run_.leftover + state.run_.accepted,
        },
        leftoverDue: state.leftoverDue + (if (state.run_.token == Due) state.run_.accepted else 0),
        reruns: if (rerun) state.reruns + 1 else state.reruns,
      },
      lastAction' = StartPublish,
    }
  }

  // fraktor-added: one upload, after its dependencies are confirmed. The first one gets a token, and a later
  // one replaces a token that is not fresh. The job gets no second token before crates.io has confirmed that the
  // old one is revoked. Without that it uploads nothing and ends.
  action uploadCrate(crate: { name: str }): bool = {
    val ready = if (state.run_.token == Fresh) state else revoke(state)
    val stops = Set(Due, Expired).contains(ready.run_.token)
    all {
      state.run_.publish == Running,
      not(state.run_.uploaded.contains(crate.name)),
      DEPENDENCIES.get(crate.name).subseteq(state.run_.confirmed),
      state' = if (stops) ended(ready, Failed) else {
        ...ready, run_: {
          ...ready.run_, uploaded: ready.run_.uploaded.union(Set(crate.name)), token: Fresh, accepted: 1,
        },
      },
      lastAction' = UploadCrate(crate),
    }
  }

  // fraktor-added: the index of crates.io shows an uploaded crate.
  action confirmCrate(crate: { name: str }): bool = all {
    state.run_.publish == Running,
    state.run_.uploaded.contains(crate.name),
    not(state.run_.confirmed.contains(crate.name)),
    state' = { ...state, run_: { ...state.run_, confirmed: state.run_.confirmed.union(Set(crate.name)) } },
    lastAction' = ConfirmCrate(crate),
  }

  // fraktor-added: 15 minutes pass in the publish job, for example while crates.io answers slowly, or after a job
  // that had to leave its token.
  action passTime: bool = all {
    state.run_.publish == Running or state.run_.cleanup == Unconfirmed,
    Set(Fresh, Due).contains(state.run_.token),
    state' = { ...state, leftoverDue: state.run_.leftover - state.leftoverDue, run_: {
      ...state.run_, token: if (state.run_.token == Fresh) Due else Expired,
      accepted: if (state.run_.token == Fresh) 1 else 0,
      leftover: state.run_.leftover - state.leftoverDue,
    } },
    lastAction' = PassTime,
  }

  // fraktor-added: crates.io refuses this many of the next revocations, with a status 500.
  action refuseRevocations(refusals: { count: int }): bool = all {
    state.run_.publish == Running,
    state.outage == 0,
    state' = { ...state, outage: refusals.count },
    lastAction' = RefuseRevocations(refusals),
  }

  // fraktor-added: the runner or the network fails in the middle of the publish job.
  action crashPublish: bool = all {
    state.run_.publish == Running,
    state.run_.confirmed != ALL_CRATES,
    state' = ended(state, Failed),
    lastAction' = CrashPublish,
  }

  // fraktor-added: the publish job ends with every crate confirmed.
  action finishPublish: bool = all {
    state.run_.publish == Running,
    state.run_.confirmed == ALL_CRATES,
    state' = ended(state, Succeeded),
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
    // Fewer than one round of attempts, one round, and two.
    nondet count = Set(ATTEMPTS - 1, ATTEMPTS, 2 * ATTEMPTS).oneOf()
    any {
      package, startPublish, uploadCrate({ name: name }), confirmCrate({ name: name }),
      passTime, refuseRevocations({ count: count }), crashPublish, finishPublish, runConfirm, createRelease,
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

  // fraktor-added: negative control, the job gets a second token though crates.io refused to revoke the old one.
  action mutantSecondToken: bool = all {
    state.run_.token == Due,
    state.outage >= ATTEMPTS,
    state' = { ...state, outage: state.outage - ATTEMPTS, run_: {
      ...state.run_, token: Fresh, accepted: state.run_.accepted + 1, denied: state.run_.denied + ATTEMPTS,
    } },
    lastAction' = Mutant,
  }

  // fraktor-added: negative control, the last step gives up at the first refusal.
  action mutantGiveUp: bool = all {
    state.run_.publish == Running,
    state.outage > 0,
    state' = { ...state, outage: state.outage - 1, run_: {
      ...state.run_, publish: Failed, denied: state.run_.denied + 1, cleanup: Unconfirmed,
    } },
    lastAction' = Mutant,
  }

  // fraktor-added: negative control, the last step hides that crates.io still accepts the token.
  action mutantHideToken: bool = all {
    state.run_.publish == Running,
    state' = { ...state, run_: { ...state.run_, publish: Failed, cleanup: Cleaned } },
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
    .then(crashPublish).expect(state.run_.token == Revoked and state.run_.cleanup == Cleaned and invariant)
    .then(runConfirm).expect(state.run_.confirm == Skipped and invariant)
    .then(createRelease).expect(state.run_.release == Refused and invariant)
    .then(startPublish).expect(state.run_.publish == Running and state.reruns == 1 and invariant)
    .then(confirmCrate({ name: "right" }))
    .then(uploadCrate({ name: "dependent" })).then(confirmCrate({ name: "dependent" }))
    .then(finishPublish).then(runConfirm).then(createRelease)
    .expect(state.run_.release == Prerelease and state.run_.repeated == Set() and invariant)

  // fraktor-added: crates.io refuses a revocation three times, first of an old token and then of the last one. The
  // fourth attempt succeeds, and the release goes on.
  run retriedRevocationTest = start(FULL)
    .then(package).then(startPublish)
    .then(uploadCrate({ name: "left" })).then(confirmCrate({ name: "left" }))
    .then(passTime).then(refuseRevocations({ count: 3 }))
    .then(uploadCrate({ name: "right" }))
    .expect(state.run_.token == Fresh and state.run_.accepted == 1 and state.run_.denied == 3 and invariant)
    .then(confirmCrate({ name: "right" }))
    .then(uploadCrate({ name: "dependent" })).then(confirmCrate({ name: "dependent" }))
    .then(refuseRevocations({ count: 3 }))
    .then(finishPublish)
    .expect(state.run_.cleanup == Cleaned and state.run_.accepted == 0 and state.run_.denied == 6 and invariant)
    .then(runConfirm).then(createRelease).expect(state.run_.release == Prerelease and invariant)

  // fraktor-added: crates.io does not revoke an old token. The job ends without a second one, its last step
  // revokes the old one, and the rerun uploads the rest.
  run refusedReplacementTest = start(FULL)
    .then(package).then(startPublish)
    .then(uploadCrate({ name: "left" })).then(confirmCrate({ name: "left" }))
    .then(passTime).then(refuseRevocations({ count: 4 }))
    .then(uploadCrate({ name: "right" }))
    .expect(state.run_.publish == Failed and state.run_.uploaded == Set("left") and invariant)
    .expect(state.run_.cleanup == Cleaned and state.run_.accepted == 0 and state.run_.denied == 4)
    .then(runConfirm).then(createRelease).expect(state.run_.release == Refused and invariant)
    .then(startPublish)
    .then(uploadCrate({ name: "right" })).then(confirmCrate({ name: "right" }))
    .then(uploadCrate({ name: "dependent" })).then(confirmCrate({ name: "dependent" }))
    .then(finishPublish).then(runConfirm).then(createRelease)
    .expect(state.run_.release == Prerelease and state.run_.repeated == Set() and invariant)

  // fraktor-added: crates.io revokes nothing until the job is over. One token is left, the job says so, and the
  // token ends by itself.
  run refusedReplacementAndCleanupTest = start(FULL)
    .then(package).then(startPublish)
    .then(uploadCrate({ name: "left" })).then(confirmCrate({ name: "left" }))
    .then(passTime).then(refuseRevocations({ count: 8 }))
    .then(uploadCrate({ name: "right" }))
    .expect(state.run_.publish == Failed and state.run_.uploaded == Set("left") and invariant)
    .expect(state.run_.cleanup == Unconfirmed and state.run_.accepted == 1 and state.run_.denied == 8)
    .then(passTime).expect(state.run_.token == Expired and state.run_.accepted == 0 and invariant)

  // fraktor-added: a rerun starts at once, while crates.io still accepts the token that the job before had to
  // leave. The rerun has one token of its own and revokes it, and the token of the job before ends by itself.
  run rerunBesideLeftoverTest = start(FULL)
    .then(package).then(startPublish)
    .then(uploadCrate({ name: "left" })).then(confirmCrate({ name: "left" }))
    .then(refuseRevocations({ count: 4 }))
    .then(crashPublish).expect(state.run_.cleanup == Unconfirmed and state.run_.accepted == 1 and invariant)
    .then(startPublish).expect(state.run_.accepted == 0 and state.run_.leftover == 1 and invariant)
    .then(uploadCrate({ name: "right" })).then(confirmCrate({ name: "right" }))
    .expect(state.run_.accepted == 1 and state.run_.leftover == 1 and invariant)
    .then(passTime).expect(state.run_.accepted == 1 and state.run_.leftover == 1 and invariant)
    .then(uploadCrate({ name: "dependent" })).then(confirmCrate({ name: "dependent" }))
    .then(passTime).expect(state.run_.accepted == 1 and state.run_.leftover == 0 and invariant)
    .then(finishPublish).expect(state.run_.cleanup == Cleaned and state.run_.accepted == 0 and invariant)
    .then(runConfirm).then(createRelease).expect(state.run_.release == Prerelease and invariant)

  // fraktor-added: only the last step cannot revoke. Every crate is there, so the release goes on.
  run refusedCleanupTest = start(FULL)
    .then(package).then(startPublish)
    .then(uploadCrate({ name: "left" })).then(confirmCrate({ name: "left" }))
    .then(uploadCrate({ name: "right" })).then(confirmCrate({ name: "right" }))
    .then(uploadCrate({ name: "dependent" })).then(confirmCrate({ name: "dependent" }))
    .then(refuseRevocations({ count: 4 }))
    .then(finishPublish)
    .expect(state.run_.cleanup == Unconfirmed and state.run_.accepted == 1 and invariant)
    .then(runConfirm).then(createRelease).expect(state.run_.release == Prerelease and invariant)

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
    .then(mutantOldToken("right")).expect(not(oneTokenHolds(state.run_)) and not(invariant))

  // fraktor-added: two tokens at once.
  run mutantForgetTokenTest = start(FULL)
    .then(package).then(startPublish).then(uploadCrate({ name: "left" })).then(passTime)
    .then(mutantForgetToken).expect(not(oneTokenHolds(state.run_)) and not(invariant))

  // fraktor-added: a second token beside one that is not revoked.
  run mutantSecondTokenTest = start(FULL)
    .then(package).then(startPublish).then(uploadCrate({ name: "left" })).then(passTime)
    .then(refuseRevocations({ count: 4 }))
    .then(mutantSecondToken).expect(not(oneTokenHolds(state.run_)) and not(invariant))

  // fraktor-added: a last step that tries only once.
  run mutantGiveUpTest = start(FULL)
    .then(package).then(startPublish).then(uploadCrate({ name: "left" }))
    .then(refuseRevocations({ count: 3 }))
    .then(mutantGiveUp).expect(not(cleanupHolds(state.run_)) and not(invariant))

  // fraktor-added: a last step that does not say that a token is left.
  run mutantHideTokenTest = start(FULL)
    .then(package).then(startPublish).then(uploadCrate({ name: "left" }))
    .then(mutantHideToken).expect(not(cleanupHolds(state.run_)) and not(invariant))

  // fraktor-added: a token that outlives its job.
  run mutantLeaveTokenTest = start(FULL)
    .then(package).then(startPublish).then(uploadCrate({ name: "left" }))
    .then(mutantLeaveToken).expect(not(cleanupHolds(state.run_)) and not(invariant))
}
