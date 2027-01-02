// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// What `xtask sync-first-party-crates` changes on GitHub when a first-party crate was released.
//
// The sender repeats its event when it resumes a release, and events can arrive late, after `main` has a
// newer version. An event can name some crates of a release first and every crate later. Between two events
// people merge, close, and amend pull requests, and delete or amend branches. An event leaves one open Draft
// pull request whose branch has the versions that `main` lacks. It changes nothing when that is so already or
// when `main` needs nothing. It never drops the commits that a reviewer added to the branch: when such a
// branch lacks a version, the event fails and leaves the branch to the reviewer. A request that breaks the
// payload contract changes nothing and fails with the first rule that it breaks.
//
// The model has one source and two versions, each with a branch of its own. The merge of a branch that lacks
// a crate, the index of crates.io, a lost race for the branch, and the form of the workflow are not in it.
// `FirstPartySync.lean` proves the decision for every state of `main`, `first_party_sync_test.rs` of `xtask`
// covers the index, Git refuses the lost race, and `xtask/tests/workflows/first_party_sync.rs` covers the form.
//
// Pekko: no counterpart.
module first_party_sync_rules {
  // fraktor-added: the branch of a version. `Synced` has every crate at the version, and `Behind` lacks a
  // crate that the request for it did not name. The two `Amended` ones also have a commit of a reviewer.
  type Branch = Absent | Behind | Synced | BehindAmended | Amended

  // fraktor-added: the branch of a version and the number of its open pull requests.
  type Proposal = { branch: Branch, requests: int }

  // fraktor-added: what everybody sees on GitHub. `main` is the version there, 0 before both releases.
  type World = { main: int, first: Proposal, second: Proposal }

  // fraktor-added: the crates that an event names.
  type Crates = SomeCrates | EveryCrate

  // fraktor-added: what a request says, as far as its acceptance depends on it.
  type Request = { knownSource: bool, validVersion: bool, namesACrate: bool, namesAForeign: bool }

  // fraktor-added: how the last step ended. `Waiting` stands after everything that is no event, and each
  // one behind `Taken` names why an event failed.
  type Outcome = Waiting | Taken | UnknownSource | BadVersion | NoCrate | ForeignCrate | WouldDropWork

  // fraktor-added: GitHub before and after the last step, and the event with its answer.
  type Contract = {
    before: World, after: World, version: int, crates: Crates, request: Request, outcome: Outcome,
  }

  // fraktor-added: the branch and the pull requests of a version.
  pure def proposal(world: World, version: int): Proposal = if (version == 1) world.first else world.second

  // fraktor-added: the branch has the versions of the named crates.
  pure def carries(branch: Branch, crates: Crates): bool =
    branch == Synced or branch == Amended or (crates == SomeCrates and branch != Absent)

  // fraktor-added: the branch has a commit of a reviewer.
  pure def hasWork(branch: Branch): bool = branch == Amended or branch == BehindAmended

  // fraktor-added: a request keeps every rule of the payload contract.
  pure def isAccepted(r: Request): bool =
    r.knownSource and r.validVersion and r.namesACrate and not(r.namesAForeign)

  // fraktor-added: a version has at most one open pull request.
  pure def isSingle(world: World): bool = world.first.requests <= 1 and world.second.requests <= 1

  // fraktor-added: a request fails with a rule exactly when it breaks that rule and no earlier one.
  pure def namesTheFirstFault(c: Contract): bool = and {
    (c.outcome == UnknownSource) == not(c.request.knownSource),
    (c.outcome == BadVersion) == (c.request.knownSource and not(c.request.validVersion)),
    (c.outcome == NoCrate) == (c.request.knownSource and c.request.validVersion and not(c.request.namesACrate)),
    (c.outcome == ForeignCrate) ==
      (c.request.knownSource and c.request.validVersion and c.request.namesACrate and c.request.namesAForeign),
  }

  // fraktor-added: an event that fails changes nothing.
  pure def failsWithoutChange(c: Contract): bool = c.outcome != Taken implies c.after == c.before

  // fraktor-added: an accepted event fails exactly when the branch has a commit of a reviewer and lacks a
  // version that `main` lacks as well.
  pure def stopsOnlyForWork(c: Contract): bool =
    (c.outcome == WouldDropWork) == and {
      isAccepted(c.request),
      c.version > c.before.main,
      hasWork(proposal(c.before, c.version).branch),
      not(carries(proposal(c.before, c.version).branch, c.crates)),
    }

  // fraktor-added: an event touches neither `main` nor the other version.
  pure def leavesTheRest(c: Contract): bool = and {
    c.after.main == c.before.main,
    proposal(c.after, 3 - c.version) == proposal(c.before, 3 - c.version),
  }

  // fraktor-added: an event for a version that `main` lacks ends with one open pull request that has it,
  // unless it fails.
  pure def reachesTheGoal(c: Contract): bool =
    (c.outcome == Taken and c.version > c.before.main) implies and {
      carries(proposal(c.after, c.version).branch, c.crates),
      proposal(c.after, c.version).requests == 1,
    }

  // fraktor-added: an event for a version that `main` has, or has passed, changes nothing.
  pure def neverLowers(c: Contract): bool = c.version <= c.before.main implies c.after == c.before

  // fraktor-added: a branch that has the versions or a commit of a reviewer stays as it is.
  pure def keepsReviewedWork(c: Contract): bool =
    (hasWork(proposal(c.before, c.version).branch) or carries(proposal(c.before, c.version).branch, c.crates))
      implies proposal(c.after, c.version).branch == proposal(c.before, c.version).branch

  // fraktor-added: what every step keeps to.
  pure def contractHolds(c: Contract): bool = and {
    isSingle(c.after),
    c.outcome != Waiting implies and {
      namesTheFirstFault(c), failsWithoutChange(c), stopsOnlyForWork(c), leavesTheRest(c), reachesTheGoal(c),
      neverLowers(c), keepsReviewedWork(c),
    },
  }
}

module first_party_sync_boundary {
  import first_party_sync_rules.*

  // fraktor-added: no branch and no pull request.
  pure val NOTHING: Proposal = { branch: Absent, requests: 0 }

  // fraktor-added: GitHub before the first release.
  pure val START: World = { main: 0, first: NOTHING, second: NOTHING }

  // fraktor-added: a request that keeps the payload contract.
  pure val VALID: Request = { knownSource: true, validVersion: true, namesACrate: true, namesAForeign: false }

  // fraktor-added: one record.
  type State = { seen: Contract }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Init
    | Release({ version: int, crates: Crates })
    | Reject({ request: Request })
    | Merge({ version: int })
    | Close({ version: int })
    | Delete({ version: int })
    | Amend({ version: int })
    | TakeBack({ version: int })
    | MoveMain
    | MutantOpenTwice
    | MutantLower
    | MutantDropWork

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // fraktor-added: `world` with another proposal for a version.
  pure def withProposal(world: World, version: int, changed: Proposal): World =
    if (version == 1) { ...world, first: changed } else { ...world, second: changed }

  // fraktor-added: the first rule that a request breaks, or `Taken`.
  pure def judged(r: Request): Outcome =
    if (not(r.knownSource)) UnknownSource
    else if (not(r.validVersion)) BadVersion
    else if (not(r.namesACrate)) NoCrate
    else if (r.namesAForeign) ForeignCrate
    else Taken

  // fraktor-added: what an event that does not fail makes of the proposal of its version.
  pure def proposed(old: Proposal, crates: Crates): Proposal = {
    branch: if (carries(old.branch, crates)) old.branch else if (crates == EveryCrate) Synced else Behind,
    requests: if (old.requests == 0) 1 else old.requests,
  }

  // fraktor-added: an accepted event, with what it does.
  pure def delivered(world: World, version: int, crates: Crates): Contract = {
    val old = proposal(world, version)
    val answer = { before: world, after: world, version: version, crates: crates, request: VALID, outcome: Taken }
    if (version <= world.main) answer
    else if (hasWork(old.branch) and not(carries(old.branch, crates))) { ...answer, outcome: WouldDropWork }
    else { ...answer, after: withProposal(world, version, proposed(old, crates)) }
  }

  // fraktor-added: a step that is no event leads to `world`.
  action person(world: World): bool = state' = {
    seen: {
      before: state.seen.after, after: world, version: 0, crates: EveryCrate, request: VALID, outcome: Waiting,
    },
  }

  // fraktor-added: the event for a release arrives.
  action release(version: int, crates: Crates): bool = all {
    state' = { seen: delivered(state.seen.after, version, crates) },
    lastAction' = Release({ version: version, crates: crates }),
  }

  // fraktor-added: a request arrives that breaks the payload contract.
  action reject(request: Request): bool = all {
    not(isAccepted(request)),
    request.namesAForeign implies request.namesACrate,
    state' = {
      seen: { ...delivered(state.seen.after, 1, EveryCrate), after: state.seen.after, request: request,
        outcome: judged(request) },
    },
    lastAction' = Reject({ request: request }),
  }

  // fraktor-added: somebody merges the pull request with every crate, and the branch stays.
  action merge(version: int): bool = all {
    proposal(state.seen.after, version).requests == 1,
    carries(proposal(state.seen.after, version).branch, EveryCrate),
    version > state.seen.after.main,
    person({
      ...withProposal(state.seen.after, version, { ...proposal(state.seen.after, version), requests: 0 }),
      main: version,
    }),
    lastAction' = Merge({ version: version }),
  }

  // fraktor-added: somebody closes the pull request without a merge.
  action close(version: int): bool = all {
    proposal(state.seen.after, version).requests == 1,
    person(withProposal(state.seen.after, version, { ...proposal(state.seen.after, version), requests: 0 })),
    lastAction' = Close({ version: version }),
  }

  // fraktor-added: somebody deletes the branch, and GitHub closes its pull request.
  action delete(version: int): bool = all {
    proposal(state.seen.after, version).branch != Absent,
    person(withProposal(state.seen.after, version, NOTHING)),
    lastAction' = Delete({ version: version }),
  }

  // fraktor-added: a reviewer adds a commit to the branch.
  action amend(version: int): bool = all {
    Set(Synced, Behind).contains(proposal(state.seen.after, version).branch),
    person(withProposal(state.seen.after, version, {
      ...proposal(state.seen.after, version),
      branch: if (proposal(state.seen.after, version).branch == Synced) Amended else BehindAmended,
    })),
    lastAction' = Amend({ version: version }),
  }

  // fraktor-added: a reviewer commits the old version of the crates that `SomeCrates` leaves out.
  action takeBack(version: int): bool = all {
    carries(proposal(state.seen.after, version).branch, EveryCrate),
    person(withProposal(state.seen.after, version, {
      ...proposal(state.seen.after, version), branch: BehindAmended,
    })),
    lastAction' = TakeBack({ version: version }),
  }

  // fraktor-added: `main` gets a commit that has nothing to do with the release.
  action moveMain: bool = all {
    person(state.seen.after),
    lastAction' = MoveMain,
  }

  // fraktor-added: GitHub before the first release.
  action init: bool = all {
    state' = {
      seen: { before: START, after: START, version: 0, crates: EveryCrate, request: VALID, outcome: Waiting },
    },
    lastAction' = Init,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = {
    nondet version = Set(1, 2).oneOf()
    nondet crates = Set(SomeCrates, EveryCrate).oneOf()
    nondet knownSource = Set(false, true).oneOf()
    nondet validVersion = Set(false, true).oneOf()
    nondet namesACrate = Set(false, true).oneOf()
    nondet namesAForeign = Set(false, true).oneOf()
    any {
      release(version, crates),
      reject({
        knownSource: knownSource, validVersion: validVersion, namesACrate: namesACrate, namesAForeign: namesAForeign,
      }),
      merge(version),
      close(version),
      delete(version),
      amend(version),
      takeBack(version),
      moveMain,
    }
  }

  // fraktor-added: negative control, an event that does not see the open pull request.
  action mutantOpenTwice: bool = all {
    state.seen.after.first.requests == 1,
    state' = {
      seen: {
        ...delivered(state.seen.after, 1, EveryCrate),
        after: withProposal(state.seen.after, 1, { ...state.seen.after.first, requests: 2 }),
      },
    },
    lastAction' = MutantOpenTwice,
  }

  // fraktor-added: negative control, an event that does not see the newer version on `main`.
  action mutantLower: bool = all {
    state.seen.after.main == 2,
    state' = {
      seen: {
        ...delivered(state.seen.after, 1, EveryCrate),
        after: withProposal(state.seen.after, 1, proposed(state.seen.after.first, EveryCrate)),
      },
    },
    lastAction' = MutantLower,
  }

  // fraktor-added: negative control, an event that does not see who made the commits and pushes over them.
  action mutantDropWork: bool = all {
    state.seen.after.first.branch == BehindAmended,
    state' = {
      seen: {
        ...delivered(state.seen.after, 1, EveryCrate),
        after: withProposal(state.seen.after, 1, { branch: Synced, requests: 1 }),
        outcome: Taken,
      },
    },
    lastAction' = MutantDropWork,
  }

  // fraktor-added: the contract at every step.
  val invariant: bool = contractHolds(state.seen)

  // fraktor-added: a repeated event changes nothing, before the merge and after it.
  run repeatedEventTest = init
    .then(release(1, EveryCrate)).expect(state.seen.after.first == { branch: Synced, requests: 1 } and invariant)
    .then(release(1, EveryCrate)).expect(state.seen.after == state.seen.before and invariant)
    .then(moveMain).then(release(1, EveryCrate)).expect(state.seen.after == state.seen.before and invariant)
    .then(merge(1)).then(release(1, EveryCrate)).expect(state.seen.after == state.seen.before and invariant)

  // fraktor-added: an event that arrives after the merge of a newer version changes nothing.
  run lateEventTest = init
    .then(release(2, EveryCrate)).then(merge(2)).then(release(1, EveryCrate))
    .expect(state.seen.after.first == NOTHING and state.seen.after.main == 2 and invariant)

  // fraktor-added: the commit of a reviewer stays, with an open pull request and with a closed one.
  run reviewedBranchTest = init
    .then(release(1, EveryCrate)).then(amend(1)).then(moveMain).then(release(1, EveryCrate))
    .expect(state.seen.after.first == { branch: Amended, requests: 1 } and invariant)
    .then(close(1)).then(release(1, SomeCrates))
    .expect(state.seen.after.first == { branch: Amended, requests: 1 } and invariant)

  // fraktor-added: an event for more crates fails when the branch has a commit of a reviewer, each time and
  // with a closed pull request too. An event for the crates that the branch has is taken.
  run reviewedBehindTest = init
    .then(release(1, SomeCrates)).then(amend(1)).then(release(1, EveryCrate))
    .expect(state.seen.after.first == { branch: BehindAmended, requests: 1 })
    .expect(state.seen.outcome == WouldDropWork and invariant)
    .then(release(1, SomeCrates)).expect(state.seen.outcome == Taken and invariant)
    .then(close(1)).then(release(1, EveryCrate))
    .expect(state.seen.after.first == { branch: BehindAmended, requests: 0 })
    .expect(state.seen.outcome == WouldDropWork and invariant)
    .then(delete(1)).then(release(1, EveryCrate))
    .expect(state.seen.after.first == { branch: Synced, requests: 1 } and invariant)
    .then(amend(1)).then(takeBack(1)).then(release(1, EveryCrate))
    .expect(state.seen.after.first == { branch: BehindAmended, requests: 1 })
    .expect(state.seen.outcome == WouldDropWork and invariant)

  // fraktor-added: an event repairs what is missing: the crates, the pull request, or the branch.
  run repairTest = init
    .then(release(1, SomeCrates)).expect(state.seen.after.first == { branch: Behind, requests: 1 } and invariant)
    .then(release(1, EveryCrate)).expect(state.seen.after.first == { branch: Synced, requests: 1 } and invariant)
    .then(close(1)).then(release(1, EveryCrate))
    .expect(state.seen.after.first == { branch: Synced, requests: 1 } and invariant)
    .then(delete(1)).then(release(1, SomeCrates)).then(close(1)).then(release(1, EveryCrate))
    .expect(state.seen.after.first == { branch: Synced, requests: 1 } and invariant)

  // fraktor-added: two releases have pull requests of their own.
  run twoReleasesTest = init
    .then(release(1, EveryCrate)).then(release(2, EveryCrate))
    .expect(state.seen.after.first == state.seen.after.second and invariant)
    .then(merge(1)).then(release(2, EveryCrate)).expect(state.seen.after == state.seen.before and invariant)
    .then(merge(2)).expect(state.seen.after.main == 2 and invariant)

  // fraktor-added: a request that breaks rules of the payload contract changes nothing, whatever is there,
  // and fails with the first rule that it breaks.
  run refusedRequestTest = init
    .then(reject({ knownSource: false, validVersion: false, namesACrate: true, namesAForeign: true }))
    .expect(state.seen.outcome == UnknownSource and invariant)
    .then(reject({ ...VALID, validVersion: false, namesACrate: false }))
    .expect(state.seen.outcome == BadVersion and invariant)
    .then(reject({ ...VALID, namesACrate: false })).expect(state.seen.outcome == NoCrate and invariant)
    .then(reject({ ...VALID, namesAForeign: true })).expect(state.seen.outcome == ForeignCrate and invariant)
    .then(release(1, EveryCrate)).then(reject({ ...VALID, validVersion: false, namesAForeign: true }))
    .expect(state.seen.outcome == BadVersion and state.seen.after == state.seen.before and invariant)

  // fraktor-added: the first negative control breaks the contract.
  run mutantOpenTwiceTest = init
    .then(release(1, EveryCrate)).then(mutantOpenTwice)
    .expect(not(isSingle(state.seen.after)) and not(invariant))

  // fraktor-added: the second negative control breaks the contract.
  run mutantLowerTest = init
    .then(release(2, EveryCrate)).then(merge(2)).then(mutantLower)
    .expect(not(neverLowers(state.seen)) and not(invariant))

  // fraktor-added: the third negative control breaks the contract.
  run mutantDropWorkTest = init
    .then(release(1, SomeCrates)).then(amend(1)).then(mutantDropWork)
    .expect(not(keepsReviewedWork(state.seen)) and not(stopsOnlyForWork(state.seen)) and not(invariant))
}
