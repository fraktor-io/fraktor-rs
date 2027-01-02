// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// What `xtask sync-first-party-crates` changes on GitHub when a first-party crate was released.
//
// The sender repeats its event when it resumes a release, and events can arrive late, after `main` has a
// newer version. Between two events people merge, close, and amend pull requests, and delete or overwrite
// branches. An event leaves one open Draft pull request whose branch has the versions that `main` lacks. It
// changes nothing when that is so already or when `main` needs nothing, and it never drops the commits that
// a reviewer added to the branch. A request that breaks the payload contract changes nothing and fails.
//
// The model has one source and two versions, each with a branch of its own. The index of crates.io, a lost
// race for the branch, and the form of the workflow are not in it: `first_party_sync_test.rs` of `xtask`
// and `xtask/tests/workflows/first_party_sync.rs` cover the first and the last, and Git refuses the second.
//
// Pekko: no counterpart.
module first_party_sync_rules {
  // fraktor-added: the branch of a version. `Amended` has the versions and a commit of a reviewer, and
  // `Behind` lacks a version.
  type Branch = Absent | Synced | Amended | Behind

  // fraktor-added: the branch of a version and the number of its open pull requests.
  type Proposal = { branch: Branch, requests: int }

  // fraktor-added: what everybody sees on GitHub. `main` is the version there, 0 before both releases.
  type World = { main: int, first: Proposal, second: Proposal }

  // fraktor-added: how the last event ended. `Waiting` stands after everything that is no event.
  type Outcome = Waiting | Taken | Refused

  // fraktor-added: why a request breaks the payload contract.
  type Reason = UnknownRepository | UnknownCrate | NoCrate | BadVersion

  // fraktor-added: GitHub before and after the last step, and the version that an event named, or 0.
  type Contract = { before: World, after: World, version: int, outcome: Outcome }

  // fraktor-added: the branch and the pull requests of a version.
  pure def proposal(world: World, version: int): Proposal = if (version == 1) world.first else world.second

  // fraktor-added: the branch has the versions.
  pure def carries(branch: Branch): bool = branch == Synced or branch == Amended

  // fraktor-added: a version has at most one open pull request.
  pure def isSingle(world: World): bool = world.first.requests <= 1 and world.second.requests <= 1

  // fraktor-added: an event touches neither `main` nor the other version.
  pure def leavesTheRest(c: Contract): bool = and {
    c.after.main == c.before.main,
    proposal(c.after, 3 - c.version) == proposal(c.before, 3 - c.version),
  }

  // fraktor-added: an event for a version that `main` lacks ends with one open pull request that has it.
  pure def reachesTheGoal(c: Contract): bool =
    c.version > c.before.main implies and {
      carries(proposal(c.after, c.version).branch),
      proposal(c.after, c.version).requests == 1,
    }

  // fraktor-added: an event for a version that `main` has, or has passed, changes nothing.
  pure def neverLowers(c: Contract): bool = c.version <= c.before.main implies c.after == c.before

  // fraktor-added: a branch that has the versions stays as it is.
  pure def keepsReviewedWork(c: Contract): bool =
    carries(proposal(c.before, c.version).branch) implies
      proposal(c.after, c.version).branch == proposal(c.before, c.version).branch

  // fraktor-added: what every step keeps to.
  pure def contractHolds(c: Contract): bool = and {
    isSingle(c.after),
    c.outcome == Refused implies c.after == c.before,
    c.outcome == Taken implies
      and { leavesTheRest(c), reachesTheGoal(c), neverLowers(c), keepsReviewedWork(c) },
  }
}

module first_party_sync_boundary {
  import first_party_sync_rules.*

  // fraktor-added: no branch and no pull request.
  pure val NOTHING: Proposal = { branch: Absent, requests: 0 }

  // fraktor-added: GitHub before the first release.
  pure val START: World = { main: 0, first: NOTHING, second: NOTHING }

  // fraktor-added: one record.
  type State = { seen: Contract }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Init
    | Release({ version: int })
    | Reject({ reason: Reason })
    | Merge({ version: int })
    | Close({ version: int })
    | Delete({ version: int })
    | Amend({ version: int })
    | Overwrite({ version: int })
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

  // fraktor-added: what an event makes of the proposal of its version.
  pure def proposed(old: Proposal): Proposal = {
    branch: if (carries(old.branch)) old.branch else Synced,
    requests: if (old.requests == 0) 1 else old.requests,
  }

  // fraktor-added: GitHub after an event.
  pure def released(world: World, version: int): World =
    if (version <= world.main) world else withProposal(world, version, proposed(proposal(world, version)))

  // fraktor-added: a step that is no event leads to `world`.
  action person(world: World): bool =
    state' = { seen: { before: state.seen.after, after: world, version: 0, outcome: Waiting } }

  // fraktor-added: the event for a release arrives.
  action release(version: int): bool = all {
    state' = {
      seen: {
        before: state.seen.after, after: released(state.seen.after, version), version: version, outcome: Taken,
      },
    },
    lastAction' = Release({ version: version }),
  }

  // fraktor-added: a request arrives that breaks the payload contract.
  action reject(reason: Reason): bool = all {
    state' = {
      seen: { before: state.seen.after, after: state.seen.after, version: 0, outcome: Refused },
    },
    lastAction' = Reject({ reason: reason }),
  }

  // fraktor-added: somebody merges the pull request, and the branch stays.
  action merge(version: int): bool = all {
    proposal(state.seen.after, version).requests == 1,
    carries(proposal(state.seen.after, version).branch),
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
    proposal(state.seen.after, version).branch == Synced,
    person(withProposal(state.seen.after, version, { ...proposal(state.seen.after, version), branch: Amended })),
    lastAction' = Amend({ version: version }),
  }

  // fraktor-added: somebody pushes a commit to the branch that takes the old versions back.
  action overwrite(version: int): bool = all {
    carries(proposal(state.seen.after, version).branch),
    person(withProposal(state.seen.after, version, { ...proposal(state.seen.after, version), branch: Behind })),
    lastAction' = Overwrite({ version: version }),
  }

  // fraktor-added: `main` gets a commit that has nothing to do with the release.
  action moveMain: bool = all {
    person(state.seen.after),
    lastAction' = MoveMain,
  }

  // fraktor-added: GitHub before the first release.
  action init: bool = all {
    state' = { seen: { before: START, after: START, version: 0, outcome: Waiting } },
    lastAction' = Init,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = {
    nondet version = Set(1, 2).oneOf()
    nondet reason = Set(UnknownRepository, UnknownCrate, NoCrate, BadVersion).oneOf()
    any {
      release(version),
      reject(reason),
      merge(version),
      close(version),
      delete(version),
      amend(version),
      overwrite(version),
      moveMain,
    }
  }

  // fraktor-added: negative control, an event that does not see the open pull request.
  action mutantOpenTwice: bool = all {
    state.seen.after.first.requests == 1,
    state' = {
      seen: {
        before: state.seen.after,
        after: withProposal(state.seen.after, 1, { ...state.seen.after.first, requests: 2 }),
        version: 1,
        outcome: Taken,
      },
    },
    lastAction' = MutantOpenTwice,
  }

  // fraktor-added: negative control, an event that does not see the newer version on `main`.
  action mutantLower: bool = all {
    state.seen.after.main == 2,
    state' = {
      seen: {
        before: state.seen.after,
        after: withProposal(state.seen.after, 1, proposed(state.seen.after.first)),
        version: 1,
        outcome: Taken,
      },
    },
    lastAction' = MutantLower,
  }

  // fraktor-added: negative control, an event that pushes over the commit of a reviewer.
  action mutantDropWork: bool = all {
    state.seen.after.first.branch == Amended,
    state' = {
      seen: {
        before: state.seen.after,
        after: withProposal(state.seen.after, 1, { ...state.seen.after.first, branch: Synced }),
        version: 1,
        outcome: Taken,
      },
    },
    lastAction' = MutantDropWork,
  }

  // fraktor-added: the contract at every step.
  val invariant: bool = contractHolds(state.seen)

  // fraktor-added: a repeated event changes nothing, before the merge and after it.
  run repeatedEventTest = init
    .then(release(1)).expect(state.seen.after.first == { branch: Synced, requests: 1 } and invariant)
    .then(release(1)).expect(state.seen.after == state.seen.before and invariant)
    .then(moveMain).then(release(1)).expect(state.seen.after == state.seen.before and invariant)
    .then(merge(1)).then(release(1)).expect(state.seen.after == state.seen.before and invariant)

  // fraktor-added: an event that arrives after the merge of a newer version changes nothing.
  run lateEventTest = init
    .then(release(2)).then(merge(2)).then(release(1))
    .expect(state.seen.after.first == NOTHING and state.seen.after.main == 2 and invariant)

  // fraktor-added: the commit of a reviewer stays, with an open pull request and with a closed one.
  run reviewedBranchTest = init
    .then(release(1)).then(amend(1)).then(moveMain).then(release(1))
    .expect(state.seen.after.first == { branch: Amended, requests: 1 } and invariant)
    .then(close(1)).then(release(1))
    .expect(state.seen.after.first == { branch: Amended, requests: 1 } and invariant)

  // fraktor-added: an event repairs what is missing: the versions, the pull request, or the branch.
  run repairTest = init
    .then(release(1)).then(overwrite(1)).then(release(1))
    .expect(state.seen.after.first == { branch: Synced, requests: 1 } and invariant)
    .then(overwrite(1)).then(close(1)).then(release(1))
    .expect(state.seen.after.first == { branch: Synced, requests: 1 } and invariant)
    .then(delete(1)).then(release(1))
    .expect(state.seen.after.first == { branch: Synced, requests: 1 } and invariant)

  // fraktor-added: two releases have pull requests of their own.
  run twoReleasesTest = init
    .then(release(1)).then(release(2)).expect(state.seen.after.first == state.seen.after.second and invariant)
    .then(merge(1)).then(release(2)).expect(state.seen.after == state.seen.before and invariant)
    .then(merge(2)).expect(state.seen.after.main == 2 and invariant)

  // fraktor-added: a request that breaks the payload contract changes nothing, whatever is there.
  run refusedRequestTest = init
    .then(reject(UnknownRepository)).then(reject(UnknownCrate)).then(reject(NoCrate)).then(reject(BadVersion))
    .expect(state.seen.after == START and state.seen.outcome == Refused and invariant)
    .then(release(1)).then(reject(UnknownCrate)).expect(state.seen.after == state.seen.before and invariant)

  // fraktor-added: the first negative control breaks the contract.
  run mutantOpenTwiceTest = init
    .then(release(1)).then(mutantOpenTwice).expect(not(isSingle(state.seen.after)) and not(invariant))

  // fraktor-added: the second negative control breaks the contract.
  run mutantLowerTest = init
    .then(release(2)).then(merge(2)).then(mutantLower).expect(not(neverLowers(state.seen)) and not(invariant))

  // fraktor-added: the third negative control breaks the contract.
  run mutantDropWorkTest = init
    .then(release(1)).then(amend(1)).then(mutantDropWork)
    .expect(not(keepsReviewedWork(state.seen)) and not(invariant))
}
