// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// When `check` accepts the shards of `check-tools`.
//
// `matrix-plan` gives the number of shards and the shard of each step. A step runs on that shard
// only, so a step without a shard would run nowhere, and the run would still look green. One step
// runs on every shard, with the test targets that the plan gives the shard, and says at its end
// which ones it ran. Each shard whose steps all succeeded and that ran all of its targets leaves a
// receipt with the names of both. `check` compares the receipts with the plan, and reads the result
// of the matrix together with that of `check-tools-gate`.
// `matrix_plan_boundary.qnt` has the gate itself. The model has up to two shards.
//
// Pekko: no counterpart.
module check_tools_receipts_rules {
  // fraktor-added: what one shard of `check-tools` runs as a whole: a step, or test targets of the
  // step that every shard runs. The targets are one that takes long, and all others.
  type Tool =
    Draft | Readiness | Crates | Domains | Shards | SynTests | LongTarget | OtherTargets

  // fraktor-added: how a job ended.
  type Outcome = Success | Failure | Cancelled | Skipped

  // fraktor-added: what `check` answers. `Waiting` stands for not asked yet.
  type Verdict = Waiting | Accepted | Refused

  // fraktor-added: the results that `check` reads: whether the diff selects `check-tools`, that of
  // its matrix, and that of its gate.
  type Results = { required: bool, matrix: Outcome, gate: Outcome }

  // fraktor-added: one run. `owners` has the shard of each step that has one. `receipts` has the
  // steps that each shard with a receipt ran.
  type Contract = {
    count: int, owners: Tool -> int, receipts: int -> Set[Tool], results: Results, verdict: Verdict,
  }

  // fraktor-added: the test targets of the step that every shard runs.
  pure val TARGETS: Set[Tool] = Set(LongTarget, OtherTargets)

  // fraktor-added: everything that one shard runs.
  pure val TOOLS: Set[Tool] =
    Set(Draft, Readiness, Crates, Domains, Shards, SynTests).union(TARGETS)

  // fraktor-added: the shards of the model.
  pure val SHARDS: Set[int] = Set(1, 2)

  // fraktor-added: the steps that ran, whichever shard ran them.
  pure def ranIn(receipts: int -> Set[Tool]): Set[Tool] =
    receipts.keys().map(shard => receipts.get(shard)).flatten()

  // fraktor-added: the matrix may count as skipped only when the diff did not select it. Otherwise
  // every step ran on a shard, every shard of the plan answered, and the gate agrees.
  pure def acceptedIsWhole(c: Contract): bool = c.verdict == Accepted implies or {
    not(c.results.required) and c.results.matrix == Skipped,
    and {
      ranIn(c.receipts) == TOOLS,
      SHARDS.filter(shard => shard <= c.count).subseteq(c.receipts.keys()),
      c.results.matrix == Success,
      c.results.gate == Success,
    },
  }

  // fraktor-added: a run in which everything went well is not refused.
  pure def wholeIsAccepted(c: Contract): bool = and {
    c.verdict != Waiting,
    c.owners.keys() == TOOLS,
    ranIn(c.receipts) == TOOLS,
    c.receipts.keys() == SHARDS.filter(shard => shard <= c.count),
    c.results.matrix == Success,
    c.results.gate == Success,
  } implies c.verdict == Accepted

  // fraktor-added: both directions.
  pure def contractHolds(c: Contract): bool = and { acceptedIsWhole(c), wholeIsAccepted(c) }
}

module check_tools_receipts_boundary {
  import check_tools_receipts_rules.*

  // fraktor-added: a plan for two shards, each with steps and with test targets of its own.
  pure val DIVIDED: Tool -> int = Map(
    Crates -> 1, LongTarget -> 1, Draft -> 2, Readiness -> 2, Domains -> 2, Shards -> 2,
    SynTests -> 2, OtherTargets -> 2
  )

  // fraktor-added: every step on one shard. It is also a plan for two, whose second shard has
  // nothing to do but the check of the replays.
  pure val TOGETHER: Tool -> int = TOOLS.mapBy(tool => 1)

  // fraktor-added: no shard has `Domains`.
  pure val WITHOUT_DOMAINS: Tool -> int = TOOLS.exclude(Set(Domains)).mapBy(tool => DIVIDED.get(tool))

  // fraktor-added: the plans of the model, right and wrong ones.
  pure val OWNERS: Set[Tool -> int] = Set(
    DIVIDED, TOGETHER, WITHOUT_DOMAINS, DIVIDED.set(Domains, 3), DIVIDED.set(Readiness, 0),
    DIVIDED.set(OtherTargets, 3)
  )

  // fraktor-added: the results of a run in which every job succeeded.
  pure val GREEN: Results = { required: true, matrix: Success, gate: Success }

  // fraktor-added: one record, whose contract holds the run.
  type State = { seen: Contract }

  // fraktor-added: the call that a replay makes, with its arguments.
  type Action =
    | Init
    | Plan({ count: int, owners: Tool -> int })
    | RunShard({ shard: int, failed: Set[Tool], left: Set[Tool] })
    | Judge({ results: Results })
    | MutantGateUnread
    | MutantOwnersUnread
    | MutantTargetUnseen

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the call for the replay.
  var lastAction: Action

  // fraktor-added: a run with this plan, before a shard ended.
  pure def planned(count: int, owners: Tool -> int): State =
    { seen: { count: count, owners: owners, receipts: Map(), results: GREEN, verdict: Waiting } }

  // fraktor-added: the steps that the plan gives to one shard.
  pure def stepsOf(owners: Tool -> int, shard: int): Set[Tool] =
    owners.keys().filter(tool => owners.get(tool) == shard)

  // fraktor-added: the plan names one shard of the matrix for every step.
  pure def isPlan(c: Contract): bool = and {
    c.owners.keys() == TOOLS,
    c.owners.keys().forall(tool => 1 <= c.owners.get(tool) and c.owners.get(tool) <= c.count),
  }

  // fraktor-added: `--receipt`: a shard with a failed step leaves none, and neither does one that
  // left out a test target. Without a shard for each step it does not know its own steps, so it
  // leaves none either.
  pure def receiptsAfter(
    c: Contract, shard: int, failed: Set[Tool], left: Set[Tool]
  ): int -> Set[Tool] = {
    val steps = stepsOf(c.owners, shard)
    val others = c.receipts.keys().exclude(Set(shard)).mapBy(other => c.receipts.get(other))
    if (c.owners.keys() == TOOLS and steps.intersect(failed.union(left)) == Set())
      others.put(shard, steps)
    else others
  }

  // fraktor-added: the result of `check-tools` as a whole. A matrix that ended well while its gate
  // did not has lost a shard, which is a failure and never a skipped job.
  pure def joinedOf(results: Results): Outcome =
    if (results.matrix == Success and results.gate != Success) Failure else results.matrix

  // fraktor-added: `--needs`. It reads the receipts whenever `check-tools` had to run or did run.
  pure def verdictOf(c: Contract, results: Results): Verdict = {
    val joined = joinedOf(results)
    val received = and {
      isPlan(c),
      SHARDS.forall(shard => shard <= c.count implies
        shard.in(c.receipts.keys()) and c.receipts.get(shard) == stepsOf(c.owners, shard)),
    }
    if (joined == Success and received) Accepted
    else if (joined == Skipped and not(results.required)) Accepted
    else Refused
  }

  // fraktor-added: starts with a plan for two shards.
  action init: bool = all { state' = planned(2, DIVIDED), lastAction' = Init }

  // fraktor-added: `matrix-plan` starts a run.
  action plan(count: int, owners: Tool -> int): bool = all {
    state' = planned(count, owners),
    lastAction' = Plan({ count: count, owners: owners }),
  }

  // fraktor-added: the steps of a shard end, those of `failed` badly. The step with the test targets
  // did not run those of `left`, whatever its result. Then the shard records its receipt.
  action runShard(shard: int, failed: Set[Tool], left: Set[Tool]): bool = all {
    shard <= state.seen.count,
    state' = {
      seen: {
        ...state.seen, receipts: receiptsAfter(state.seen, shard, failed, left),
        results: GREEN, verdict: Waiting,
      },
    },
    lastAction' = RunShard({ shard: shard, failed: failed, left: left }),
  }

  // fraktor-added: `check` reads the results and the receipts.
  action judge(results: Results): bool = all {
    state' = {
      seen: { ...state.seen, results: results, verdict: verdictOf(state.seen, results) },
    },
    lastAction' = Judge({ results: results }),
  }

  // fraktor-added: any plan, any shard with at most one failed step and at most one target left out,
  // and any results.
  action step: bool = {
    nondet count = SHARDS.oneOf()
    nondet owners = OWNERS.oneOf()
    nondet shard = SHARDS.oneOf()
    nondet failed = TOOLS.map(tool => Set(tool)).union(Set(Set())).oneOf()
    nondet left = TARGETS.map(tool => Set(tool)).union(Set(Set())).oneOf()
    nondet required = Set(true, false).oneOf()
    nondet matrix = Set(Success, Failure, Cancelled, Skipped).oneOf()
    nondet gate = Set(Success, Failure, Cancelled, Skipped).oneOf()
    any {
      all { state.seen.verdict != Waiting, plan(count, owners) },
      runShard(shard, failed, left),
      judge({ required: required, matrix: matrix, gate: gate }),
      judge(GREEN),
    }
  }

  // fraktor-added: negative control, a `check` that reads the matrix without its gate.
  action mutantGateUnread(results: Results): bool = all {
    state' = {
      seen: {
        ...state.seen, results: results,
        verdict: verdictOf(state.seen, { ...results, gate: Success }),
      },
    },
    lastAction' = MutantGateUnread,
  }

  // fraktor-added: negative control, a `check` that asks only for one receipt of each shard.
  action mutantOwnersUnread: bool = all {
    state' = {
      seen: {
        ...state.seen,
        verdict: if (state.seen.receipts.keys().size() == state.seen.count) Accepted else Refused,
      },
    },
    lastAction' = MutantOwnersUnread,
  }

  // fraktor-added: negative control, a shard whose receipt repeats the plan instead of what it ran.
  action mutantTargetUnseen(part: Tool): bool = all {
    state' = {
      seen: {
        ...state.seen,
        receipts: state.seen.receipts.keys().mapBy(shard =>
          state.seen.receipts.get(shard).exclude(Set(part))),
        verdict: verdictOf(state.seen, state.seen.results),
      },
    },
    lastAction' = MutantTargetUnseen,
  }

  // fraktor-added: a required step never stays out of an accepted run.
  val noStepIsLost: bool =
    state.seen.verdict == Accepted and state.seen.results.required
      implies TOOLS.subseteq(ranIn(state.seen.receipts))

  // fraktor-added: the contract at every step.
  val invariant: bool = and { noStepIsLost, contractHolds(state.seen) }

  // fraktor-added: each number of shards, one of them without a step of its own.
  run everyShardAnswersTest = init
    .then(runShard(1, Set(), Set()))
    .then(runShard(2, Set(), Set()))
    .then(judge(GREEN)).expect(state.seen.verdict == Accepted and invariant)
    .then(plan(1, TOGETHER))
    .then(runShard(1, Set(), Set()))
    .then(judge(GREEN)).expect(state.seen.verdict == Accepted and invariant)
    .then(plan(2, TOGETHER))
    .then(runShard(1, Set(), Set()))
    .then(judge(GREEN)).expect(state.seen.verdict == Refused and invariant)
    .then(runShard(2, Set(), Set()))
    .then(judge(GREEN)).expect(state.seen.verdict == Accepted and invariant)

  // fraktor-added: a failed step leaves its shard without a receipt, until the shard runs again.
  run failedStepLeavesNoReceiptTest = init
    .then(runShard(1, Set(), Set()))
    .then(runShard(2, Set(SynTests), Set())).expect(state.seen.receipts.keys() == Set(1))
    .then(judge(GREEN)).expect(state.seen.verdict == Refused and invariant)
    .then(runShard(2, Set(Crates), Set())).expect(state.seen.receipts.keys() == SHARDS)
    .then(judge(GREEN)).expect(state.seen.verdict == Accepted and invariant)

  // fraktor-added: a step that ended well without one of its test targets leaves no receipt, until
  // the shard runs again. The targets of the other shard do not count.
  run targetLeftOutTest = init
    .then(runShard(1, Set(), Set(OtherTargets))).expect(state.seen.receipts.keys() == Set(1))
    .then(runShard(2, Set(), Set(OtherTargets))).expect(state.seen.receipts.keys() == Set(1))
    .then(judge(GREEN)).expect(state.seen.verdict == Refused and invariant)
    .then(runShard(2, Set(), Set()))
    .then(judge(GREEN)).expect(state.seen.verdict == Accepted and invariant)
    .then(runShard(1, Set(), Set(LongTarget))).expect(state.seen.receipts.keys() == Set(2))
    .then(judge(GREEN)).expect(state.seen.verdict == Refused and invariant)

  // fraktor-added: a test target on a shard that the matrix does not have runs nowhere either.
  run targetWithoutShardTest = init
    .then(plan(2, DIVIDED.set(OtherTargets, 3)))
    .then(runShard(1, Set(), Set()))
    .then(runShard(2, Set(), Set())).expect(state.seen.receipts.keys() == SHARDS)
    .then(judge(GREEN)).expect(state.seen.verdict == Refused and invariant)

  // fraktor-added: a step on a shard that the matrix does not have runs nowhere.
  run stepWithoutShardTest = init
    .then(plan(2, DIVIDED.set(Domains, 3)))
    .then(runShard(1, Set(), Set()))
    .then(runShard(2, Set(), Set())).expect(state.seen.receipts.keys() == SHARDS)
    .then(judge(GREEN)).expect(state.seen.verdict == Refused and invariant)

  // fraktor-added: a plan that does not name a step stops every shard.
  run unnamedStepTest = init
    .then(plan(2, WITHOUT_DOMAINS))
    .then(runShard(1, Set(), Set())).expect(state.seen.receipts.keys() == Set())
    .then(judge(GREEN)).expect(state.seen.verdict == Refused and invariant)

  // fraktor-added: the matrix counts only with its gate, also when the diff did not select it.
  run gateDisagreesTest = init
    .then(runShard(1, Set(), Set()))
    .then(runShard(2, Set(), Set()))
    .then(judge({ ...GREEN, gate: Failure })).expect(state.seen.verdict == Refused and invariant)
    .then(judge({ ...GREEN, required: false, gate: Skipped }))
    .expect(state.seen.verdict == Refused and invariant)

  // fraktor-added: only a diff that does not select the job lets it stay out.
  run skippedJobTest = init
    .then(judge({ required: false, matrix: Skipped, gate: Skipped }))
    .expect(state.seen.verdict == Accepted and invariant)
    .then(judge({ required: true, matrix: Skipped, gate: Skipped }))
    .expect(state.seen.verdict == Refused and invariant)
    .then(judge({ required: false, matrix: Failure, gate: Skipped }))
    .expect(state.seen.verdict == Refused and invariant)

  // fraktor-added: the first negative control breaks the contract.
  run mutantGateUnreadTest = init
    .then(runShard(1, Set(), Set()))
    .then(runShard(2, Set(), Set()))
    .then(mutantGateUnread({ ...GREEN, gate: Failure })).expect(not(invariant))

  // fraktor-added: the second negative control breaks the contract.
  run mutantOwnersUnreadTest = init
    .then(plan(2, DIVIDED.set(Domains, 3)))
    .then(runShard(1, Set(), Set()))
    .then(runShard(2, Set(), Set()))
    .then(mutantOwnersUnread).expect(not(invariant))

  // fraktor-added: the third negative control breaks the contract.
  run mutantTargetUnseenTest = init
    .then(runShard(1, Set(), Set()))
    .then(runShard(2, Set(), Set()))
    .then(mutantTargetUnseen(OtherTargets)).expect(not(invariant))
}
