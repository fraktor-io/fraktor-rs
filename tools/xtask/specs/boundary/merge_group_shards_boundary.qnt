// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// The number of `merge-group-tests` shards, and how their results reach Fraktor CI Gate.
//
// `pr-ci-jobs` reads the repository variable `MERGE_GROUP_TEST_SHARDS`, refuses every value but 2,
// 4, 8 and 16, and gives the matrix of `merge-group-tests` its shards. `merge-group-tests-gate`
// turns the results of the whole matrix into one, and Fraktor CI Gate lets the merge group pass on
// that result only. What each shard builds is `merge_group_split.qnt`.
//
// Pekko: no counterpart.
module merge_group_shards_rules {
  // fraktor-added: the numbers of shards that the variable may give.
  pure val COUNTS: Set[int] = Set(2, 4, 8, 16)

  // fraktor-added: the number without a variable.
  pure val DEFAULT_COUNT: int = 4

  // fraktor-added: every shard that there can be.
  pure val SHARDS: Set[int] = 1.to(16)

  // fraktor-added: the variable: not set or empty, a number in plain digits, or any other text.
  type Setting = Unset | Digits(int) | Text(str)

  // fraktor-added: how a job ended. `Waiting` stands for not yet, or never when it does not exist.
  type Outcome = Waiting | Success | Failure | Cancelled | Skipped

  // fraktor-added: what `pr-ci-jobs` answers: the number of shards and the matrix.
  type Plan = Unplanned | Refused | Planned({ count: int, matrix: Set[int] })

  // fraktor-added: what Fraktor CI Gate says of a merge group whose other jobs all succeeded.
  type Verdict = Undecided | Passed | Failed

  // fraktor-added: one merge group.
  type Contract = {
    setting: Setting, plan: Plan, ended: int -> Outcome, gate: Outcome, verdict: Verdict,
  }

  // fraktor-added: the shards of a split into `count`.
  pure def shardsOf(count: int): Set[int] = SHARDS.filter(shard => shard <= count)

  // fraktor-added: the plan of a value. A value that is not allowed is refused, and never becomes
  // the default or a number near it.
  pure def planOf(setting: Setting): Plan =
    match setting {
      | Unset => Planned({ count: DEFAULT_COUNT, matrix: shardsOf(DEFAULT_COUNT) })
      | Digits(count) =>
        if (count.in(COUNTS)) Planned({ count: count, matrix: shardsOf(count) }) else Refused
      | Text(other) => Refused
    }

  // fraktor-added: every shard of the plan of this value ran and succeeded.
  pure def everyShardPassed(c: Contract): bool = and {
    c.plan == planOf(c.setting),
    match c.plan {
      | Planned(plan) => SHARDS.forall(shard =>
        shard <= plan.count implies c.ended.get(shard) == Success)
      | Refused => false
      | Unplanned => false
    },
  }

  // fraktor-added: a merge group passes exactly when every shard passed, and a refused value starts
  // no shard.
  pure def contractHolds(c: Contract): bool = and {
    c.verdict == Passed implies everyShardPassed(c),
    c.verdict == Failed implies not(everyShardPassed(c)),
    c.plan != Unplanned implies (c.plan == Refused iff planOf(c.setting) == Refused),
    c.plan == Refused implies SHARDS.forall(shard => c.ended.get(shard) == Waiting),
  }
}

module merge_group_shards_boundary {
  import merge_group_shards_rules.*

  // fraktor-added: values that an owner may set, or mistype.
  pure val SETTINGS: Set[Setting] = Set(
    Unset, Digits(2), Digits(4), Digits(8), Digits(16),
    Digits(-4), Digits(0), Digits(1), Digits(3), Digits(5), Digits(12), Digits(32),
    Text("04"), Text(" 4"), Text("4 "), Text("+4"), Text("4.0"), Text("four"), Text("2|4"),
    Text("*"), Text("[1,2]")
  )

  // fraktor-added: no shard ended.
  pure val NONE_ENDED: int -> Outcome = SHARDS.mapBy(shard => Waiting)

  // fraktor-added: one record, whose contract holds the merge group.
  type State = { group: Contract }

  // fraktor-added: the step that a replay plays, with its arguments.
  type Action =
    | Init
    | ReadVariable({ setting: Setting })
    | LoseShard({ shard: int })
    | RunShards({ shard: int, outcome: Outcome })
    | JoinShards
    | Judge
    | MutantAnyNumber
    | MutantLostShardPasses
    | MutantFailedShardPasses

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // fraktor-added: before a merge group.
  pure val initial: State = {
    group: {
      setting: Unset, plan: Unplanned, ended: NONE_ENDED, gate: Waiting, verdict: Undecided,
    },
  }

  // fraktor-added: the matrix that `merge-group-tests` gets, empty without one.
  pure def matrixOf(plan: Plan): Set[int] =
    match plan {
      | Planned(planned) => planned.matrix
      | Refused => Set()
      | Unplanned => Set()
    }

  // fraktor-added: the matrix names the shards of the number that came with it.
  pure def matrixIsWhole(plan: Plan): bool =
    match plan {
      | Planned(planned) => planned.matrix == shardsOf(planned.count)
      | Refused => false
      | Unplanned => false
    }

  // fraktor-added: the one result that GitHub gives a matrix. It knows the shards that ran, and not
  // those that are absent.
  pure def resultOf(c: Contract): Outcome = {
    val outcomes = matrixOf(c.plan).map(shard => c.ended.get(shard))
    if (outcomes == Set()) Skipped
    else if (Failure.in(outcomes)) Failure
    else if (Cancelled.in(outcomes)) Cancelled
    else if (outcomes == Set(Success)) Success
    else Skipped
  }

  // fraktor-added: `merge-group-tests-gate`. Its condition skips it when a shard did not succeed,
  // and its step fails on a matrix that is not whole.
  pure def gateOf(c: Contract): Outcome =
    if (resultOf(c) != Success) Skipped
    else if (matrixIsWhole(c.plan)) Success
    else Failure

  // fraktor-added: the tests of the merge group have ended.
  pure def hasEnded(c: Contract): bool =
    c.plan == Refused or matrixOf(c.plan).exists(shard => c.ended.get(shard) != Waiting)

  // fraktor-added: starts at `initial`.
  action init: bool = all { state' = initial, lastAction' = Init }

  // fraktor-added: a merge group starts, and `pr-ci-jobs` reads the variable. The next group comes
  // after the last one was judged, or when its value was refused.
  action readVariable(setting: Setting): bool = all {
    state.group.plan == Unplanned or state.group.plan == Refused or state.group.verdict != Undecided,
    state' = {
      group: {
        setting: setting, plan: planOf(setting), ended: NONE_ENDED, gate: Waiting, verdict: Undecided,
      },
    },
    lastAction' = ReadVariable({ setting: setting }),
  }

  // fraktor-added: a list of shards that is not that of the number reaches the matrix, as after a
  // wrong edit of the workflow.
  action loseShard(shard: int): bool = all {
    matrixIsWhole(state.group.plan),
    not(hasEnded(state.group)),
    shard.in(matrixOf(state.group.plan)),
    state' = {
      group: {
        ...state.group,
        plan: match state.group.plan {
          | Planned(planned) =>
            Planned({ ...planned, matrix: planned.matrix.exclude(Set(shard)) })
          | Refused => Refused
          | Unplanned => Unplanned
        },
      },
    },
    lastAction' = LoseShard({ shard: shard }),
  }

  // fraktor-added: every shard of the matrix ends: `shard` as `outcome`, the others well.
  action runShards(shard: int, outcome: Outcome): bool = all {
    not(hasEnded(state.group)),
    shard.in(matrixOf(state.group.plan)),
    state' = {
      group: {
        ...state.group,
        ended: SHARDS.mapBy(each =>
          if (not(each.in(matrixOf(state.group.plan)))) Waiting
          else if (each == shard) outcome
          else Success),
      },
    },
    lastAction' = RunShards({ shard: shard, outcome: outcome }),
  }

  // fraktor-added: `merge-group-tests-gate`.
  action joinShards: bool = all {
    hasEnded(state.group),
    state.group.gate == Waiting,
    state' = { group: { ...state.group, gate: gateOf(state.group) } },
    lastAction' = JoinShards,
  }

  // fraktor-added: Fraktor CI Gate reads the output of the gate job, which is empty when that did
  // not succeed.
  action judge: bool = all {
    state.group.gate != Waiting,
    state.group.verdict == Undecided,
    state' = {
      group: { ...state.group, verdict: if (state.group.gate == Success) Passed else Failed },
    },
    lastAction' = Judge,
  }

  // fraktor-added: every value, every shard and every way to end.
  action step: bool = {
    nondet setting = SETTINGS.oneOf()
    nondet shard = SHARDS.oneOf()
    nondet outcome = Set(Success, Failure, Cancelled, Skipped).oneOf()
    any {
      readVariable(setting),
      loseShard(shard),
      runShards(shard, outcome),
      joinShards,
      judge,
    }
  }

  // fraktor-added: negative control, a plan that takes any number.
  action mutantAnyNumber: bool = all {
    state.group.plan == Unplanned,
    state' = {
      group: {
        ...state.group, setting: Digits(3), plan: Planned({ count: 3, matrix: shardsOf(3) }),
      },
    },
    lastAction' = MutantAnyNumber,
  }

  // fraktor-added: negative control, a gate that believes the result of the matrix alone.
  action mutantLostShardPasses: bool = all {
    resultOf(state.group) == Success,
    not(matrixIsWhole(state.group.plan)),
    state' = { group: { ...state.group, gate: Success, verdict: Passed } },
    lastAction' = MutantLostShardPasses,
  }

  // fraktor-added: negative control, a gate that runs whatever the shards returned.
  action mutantFailedShardPasses: bool = all {
    hasEnded(state.group),
    resultOf(state.group) != Success,
    state' = { group: { ...state.group, gate: Success, verdict: Passed } },
    lastAction' = MutantFailedShardPasses,
  }

  // fraktor-added: the contract at every step.
  val invariant: bool = contractHolds(state.group)

  // fraktor-added: without a variable there are four shards, and all of them count.
  run fourShardsByDefaultTest = init
    .then(readVariable(Unset))
    .expect(state.group.plan == Planned({ count: 4, matrix: Set(1, 2, 3, 4) }) and invariant)
    .then(runShards(1, Success))
    .then(joinShards).expect(state.group.gate == Success and invariant)
    .then(judge).expect(state.group.verdict == Passed and invariant)

  // fraktor-added: each allowed value takes effect with the next merge group.
  run everyAllowedNumberTest = init
    .then(readVariable(Digits(2))).then(runShards(2, Success)).then(joinShards)
    .then(judge).expect(state.group.verdict == Passed and invariant)
    .then(readVariable(Digits(4))).then(runShards(4, Success)).then(joinShards)
    .then(judge).expect(state.group.verdict == Passed and invariant)
    .then(readVariable(Digits(8))).then(runShards(8, Success)).then(joinShards)
    .then(judge).expect(state.group.verdict == Passed and invariant)
    .then(readVariable(Digits(16))).then(runShards(16, Success)).then(joinShards)
    .then(judge).expect(state.group.verdict == Passed and invariant)

  // fraktor-added: every other value stops the merge group before a shard starts.
  run otherValuesAreRefusedTest = init
    .then(readVariable(Digits(3))).expect(state.group.plan == Refused and invariant)
    .then(joinShards).expect(state.group.gate == Skipped and invariant)
    .then(judge).expect(state.group.verdict == Failed and invariant)
    .then(readVariable(Digits(-4))).expect(state.group.plan == Refused and invariant)
    .then(readVariable(Digits(0))).expect(state.group.plan == Refused and invariant)
    .then(readVariable(Digits(1))).expect(state.group.plan == Refused and invariant)
    .then(readVariable(Digits(5))).expect(state.group.plan == Refused and invariant)
    .then(readVariable(Digits(12))).expect(state.group.plan == Refused and invariant)
    .then(readVariable(Digits(32))).expect(state.group.plan == Refused and invariant)
    .then(readVariable(Text("04"))).expect(state.group.plan == Refused and invariant)
    .then(readVariable(Text(" 4"))).expect(state.group.plan == Refused and invariant)
    .then(readVariable(Text("4 "))).expect(state.group.plan == Refused and invariant)
    .then(readVariable(Text("+4"))).expect(state.group.plan == Refused and invariant)
    .then(readVariable(Text("4.0"))).expect(state.group.plan == Refused and invariant)
    .then(readVariable(Text("four"))).expect(state.group.plan == Refused and invariant)
    .then(readVariable(Text("2|4"))).expect(state.group.plan == Refused and invariant)
    .then(readVariable(Text("*"))).expect(state.group.plan == Refused and invariant)
    .then(readVariable(Text("[1,2]"))).expect(state.group.plan == Refused and invariant)
    .then(readVariable(Digits(2))).expect(state.group.plan != Refused and invariant)

  // fraktor-added: one shard that does not succeed is enough, whichever it is and however it ends.
  run oneBadShardFailsTheGroupTest = init
    .then(readVariable(Unset)).then(runShards(3, Failure))
    .then(joinShards).expect(state.group.gate == Skipped and invariant)
    .then(judge).expect(state.group.verdict == Failed and invariant)
    .then(readVariable(Unset)).then(runShards(4, Cancelled)).then(joinShards)
    .then(judge).expect(state.group.verdict == Failed and invariant)
    .then(readVariable(Unset)).then(runShards(4, Skipped)).then(joinShards)
    .then(judge).expect(state.group.verdict == Failed and invariant)
    .then(readVariable(Digits(2))).then(runShards(1, Failure)).then(joinShards)
    .then(judge).expect(state.group.verdict == Failed and invariant)
    .then(readVariable(Digits(16))).then(runShards(16, Failure)).then(joinShards)
    .then(judge).expect(state.group.verdict == Failed and invariant)

  // fraktor-added: a matrix without one of its shards ends well, and the merge group still fails.
  run lostShardFailsTheGroupTest = init
    .then(readVariable(Unset)).then(loseShard(4)).then(runShards(1, Success))
    .then(joinShards).expect(resultOf(state.group) == Success and state.group.gate == Failure)
    .then(judge).expect(state.group.verdict == Failed and invariant)
    .then(readVariable(Unset)).then(loseShard(3)).then(runShards(4, Success)).then(joinShards)
    .then(judge).expect(state.group.verdict == Failed and invariant)
    .then(readVariable(Digits(8))).then(loseShard(5)).then(runShards(8, Success)).then(joinShards)
    .then(judge).expect(state.group.verdict == Failed and invariant)

  // fraktor-added: the first negative control breaks the contract.
  run mutantAnyNumberTest = init.then(mutantAnyNumber).expect(not(invariant))

  // fraktor-added: the second negative control breaks the contract.
  run mutantLostShardPassesTest = init
    .then(readVariable(Unset)).then(loseShard(4)).then(runShards(1, Success))
    .then(mutantLostShardPasses).expect(not(invariant))

  // fraktor-added: the third negative control breaks the contract.
  run mutantFailedShardPassesTest = init
    .then(readVariable(Unset)).then(runShards(4, Failure))
    .then(mutantFailedShardPasses).expect(not(invariant))
}
