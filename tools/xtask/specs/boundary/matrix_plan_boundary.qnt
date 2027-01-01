// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// How many shards a test matrix of `ci.yml` gets, which shard runs each part of the work, and how
// the results of the shards reach the jobs behind them.
//
// The job `matrix-plan` reads the repository variable of the matrix. It refuses every value but 1,
// 2, 4, 8 and 16. Without a variable the weights of the parts give the number, and a Ready pull
// request never takes more than its share of the runners. The parts go to the shards one after the
// other. The gate turns the results of the shards into the one result that later jobs read. It is
// the job `<matrix>-gate`, or for `check-tests-workspace` the first check of `check-tests`.
//
// Pekko: no counterpart.
module matrix_plan_rules {
  // fraktor-added: the numbers of shards that a variable may give.
  pure val SIZES: Set[int] = Set(1, 2, 4, 8, 16)

  // fraktor-added: every shard that there can be.
  pure val SHARDS: Set[int] = 1.to(16)

  // fraktor-added: the places of the parts of the work.
  pure val PARTS: Set[int] = 0.to(8)

  // fraktor-added: the runners that all pull requests share.
  pure val RUNNERS: int = 38

  // fraktor-added: the pull requests that may be Ready at once.
  pure val READY: int = 4

  // fraktor-added: the seconds of work for one shard.
  pure val BUDGET: int = 540

  // fraktor-added: the variable: not set or empty, a number in plain digits, or any other text.
  type Setting = Unset | Digits(int) | Text(str)

  // fraktor-added: how a job ended. `Waiting` stands for not yet, or never when it does not exist.
  type Outcome = Waiting | Success | Failure | Cancelled | Skipped

  // fraktor-added: what `matrix-plan` answers: the number of shards and the matrix.
  type Plan = Unplanned | Refused | Planned({ count: int, matrix: Set[int] })

  // fraktor-added: one run of one matrix. `weights` has the seconds of each part, and `owners` its
  // shard, or 0 before it has one.
  type Contract = {
    weights: List[int], setting: Setting, plan: Plan, owners: int -> int, ended: int -> Outcome,
    gate: Outcome,
  }

  // fraktor-added: the shards of a matrix of `count`.
  pure def shardsOf(count: int): Set[int] = SHARDS.filter(shard => shard <= count)

  // fraktor-added: the shards that the work can use: the sum divided by the share, rounded up. No
  // shard ends before the heaviest part, so a smaller budget would only add shards that wait. `room`
  // is what so many shards take. Adding it up avoids a division by a chosen weight, which is slow in
  // `quint verify`. No part is above the share, so there are never more shards than parts.
  pure def neededOf(weights: List[int]): int = {
    val sum = weights.foldl(0, (left, weight) => left + weight)
    val share = weights.foldl(BUDGET, (most, weight) => if (weight > most) weight else most)
    PARTS.fold({ count: 0, room: 0 }, (shards, _) =>
      if (shards.room < sum) { count: shards.count + 1, room: shards.room + share } else shards).count
  }

  // fraktor-added: the number of shards without a variable: the smallest size that is enough, and
  // never more than each Ready pull request has when they share the runners evenly.
  pure def automaticOf(weights: List[int]): int = {
    val needed = neededOf(weights)
    if (needed <= 1) 1 else if (needed <= 2) 2 else if (needed <= 4) 4 else 8
  }

  // fraktor-added: a value that is not allowed is refused, and never becomes the automatic number
  // or a number near it. A value that is allowed is not clamped.
  pure def planOf(setting: Setting, weights: List[int]): Plan =
    match setting {
      | Unset => {
        val count = automaticOf(weights)
        Planned({ count: count, matrix: shardsOf(count) })
      }
      | Digits(count) =>
        if (count.in(SIZES)) Planned({ count: count, matrix: shardsOf(count) }) else Refused
      | Text(other) => Refused
    }

  // fraktor-added: the number of shards, 0 without a matrix.
  pure def countOf(plan: Plan): int =
    match plan {
      | Planned(planned) => planned.count
      | Refused => 0
      | Unplanned => 0
    }

  // fraktor-added: the weight of a part, 0 for a place without one.
  pure def weightOf(c: Contract, part: int): int =
    if (part < c.weights.length()) c.weights[part] else 0

  // fraktor-added: the weight that a shard has so far.
  pure def loadOf(c: Contract, shard: int): int =
    PARTS.fold(0, (sum, part) => if (c.owners.get(part) == shard) sum + weightOf(c, part) else sum)

  // fraktor-added: every part has a shard.
  pure def isAssigned(c: Contract): bool = and {
    countOf(c.plan) != 0,
    PARTS.forall(part => part < c.weights.length() implies c.owners.get(part) != 0),
  }

  // fraktor-added: without a variable no shard more than the work needs.
  pure def automaticIsLeast(c: Contract): bool = and {
    countOf(c.plan) != 0,
    c.setting == Unset,
  } implies countOf(c.plan) == 1 or countOf(c.plan) / 2 < neededOf(c.weights)

  // fraktor-added: without a variable, as many Ready pull requests as there may be have a runner for
  // each shard at the same time. Only that keeps a matrix below what its work needs.
  pure def automaticLeavesRunners(c: Contract): bool = and {
    countOf(c.plan) != 0,
    c.setting == Unset,
  } implies and {
    countOf(c.plan) * READY <= RUNNERS,
    countOf(c.plan) >= neededOf(c.weights) or countOf(c.plan) * 2 * READY > RUNNERS,
  }

  // fraktor-added: a part goes to a shard of the matrix, and a place without a part to none.
  pure def everyItemHasOneShard(c: Contract): bool = PARTS.forall(part => and {
    0 <= c.owners.get(part) and c.owners.get(part) <= countOf(c.plan),
    part >= c.weights.length() implies c.owners.get(part) == 0,
  })

  // fraktor-added: one shard has at most one part more than another: without its lightest part no
  // shard has more work than any other.
  pure def shardsAreBalanced(c: Contract): bool = {
    val count = countOf(c.plan)
    PARTS.forall(part => SHARDS.forall(shard => {
      val owner = c.owners.get(part)
      owner != 0 and shard <= count implies
        loadOf(c, owner) - weightOf(c, part) <= loadOf(c, shard)
    }))
  }

  // fraktor-added: every shard of the plan of this value ran and succeeded.
  pure def everyShardPassed(c: Contract): bool = and {
    c.plan == planOf(c.setting, c.weights),
    c.plan != Refused,
    SHARDS.forall(shard => shard <= countOf(c.plan) implies c.ended.get(shard) == Success),
  }

  // fraktor-added: the gate succeeds exactly when every shard passed, and a refused value starts no
  // shard.
  pure def contractHolds(c: Contract): bool = and {
    automaticIsLeast(c),
    automaticLeavesRunners(c),
    everyItemHasOneShard(c),
    shardsAreBalanced(c),
    c.gate == Success implies everyShardPassed(c),
    c.gate == Failure or c.gate == Skipped implies not(everyShardPassed(c)),
    c.plan != Unplanned implies (c.plan == Refused iff planOf(c.setting, c.weights) == Refused),
    c.plan == Refused implies SHARDS.forall(shard => c.ended.get(shard) == Waiting),
  }
}

module matrix_plan_boundary {
  import matrix_plan_rules.*

  // fraktor-added: every allowed value, and some of each kind that an owner may mistype. A plan
  // refuses all of the latter in the same way, and `otherValuesAreRefusedTest` has more of them.
  pure val SETTINGS: Set[Setting] = Set(
    Unset, Digits(1), Digits(2), Digits(4), Digits(8), Digits(16),
    Digits(-4), Digits(0), Digits(3), Digits(32), Text("04"), Text("four")
  )

  // fraktor-added: work of different sizes: none, parts without a weight, one part of exactly the
  // budget, a part above it, sums at and just above a number of shards, uneven parts, and more than
  // eight shards could take.
  pure val WORKS: Set[List[int]] = Set(
    [], [0, 0], [540], [5000, 1], [270, 270], [270, 271], [540, 540, 540], [540, 540, 540, 541],
    [264, 128, 123, 75, 65, 64, 48, 45, 42], [540, 540, 540, 540, 540, 540, 540, 540, 540]
  )

  // fraktor-added: no part has a shard.
  pure val NO_OWNERS: int -> int = PARTS.mapBy(part => 0)

  // fraktor-added: no shard ended.
  pure val NONE_ENDED: int -> Outcome = SHARDS.mapBy(shard => Waiting)

  // fraktor-added: one record, whose contract holds the run of a matrix.
  type State = { matrix: Contract }

  // fraktor-added: the step that a replay plays, with its arguments.
  type Action =
    | Init
    | PlanMatrix({ setting: Setting, weights: List[int] })
    | AssignPart({ part: int, shard: int })
    | LoseShard({ shard: int })
    | RunShards({ shard: int, outcome: Outcome })
    | JoinShards
    | MutantAnyNumber
    | MutantNoShare
    | MutantHeavyShard
    | MutantLostShardPasses
    | MutantFailedShardPasses

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // fraktor-added: before a run.
  pure val initial: State = {
    matrix: {
      weights: [], setting: Unset, plan: Unplanned, owners: NO_OWNERS, ended: NONE_ENDED,
      gate: Waiting,
    },
  }

  // fraktor-added: the shards that GitHub starts, none without a plan.
  pure def matrixOf(plan: Plan): Set[int] =
    match plan {
      | Planned(planned) => planned.matrix
      | Refused => Set()
      | Unplanned => Set()
    }

  // fraktor-added: the matrix names the shards of the number that came with it.
  pure def matrixIsWhole(plan: Plan): bool = countOf(plan) != 0 and matrixOf(plan) == shardsOf(countOf(plan))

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

  // fraktor-added: `<matrix>-gate`. Its condition skips it when a shard did not succeed, and its
  // step fails on a matrix that is not whole.
  pure def gateOf(c: Contract): Outcome =
    if (resultOf(c) != Success) Skipped
    else if (matrixIsWhole(c.plan)) Success
    else Failure

  // fraktor-added: no shard of the run can start any more.
  pure def hasEnded(c: Contract): bool =
    c.plan == Refused or matrixOf(c.plan).exists(shard => c.ended.get(shard) != Waiting)

  // fraktor-added: the first of the heaviest parts that have no shard. A rank orders by the weight,
  // and then by the place, because a place is below 9. A part that is not left has the rank -9, below
  // every other.
  pure def isNext(c: Contract, part: int): bool = {
    val ranks = PARTS.mapBy(each =>
      if (each < c.weights.length() and c.owners.get(each) == 0) 9 * weightOf(c, each) - each else -9)
    val rank = ranks.get(part)
    rank != -9 and PARTS.forall(other => ranks.get(other) <= rank)
  }

  // fraktor-added: the first shard with the smallest load. `loads` reads every owner and every weight
  // once, and has under 0 the parts without a shard. A rank orders by the load, and then by the shard,
  // because a shard is below 17.
  pure def isLightest(c: Contract, shard: int): bool = {
    val count = countOf(c.plan)
    val loads = PARTS.fold(0.to(16).mapBy(each => 0), (sums, part) => {
      val weight = weightOf(c, part)
      sums.setBy(c.owners.get(part), sum => sum + weight)
    })
    val rank = 17 * loads.get(shard) + shard
    shard <= count and
      SHARDS.forall(other => other <= count implies rank <= 17 * loads.get(other) + other)
  }

  // fraktor-added: starts at `initial`.
  action init: bool = all { state' = initial, lastAction' = Init }

  // fraktor-added: a run starts, and `matrix-plan` reads the variable. The next run comes after the
  // gate of the last one, or when its value was refused.
  action planMatrix(setting: Setting, weights: List[int]): bool = all {
    state.matrix.plan == Unplanned or state.matrix.plan == Refused or state.matrix.gate != Waiting,
    state' = {
      matrix: {
        weights: weights, setting: setting, plan: planOf(setting, weights), owners: NO_OWNERS,
        ended: NONE_ENDED, gate: Waiting,
      },
    },
    lastAction' = PlanMatrix({ setting: setting, weights: weights }),
  }

  // fraktor-added: the heaviest part that is left goes to the shard with the smallest load.
  action assignPart(part: int, shard: int): bool = all {
    countOf(state.matrix.plan) != 0,
    isNext(state.matrix, part),
    isLightest(state.matrix, shard),
    state' = {
      matrix: { ...state.matrix, owners: state.matrix.owners.set(part, shard) },
    },
    lastAction' = AssignPart({ part: part, shard: shard }),
  }

  // fraktor-added: a list of shards that is not that of the number reaches the matrix, as after a
  // wrong edit of the workflow.
  action loseShard(shard: int): bool = all {
    isAssigned(state.matrix),
    matrixIsWhole(state.matrix.plan),
    not(hasEnded(state.matrix)),
    shard.in(matrixOf(state.matrix.plan)),
    state' = {
      matrix: {
        ...state.matrix,
        plan: Planned({
          count: countOf(state.matrix.plan),
          matrix: matrixOf(state.matrix.plan).exclude(Set(shard)),
        }),
      },
    },
    lastAction' = LoseShard({ shard: shard }),
  }

  // fraktor-added: every shard of the matrix ends: `shard` as `outcome`, the others well. A shard
  // without a part ends well too.
  action runShards(shard: int, outcome: Outcome): bool = all {
    isAssigned(state.matrix),
    not(hasEnded(state.matrix)),
    shard.in(matrixOf(state.matrix.plan)),
    state' = {
      matrix: {
        ...state.matrix,
        ended: SHARDS.mapBy(each =>
          if (not(each.in(matrixOf(state.matrix.plan)))) Waiting
          else if (each == shard) outcome
          else Success),
      },
    },
    lastAction' = RunShards({ shard: shard, outcome: outcome }),
  }

  // fraktor-added: `<matrix>-gate`.
  action joinShards: bool = all {
    hasEnded(state.matrix) or (isAssigned(state.matrix) and matrixOf(state.matrix.plan) == Set()),
    state.matrix.gate == Waiting,
    state' = { matrix: { ...state.matrix, gate: gateOf(state.matrix) } },
    lastAction' = JoinShards,
  }

  // fraktor-added: every value, every work, every shard and every way to end. Each choice stands in
  // the one branch that uses it.
  action step: bool = any {
    {
      nondet setting = SETTINGS.oneOf()
      nondet weights = WORKS.oneOf()
      planMatrix(setting, weights)
    },
    {
      nondet part = PARTS.oneOf()
      nondet shard = SHARDS.oneOf()
      assignPart(part, shard)
    },
    {
      nondet shard = SHARDS.oneOf()
      loseShard(shard)
    },
    {
      nondet shard = SHARDS.oneOf()
      nondet outcome = Set(Success, Failure, Cancelled, Skipped).oneOf()
      runShards(shard, outcome)
    },
    joinShards,
  }

  // fraktor-added: negative control, a plan that takes any number.
  action mutantAnyNumber: bool = all {
    state.matrix.plan == Unplanned,
    state' = {
      matrix: {
        ...state.matrix, setting: Digits(3), plan: Planned({ count: 3, matrix: shardsOf(3) }),
      },
    },
    lastAction' = MutantAnyNumber,
  }

  // fraktor-added: negative control, a plan that takes the runners of the other pull requests.
  action mutantNoShare: bool = all {
    state.matrix.plan == Unplanned,
    state' = {
      matrix: {
        ...state.matrix,
        weights: [540, 540, 540, 540, 540, 540, 540, 540, 540],
        plan: Planned({ count: 16, matrix: shardsOf(16) }),
      },
    },
    lastAction' = MutantNoShare,
  }

  // fraktor-added: negative control, a part that goes to a shard that has work while another waits.
  action mutantHeavyShard(part: int, shard: int): bool = all {
    countOf(state.matrix.plan) != 0,
    isNext(state.matrix, part),
    weightOf(state.matrix, part) > 0,
    shard <= countOf(state.matrix.plan),
    loadOf(state.matrix, shard) > 0,
    not(isLightest(state.matrix, shard)),
    state' = { matrix: { ...state.matrix, owners: state.matrix.owners.set(part, shard) } },
    lastAction' = MutantHeavyShard,
  }

  // fraktor-added: negative control, a gate that believes the result of the matrix alone.
  action mutantLostShardPasses: bool = all {
    resultOf(state.matrix) == Success,
    not(matrixIsWhole(state.matrix.plan)),
    state' = { matrix: { ...state.matrix, gate: Success } },
    lastAction' = MutantLostShardPasses,
  }

  // fraktor-added: negative control, a gate that runs whatever the shards returned.
  action mutantFailedShardPasses: bool = all {
    hasEnded(state.matrix),
    resultOf(state.matrix) != Success,
    state' = { matrix: { ...state.matrix, gate: Success } },
    lastAction' = MutantFailedShardPasses,
  }

  // fraktor-added: the contract at every step.
  val invariant: bool = contractHolds(state.matrix)

  // fraktor-added: without a variable the weights give the number, from no work at all to more than
  // a pull request may take.
  run theWeightsGiveTheNumberTest = init
    .then(planMatrix(Unset, [])).expect(countOf(state.matrix.plan) == 1 and invariant)
    .then(runShards(1, Success)).then(joinShards)
    .expect(state.matrix.gate == Success and invariant)
    .then(planMatrix(Unset, [540])).expect(countOf(state.matrix.plan) == 1 and invariant)
    .then(assignPart(0, 1)).then(runShards(1, Success)).then(joinShards)
    .then(planMatrix(Unset, [5000, 1])).expect(countOf(state.matrix.plan) == 2 and invariant)
    .then(assignPart(0, 1)).then(assignPart(1, 2)).then(runShards(2, Success)).then(joinShards)
    .then(planMatrix(Unset, [270, 270])).expect(countOf(state.matrix.plan) == 1 and invariant)
    .then(assignPart(0, 1)).then(assignPart(1, 1)).then(runShards(1, Success)).then(joinShards)
    .then(planMatrix(Unset, [270, 271])).expect(countOf(state.matrix.plan) == 2 and invariant)
    .then(assignPart(1, 1)).then(assignPart(0, 2)).then(runShards(1, Success)).then(joinShards)
    .then(planMatrix(Unset, [540, 540, 540])).expect(countOf(state.matrix.plan) == 4 and invariant)
    .then(assignPart(0, 1)).then(assignPart(1, 2)).then(assignPart(2, 3))
    .then(runShards(4, Success)).then(joinShards)
    .expect(state.matrix.gate == Success and invariant)
    .then(planMatrix(Unset, [540, 540, 540, 540, 540, 540, 540, 540, 540]))
    .expect(countOf(state.matrix.plan) == 8 and invariant)

  // fraktor-added: the heaviest part first, each to the shard with the smallest load.
  run partsGoToTheLightestShardTest = init
    .then(planMatrix(Digits(4), [264, 128, 123, 75, 65, 64, 48, 45, 42]))
    .then(assignPart(0, 1)).then(assignPart(1, 2)).then(assignPart(2, 3)).then(assignPart(3, 4))
    .expect(not(isAssigned(state.matrix)) and invariant)
    .then(assignPart(4, 4)).then(assignPart(5, 3)).then(assignPart(6, 2)).then(assignPart(7, 4))
    .then(assignPart(8, 2))
    .expect(SHARDS.mapBy(shard => loadOf(state.matrix, shard)).get(4) == 185 and invariant)
    .then(runShards(1, Success)).then(joinShards)
    .expect(state.matrix.gate == Success and invariant)

  // fraktor-added: each allowed value takes effect with the next run, above the automatic number
  // too.
  run everyAllowedNumberTest = init
    .then(planMatrix(Digits(1), [0, 0])).then(assignPart(0, 1)).then(assignPart(1, 1))
    .then(runShards(1, Success)).then(joinShards)
    .expect(state.matrix.gate == Success and invariant)
    .then(planMatrix(Digits(2), [])).then(runShards(2, Success)).then(joinShards)
    .expect(state.matrix.gate == Success and invariant)
    .then(planMatrix(Digits(4), [])).then(runShards(4, Success)).then(joinShards)
    .expect(state.matrix.gate == Success and invariant)
    .then(planMatrix(Digits(8), [])).then(runShards(8, Success)).then(joinShards)
    .expect(state.matrix.gate == Success and invariant)
    .then(planMatrix(Digits(16), [540])).then(assignPart(0, 1)).then(runShards(16, Success))
    .then(joinShards).expect(state.matrix.gate == Success and invariant)

  // fraktor-added: every other value stops the run before a shard starts.
  run otherValuesAreRefusedTest = init
    .then(planMatrix(Digits(3), [540])).expect(state.matrix.plan == Refused and invariant)
    .then(joinShards).expect(state.matrix.gate == Skipped and invariant)
    .then(planMatrix(Digits(-4), [])).expect(state.matrix.plan == Refused and invariant)
    .then(planMatrix(Digits(0), [])).expect(state.matrix.plan == Refused and invariant)
    .then(planMatrix(Digits(5), [])).expect(state.matrix.plan == Refused and invariant)
    .then(planMatrix(Digits(12), [])).expect(state.matrix.plan == Refused and invariant)
    .then(planMatrix(Digits(32), [])).expect(state.matrix.plan == Refused and invariant)
    .then(planMatrix(Text("04"), [])).expect(state.matrix.plan == Refused and invariant)
    .then(planMatrix(Text(" 4"), [])).expect(state.matrix.plan == Refused and invariant)
    .then(planMatrix(Text("4 "), [])).expect(state.matrix.plan == Refused and invariant)
    .then(planMatrix(Text("+4"), [])).expect(state.matrix.plan == Refused and invariant)
    .then(planMatrix(Text("4.0"), [])).expect(state.matrix.plan == Refused and invariant)
    .then(planMatrix(Text("four"), [])).expect(state.matrix.plan == Refused and invariant)
    .then(planMatrix(Text("2|4"), [])).expect(state.matrix.plan == Refused and invariant)
    .then(planMatrix(Text("*"), [])).expect(state.matrix.plan == Refused and invariant)
    .then(planMatrix(Text("[1,2]"), [])).expect(state.matrix.plan == Refused and invariant)
    .then(planMatrix(Digits(2), [])).expect(state.matrix.plan != Refused and invariant)

  // fraktor-added: one shard that does not succeed is enough, whichever it is and however it ends.
  run oneBadShardFailsTheRunTest = init
    .then(planMatrix(Digits(4), [])).then(runShards(3, Failure)).then(joinShards)
    .expect(state.matrix.gate == Skipped and invariant)
    .then(planMatrix(Digits(4), [])).then(runShards(4, Cancelled)).then(joinShards)
    .expect(state.matrix.gate == Skipped and invariant)
    .then(planMatrix(Digits(1), [])).then(runShards(1, Skipped)).then(joinShards)
    .expect(state.matrix.gate == Skipped and invariant)
    .then(planMatrix(Digits(16), [])).then(runShards(16, Failure)).then(joinShards)
    .expect(state.matrix.gate == Skipped and invariant)

  // fraktor-added: a matrix without one of its shards ends well, and its gate fails.
  run lostShardFailsTheRunTest = init
    .then(planMatrix(Digits(4), [])).then(loseShard(4)).then(runShards(1, Success))
    .then(joinShards)
    .expect(resultOf(state.matrix) == Success and state.matrix.gate == Failure and invariant)
    .then(planMatrix(Digits(8), [])).then(loseShard(5)).then(runShards(8, Success))
    .then(joinShards).expect(state.matrix.gate == Failure and invariant)
    .then(planMatrix(Digits(1), [])).then(loseShard(1)).then(joinShards)
    .expect(state.matrix.gate == Skipped and invariant)

  // fraktor-added: the first negative control breaks the contract.
  run mutantAnyNumberTest = init.then(mutantAnyNumber).expect(not(invariant))

  // fraktor-added: the second negative control breaks the share of the runners.
  run mutantNoShareTest = init
    .then(mutantNoShare).expect(not(automaticLeavesRunners(state.matrix)))

  // fraktor-added: the third negative control breaks the balance.
  run mutantHeavyShardTest = init
    .then(planMatrix(Digits(2), [540, 540, 540])).then(assignPart(0, 1))
    .then(mutantHeavyShard(1, 1)).expect(not(shardsAreBalanced(state.matrix)))

  // fraktor-added: the fourth negative control breaks the contract.
  run mutantLostShardPassesTest = init
    .then(planMatrix(Digits(4), [])).then(loseShard(4)).then(runShards(1, Success))
    .then(mutantLostShardPasses).expect(not(invariant))

  // fraktor-added: the fifth negative control breaks the contract.
  run mutantFailedShardPassesTest = init
    .then(planMatrix(Digits(4), [])).then(runShards(4, Failure))
    .then(mutantFailedShardPasses).expect(not(invariant))
}
