// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// How `xtask itf-cache size-cap` lets the lockfile of the large traces change from one merge to the next.
//
// A trace above 1 MiB needs a row whose ceiling allows its size. The gate compares the work tree with
// `main`: no row is new, no ceiling rises, and no row outlives its trace. What counts is the sequence of
// merges, because each accepted tree is what the next change is compared with. This is a model of its own:
// `itf_cache_fetch_boundary.qnt` is about the sources of missing traces and knows neither sizes nor rows.
//
// Sizes and ceilings are the cap, one byte more, and two bytes more. The Lean proofs of
// `ItfCache/SizeCap.lean` cover every number of bytes. Lines that are no rows are not in the model:
// they stop the command at once, and `tests/itf_cache_size_cap.rs` covers them.
//
// Pekko: no counterpart.
module itf_cache_size_cap_rules {
  // fraktor-added: the two paths that may hold a trace.
  type Trace = First | Second

  // fraktor-added: the size of a trace or the ceiling of its row. `Absent` is no file, or no row.
  type Level = Absent | AtCap | OneOver | TwoOver

  // fraktor-added: one level for each path.
  type Levels = { first: Level, second: Level }

  // fraktor-added: the lockfile does not exist, or has these rows.
  type Lock = NoLock | Rows(Levels)

  // fraktor-added: what one commit or the work tree holds.
  type Tree = { traces: Levels, lock: Lock }

  // fraktor-added: what is wrong with a trace and its row.
  type SizeFault = Fitting | UnlockedTrace | CeilingExceeded | StaleRow | NeedlessRow

  // fraktor-added: what is wrong with a row against `main`.
  type RatchetFault = Held | RowAdded | CeilingRaised

  // fraktor-added: what the gate says about one path.
  type Report = { size: SizeFault, ratchet: RatchetFault }

  // fraktor-added: the gate has not judged this tree yet, or has passed or failed.
  type Answer = Idle | Accepted | Refused

  // fraktor-added: what the last run of the gate says.
  type Seen = { answer: Answer, first: Report, second: Report }

  // fraktor-added: `limits` is what `main` allowed at the beginning.
  type Contract = { limits: Levels, main: Tree, work: Tree, seen: Seen }

  // fraktor-added: both paths.
  pure val TRACES: Set[Trace] = Set(First, Second)

  // fraktor-added: neither path.
  pure val NOTHING: Levels = { first: Absent, second: Absent }

  // fraktor-added: nothing is wrong with a path.
  pure val CLEAN: Report = { size: Fitting, ratchet: Held }

  // fraktor-added: the gate has not run on this tree.
  pure val UNJUDGED: Seen = { answer: Idle, first: CLEAN, second: CLEAN }

  // fraktor-added: the level of a path.
  pure def at(levels: Levels, trace: Trace): Level = match trace {
    | First => levels.first
    | Second => levels.second
  }

  // fraktor-added: bytes above the cap. A missing file and a missing row allow nothing above it.
  pure def over(level: Level): int = match level {
    | OneOver => 1
    | TwoOver => 2
    | _ => 0
  }

  // fraktor-added: the level if it is above the cap.
  pure def aboveCap(level: Level): Level = if (over(level) > 0) level else Absent

  // fraktor-added: the rows that the traces need.
  pure def needed(traces: Levels): Levels =
    { first: aboveCap(traces.first), second: aboveCap(traces.second) }

  // fraktor-added: the rows of a lockfile.
  pure def rowsOf(lock: Lock): Levels = match lock {
    | NoLock => NOTHING
    | Rows(rows) => rows
  }

  // fraktor-added: the ceilings that `main` allows. Before its first lockfile these are the sizes of its
  // large traces.
  pure def allowedBy(main: Tree): Levels = match main.lock {
    | NoLock => needed(main.traces)
    | Rows(rows) => rows
  }

  // fraktor-added: a small trace without a row, or a large one with a row that is no wider than `main`
  // allows.
  pure def fits(c: Contract, trace: Trace): bool = {
    val held = c.work.traces.at(trace)
    val row = rowsOf(c.work.lock).at(trace)
    if (over(held) == 0) row == Absent
    else over(held) <= over(row) and over(row) <= over(allowedBy(c.main).at(trace))
  }

  // fraktor-added: the gate passes exactly the trees that fit, and a refusal names a fault.
  pure def answerIsRight(c: Contract): bool = and {
    c.seen.answer == Refused iff (c.seen.first != CLEAN or c.seen.second != CLEAN),
    c.seen.answer == Idle or (c.seen.answer == Accepted iff TRACES.forall(trace => c.fits(trace))),
  }

  // fraktor-added: over all merges, `main` never holds a larger trace or a wider row than at the
  // beginning. A row that is gone never comes back.
  pure def mainOnlyShrinks(c: Contract): bool = TRACES.forall(trace => and {
    over(c.main.traces.at(trace)) <= over(c.limits.at(trace)),
    over(allowedBy(c.main).at(trace)) <= over(c.limits.at(trace)),
  })

  // fraktor-added: what every sequence of changes keeps to.
  pure def contractHolds(c: Contract): bool = answerIsRight(c) and mainOnlyShrinks(c)
}

module itf_cache_size_cap_boundary {
  import itf_cache_size_cap_rules.*

  // fraktor-added: every level.
  pure val LEVELS: Set[Level] = Set(Absent, AtCap, OneOver, TwoOver)

  // fraktor-added: one record, whose contract holds both trees and the last run of the gate.
  type State = { seen: Contract }

  // fraktor-added: the step that a replay plays, with its arguments.
  type Action =
    | Begin({ first: Level, second: Level, locked: bool })
    | Resize({ trace: Trace, level: Level })
    | EditRow({ trace: Trace, level: Level })
    | RemoveLock
    | WriteLock
    | RunGate
    | Merge
    | MutantAcceptNewRow
    | MutantAcceptRaisedCeiling
    | MutantRetainStaleRow

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // fraktor-added: the levels with another one for `trace`.
  pure def replaced(levels: Levels, trace: Trace, level: Level): Levels = match trace {
    | First => { ...levels, first: level }
    | Second => { ...levels, second: level }
  }

  // fraktor-added: a trace against its row. The first fault wins.
  pure def sizeFault(held: Level, row: Level): SizeFault =
    if (row == Absent) { if (over(held) > 0) UnlockedTrace else Fitting }
    else if (row == AtCap) NeedlessRow
    else if (over(held) == 0) StaleRow
    else if (over(held) > over(row)) CeilingExceeded
    else Fitting

  // fraktor-added: a row against the ceiling that `main` allows.
  pure def ratchetFault(row: Level, allowed: Level): RatchetFault =
    if (row == Absent) Held
    else if (allowed == Absent) RowAdded
    else if (over(row) > over(allowed)) CeilingRaised
    else Held

  // fraktor-added: what the gate finds at one path.
  pure def reportOn(c: Contract, trace: Trace): Report = {
    val row = rowsOf(c.work.lock).at(trace)
    {
      size: sizeFault(c.work.traces.at(trace), row),
      ratchet: ratchetFault(row, allowedBy(c.main).at(trace)),
    }
  }

  // fraktor-added: the gate fails when either path has a fault.
  pure def judged(first: Report, second: Report): Seen = {
    answer: if (first == CLEAN and second == CLEAN) Accepted else Refused,
    first: first,
    second: second,
  }

  // fraktor-added: a run of the gate that leaves out the faults that `forget` removes.
  pure def gate(c: Contract, forget: Report => Report): Contract =
    { ...c, seen: judged(forget(c.reportOn(First)), forget(c.reportOn(Second))) }

  // fraktor-added: an edit of the work tree, which the gate has not judged.
  pure def edited(c: Contract, work: Tree): Contract = { ...c, work: work, seen: UNJUDGED }

  // fraktor-added: the gate has failed with exactly these reports, as the contract wants.
  pure def isRefused(c: Contract, first: Report, second: Report): bool =
    c.seen == { answer: Refused, first: first, second: second } and contractHolds(c)

  // fraktor-added: `main` with these traces, before its first lockfile or with the rows that they need.
  action begin(first: Level, second: Level, locked: bool): bool = {
    val traces = { first: first, second: second }
    val tree = { traces: traces, lock: if (locked) Rows(needed(traces)) else NoLock }
    all {
      state' = { seen: { limits: needed(traces), main: tree, work: tree, seen: UNJUDGED } },
      lastAction' = Begin({ first: first, second: second, locked: locked }),
    }
  }

  // fraktor-added: starts with any traces.
  action init: bool = {
    nondet first = LEVELS.oneOf()
    nondet second = LEVELS.oneOf()
    nondet locked = Set(true, false).oneOf()
    begin(first, second, locked)
  }

  // fraktor-added: a trace grows, shrinks, appears, or goes.
  action resize(trace: Trace, level: Level): bool = {
    val work = state.seen.work
    all {
      state' = { seen: state.seen.edited({ ...work, traces: work.traces.replaced(trace, level) }) },
      lastAction' = Resize({ trace: trace, level: level }),
    }
  }

  // fraktor-added: somebody adds, raises, lowers, or deletes a row by hand.
  action editRow(trace: Trace, level: Level): bool = {
    val work = state.seen.work
    all {
      state' = { seen: state.seen.edited({ ...work, lock: Rows(rowsOf(work.lock).replaced(trace, level)) }) },
      lastAction' = EditRow({ trace: trace, level: level }),
    }
  }

  // fraktor-added: somebody deletes the lockfile.
  action removeLock: bool = all {
    state' = { seen: state.seen.edited({ ...state.seen.work, lock: NoLock }) },
    lastAction' = RemoveLock,
  }

  // fraktor-added: `xtask itf-cache size-cap --write-lock`, which asks nobody.
  action writeLock: bool = {
    val work = state.seen.work
    all {
      state' = { seen: state.seen.edited({ ...work, lock: Rows(needed(work.traces)) }) },
      lastAction' = WriteLock,
    }
  }

  // fraktor-added: `xtask itf-cache size-cap`.
  action runGate: bool = all {
    state' = { seen: state.seen.gate(report => report) },
    lastAction' = RunGate,
  }

  // fraktor-added: `main` takes a tree that the gate has passed.
  action merge: bool = all {
    state.seen.seen.answer == Accepted,
    state' = { seen: { ...state.seen, main: state.seen.work, seen: UNJUDGED } },
    lastAction' = Merge,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = {
    nondet trace = TRACES.oneOf()
    nondet level = LEVELS.oneOf()
    any {
      resize(trace, level),
      editRow(trace, level),
      removeLock,
      writeLock,
      runGate,
      merge,
    }
  }

  // fraktor-added: negative control, a gate that takes a row that `main` does not have.
  action mutantAcceptNewRow: bool = all {
    state' = { seen: state.seen.gate(
      report => if (report.ratchet == RowAdded) { ...report, ratchet: Held } else report
    ) },
    lastAction' = MutantAcceptNewRow,
  }

  // fraktor-added: negative control, a gate that takes a ceiling above the one of `main`.
  action mutantAcceptRaisedCeiling: bool = all {
    state' = { seen: state.seen.gate(
      report => if (report.ratchet == CeilingRaised) { ...report, ratchet: Held } else report
    ) },
    lastAction' = MutantAcceptRaisedCeiling,
  }

  // fraktor-added: negative control, a gate that lets a row outlive its trace.
  action mutantRetainStaleRow: bool = all {
    state' = { seen: state.seen.gate(
      report => if (report.size == StaleRow) { ...report, size: Fitting } else report
    ) },
    lastAction' = MutantRetainStaleRow,
  }

  // fraktor-added: the contract at every step.
  val invariant: bool = contractHolds(state.seen)

  // fraktor-added: the gate has passed.
  val isAccepted: bool = state.seen.seen.answer == Accepted and invariant

  // fraktor-added: a small trace grows above the cap, and a row of its own does not help.
  run newRowTest = begin(AtCap, TwoOver, true)
    .then(runGate).expect(isAccepted)
    .then(resize(First, OneOver))
    .then(runGate).expect(state.seen.isRefused({ ...CLEAN, size: UnlockedTrace }, CLEAN))
    .then(editRow(First, OneOver))
    .then(runGate).expect(state.seen.isRefused({ ...CLEAN, ratchet: RowAdded }, CLEAN))
    .then(resize(First, AtCap)).then(writeLock)
    .then(runGate).expect(isAccepted)

  // fraktor-added: a large trace grows, and a higher ceiling does not help.
  run raisedCeilingTest = begin(Absent, OneOver, true)
    .then(resize(Second, TwoOver))
    .then(runGate).expect(state.seen.isRefused(CLEAN, { ...CLEAN, size: CeilingExceeded }))
    .then(writeLock)
    .then(runGate).expect(state.seen.isRefused(CLEAN, { ...CLEAN, ratchet: CeilingRaised }))

  // fraktor-added: a row goes with its trace, and does not come back after the merge.
  run staleRowTest = begin(AtCap, TwoOver, true)
    .then(resize(Second, AtCap))
    .then(runGate).expect(state.seen.isRefused(CLEAN, { ...CLEAN, size: StaleRow }))
    .then(resize(Second, Absent))
    .then(runGate).expect(state.seen.isRefused(CLEAN, { ...CLEAN, size: StaleRow }))
    .then(editRow(Second, AtCap))
    .then(runGate).expect(state.seen.isRefused(CLEAN, { ...CLEAN, size: NeedlessRow }))
    .then(editRow(Second, Absent))
    .then(runGate).expect(isAccepted)
    .then(merge).expect(invariant)
    .then(resize(Second, TwoOver)).then(writeLock)
    .then(runGate).expect(state.seen.isRefused(CLEAN, { ...CLEAN, ratchet: RowAdded }))

  // fraktor-added: a smaller trace may keep its row. Once the lower ceiling is merged, it holds.
  run loweredCeilingTest = begin(OneOver, TwoOver, true)
    .then(resize(Second, OneOver))
    .then(runGate).expect(isAccepted)
    .then(writeLock)
    .then(runGate).expect(isAccepted)
    .then(merge).expect(invariant)
    .then(resize(Second, TwoOver)).then(editRow(Second, TwoOver))
    .then(runGate).expect(state.seen.isRefused(CLEAN, { ...CLEAN, ratchet: CeilingRaised }))

  // fraktor-added: before the first lockfile, the sizes of the traces on `main` are the ceilings.
  run firstLockTest = begin(AtCap, OneOver, false)
    .then(runGate).expect(state.seen.isRefused(CLEAN, { ...CLEAN, size: UnlockedTrace }))
    .then(resize(Second, TwoOver)).then(writeLock)
    .then(runGate).expect(state.seen.isRefused(CLEAN, { ...CLEAN, ratchet: CeilingRaised }))
    .then(resize(Second, OneOver)).then(writeLock)
    .then(runGate).expect(isAccepted)
    .then(merge).expect(invariant)

  // fraktor-added: the lockfile goes with the last large trace only, and `main` then allows no row.
  run removedLockTest = begin(TwoOver, TwoOver, true)
    .then(removeLock)
    .then(runGate).expect(state.seen.isRefused({ ...CLEAN, size: UnlockedTrace }, { ...CLEAN, size: UnlockedTrace }))
    .then(resize(First, AtCap)).then(resize(Second, Absent))
    .then(runGate).expect(isAccepted)
    .then(merge).expect(invariant)
    .then(resize(First, OneOver)).then(writeLock)
    .then(runGate).expect(state.seen.isRefused({ ...CLEAN, ratchet: RowAdded }, CLEAN))

  // fraktor-added: one row can be wrong in both ways.
  run twoFaultsTest = begin(AtCap, OneOver, true)
    .then(editRow(First, OneOver)).then(resize(Second, Absent)).then(editRow(Second, TwoOver))
    .then(runGate)
    .expect(state.seen.isRefused({ size: StaleRow, ratchet: RowAdded }, { size: StaleRow, ratchet: CeilingRaised }))

  // fraktor-added: the first negative control breaks the contract.
  run mutantAcceptNewRowTest = begin(AtCap, TwoOver, true)
    .then(resize(First, OneOver)).then(writeLock)
    .then(mutantAcceptNewRow).expect(not(answerIsRight(state.seen)))
    .then(merge).expect(not(mainOnlyShrinks(state.seen)))

  // fraktor-added: the second negative control breaks the contract.
  run mutantAcceptRaisedCeilingTest = begin(AtCap, OneOver, true)
    .then(resize(Second, TwoOver)).then(writeLock)
    .then(mutantAcceptRaisedCeiling).expect(not(answerIsRight(state.seen)))
    .then(merge).expect(not(mainOnlyShrinks(state.seen)))

  // fraktor-added: the third negative control breaks the contract.
  run mutantRetainStaleRowTest = begin(AtCap, TwoOver, true)
    .then(resize(Second, AtCap))
    .then(mutantRetainStaleRow).expect(not(answerIsRight(state.seen)))
}
