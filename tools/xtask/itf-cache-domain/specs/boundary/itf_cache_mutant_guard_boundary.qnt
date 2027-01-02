// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// How `xtask itf-cache generate` and `verify` guard the traces of mutant entries (#2957).
//
// One `.qnt` file has two baseline entries and one mutant entry. The trace of the mutant entry
// comes from a mutated copy of that file, and a replay of it has to fail. A run may therefore
// neither overwrite it from the unmutated file nor leave it equal to a baseline trace. The mutated
// copy comes from a flag or from the `mutant_edits` in the manifest entry of the mutant (#4205).
//
// Pekko: no counterpart.
module itf_cache_mutant_guard_rules {
  // fraktor-added: the states that a cached trace file holds, whatever its other bytes are.
  type Trace = Absent | Broken | FirstStates | SecondStates | BugStates

  // fraktor-added: the `mutant_edits` of the mutant entry, named after what they do to the file.
  type Edits = NoEdits | CommentEdits | BugEdits

  // fraktor-added: the trace files of the three entries, and the edits that the mutant entry records.
  type Cache = { first: Trace, second: Trace, mutant: Trace, edits: Edits }

  // fraktor-added: what a caller names, the `.qnt` file or one entry.
  type Target = SpecPath | FirstEntry | MutantEntry

  // fraktor-added: the file behind `--mutant-spec`, or the list behind `--mutant-edits`.
  type Source = NoSource | SameSpec | CommentOnly | MutatedSpec | CommentList | BugList

  // fraktor-added: the arguments of one `generate`.
  type Request = { target: Target, source: Source, skip: bool }

  // fraktor-added: what the last step did.
  type Call = Arrange | Generate(Request) | Verify

  // fraktor-added: the end of a command, one constructor for each message.
  type Answer =
    | Idle
    | Generated
    | Verified
    | ConflictingFlags
    | NeedsOneTarget
    | UnexpectedSource
    | RegenerateRefused
    | ExplicitSkipRefused
    | SourceUnchanged
    | MatchesBaseline
    | UnverifiableBaseline
    | UnreadableMutant
    | MissingMutant

  // fraktor-added: the last command with the cache on both sides of it.
  type Contract = { before: Cache, call: Call, answer: Answer, after: Cache }

  // fraktor-added: whether a trace file has states to compare.
  pure def isReadable(t: Trace): bool = t != Absent and t != Broken

  // fraktor-added: whether the mutant trace is shown to differ from both baselines.
  pure def isDivergent(c: Cache): bool = and {
    isReadable(c.first), isReadable(c.second), isReadable(c.mutant),
    c.mutant != c.first, c.mutant != c.second,
  }

  // fraktor-added: the edits that an entry holds after its mutant was renewed. A list replaces them, a whole
  // spec removes them, and without a flag they made the trace themselves.
  pure def editsAfter(source: Source, before: Edits): Edits =
    if (source == NoSource) before
    else if (source == CommentList) CommentEdits
    else if (source == BugList) BugEdits
    else NoEdits

  // fraktor-added: a successful `generate` changes only what its request allows. The guard compares with the
  // cached baselines, so a comment-only copy passes when the cache holds no trace with its states.
  pure def generatedHolds(r: Request, before: Cache, after: Cache): bool =
    match r.target {
      | SpecPath => and {
          r.source == NoSource, after.edits == before.edits,
          after.first == FirstStates, after.second == SecondStates,
          if (r.skip) and {
            after.mutant == before.mutant, before.mutant != Broken,
            after.mutant != FirstStates, after.mutant != SecondStates,
          } else before.edits != NoEdits and isDivergent(after),
        }
      | FirstEntry => and {
          r.source == NoSource, after.mutant == before.mutant, after.edits == before.edits,
          after.first == FirstStates, after.second == before.second,
          before.mutant != Broken, after.mutant != FirstStates,
        }
      | MutantEntry => and {
          r.source != SameSpec, r.source != NoSource or before.edits != NoEdits, not(r.skip),
          after.edits == editsAfter(r.source, before.edits),
          after.first == before.first, after.second == before.second, isDivergent(after),
        }
    }

  // fraktor-added: a command that fails changes nothing, and `verify` never changes anything.
  pure def contractHolds(c: Contract): bool =
    match c.call {
      | Arrange => c.answer == Idle
      | Generate(r) =>
          if (c.answer == Generated) generatedHolds(r, c.before, c.after)
          else c.after == c.before and c.answer != Idle and c.answer != Verified
      | Verify => c.after == c.before and (c.answer == Verified iff isDivergent(c.before))
    }
}

module itf_cache_mutant_guard_boundary {
  import itf_cache_mutant_guard_rules.*

  // fraktor-added: a cache as a finished `generate` leaves it.
  pure val GOOD: Cache = { first: FirstStates, second: SecondStates, mutant: BugStates, edits: NoEdits }

  // fraktor-added: every content of a trace file.
  pure val TRACES: Set[Trace] = Set(Absent, Broken, FirstStates, SecondStates, BugStates)

  // fraktor-added: one record, whose contract holds the last command.
  type State = { seen: Contract }

  // fraktor-added: the step that a replay plays, with its arguments.
  type Action =
    | Init
    | ArrangeCache(Cache)
    | RunGenerate(Request)
    | RunVerify
    | MutantOverwrite
    | MutantBulk

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // fraktor-added: a good cache before the first command.
  pure val initial: State = { seen: { before: GOOD, call: Arrange, answer: Idle, after: GOOD } }

  // fraktor-added: the states that a mutant source produces. The mutant entry runs the test of `second`.
  pure def statesOf(source: Source): Trace =
    if (source == MutatedSpec or source == BugList) BugStates else SecondStates

  // fraktor-added: what makes the mutant. A flag goes before the recorded edits, and `--skip-mutants` hides them.
  pure def sourceOf(r: Request, edits: Edits): Source =
    if (r.source != NoSource or r.skip or edits == NoEdits) r.source
    else if (edits == BugEdits) BugList
    else CommentList

  // fraktor-added: `mutant` against one baseline. `Idle` stands for no objection.
  pure def compare(mutant: Trace, baseline: Trace): Answer =
    if (not(isReadable(baseline))) UnverifiableBaseline
    else if (mutant == baseline) MatchesBaseline
    else Idle

  // fraktor-added: a readable mutant trace against both baselines, in the order of the entry IDs.
  pure def divergence(mutant: Trace, c: Cache): Answer = {
    val byFirst = compare(mutant, c.first)
    if (byFirst != Idle) byFirst else compare(mutant, c.second)
  }

  // fraktor-added: a preserved mutant against the states that a baseline is about to get.
  pure def preserved(mutant: Trace, coming: Set[Trace]): Answer =
    if (mutant == Broken) UnreadableMutant
    else if (mutant.in(coming)) MatchesBaseline
    else Idle

  // fraktor-added: the objection of `generate` before it runs Quint. `source` is what makes the mutant.
  pure def refusal(r: Request, source: Source): Answer =
    if (r.source != NoSource and r.skip) ConflictingFlags
    else match r.target {
      | SpecPath =>
          if (r.source != NoSource) NeedsOneTarget
          else if (r.skip or source != NoSource) Idle
          else RegenerateRefused
      | FirstEntry => if (r.source != NoSource) UnexpectedSource else Idle
      | MutantEntry =>
          if (source == SameSpec) SourceUnchanged
          else if (source != NoSource) Idle
          else if (r.skip) ExplicitSkipRefused
          else RegenerateRefused
    }

  // fraktor-added: the objection of `generate` to the staged traces. `coming` is the cache that they would
  // leave, so a renewed mutant is compared with the baselines that the same run renews.
  pure def stagedRefusal(r: Request, c: Cache, coming: Cache): Answer =
    match r.target {
      | SpecPath =>
          if (r.skip) preserved(c.mutant, Set(FirstStates, SecondStates)) else divergence(coming.mutant, coming)
      | FirstEntry => preserved(c.mutant, Set(FirstStates))
      | MutantEntry => divergence(coming.mutant, coming)
    }

  // fraktor-added: the cache after every staged trace has moved into it.
  pure def committed(r: Request, source: Source, c: Cache): Cache =
    match r.target {
      | SpecPath => {
          ...c, first: FirstStates, second: SecondStates, mutant: if (r.skip) c.mutant else statesOf(source),
        }
      | FirstEntry => { ...c, first: FirstStates }
      | MutantEntry => { ...c, mutant: statesOf(source), edits: editsAfter(r.source, c.edits) }
    }

  // fraktor-added: refuse, stage, check, and only then write.
  pure def generated(r: Request, c: Cache): Contract = {
    val source = sourceOf(r, c.edits)
    val coming = committed(r, source, c)
    val early = refusal(r, source)
    val late = if (early != Idle) early else stagedRefusal(r, c, coming)
    if (late == Idle) { before: c, call: Generate(r), answer: Generated, after: coming }
    else { before: c, call: Generate(r), answer: late, after: c }
  }

  // fraktor-added: the guard of `verify --entry <mutant>`.
  pure def verified(c: Cache): Contract = {
    val issue = divergence(c.mutant, c)
    val answer =
      if (c.mutant == Absent) MissingMutant
      else if (c.mutant == Broken) UnreadableMutant
      else if (issue == Idle) Verified
      else issue
    { before: c, call: Verify, answer: answer, after: c }
  }

  // fraktor-added: starts at `initial`.
  action init: bool = all { state' = initial, lastAction' = Init }

  // fraktor-added: somebody else puts trace files in place, with their hashes in the manifest.
  action arrangeCache(cache: Cache): bool = all {
    state' = { seen: { before: state.seen.after, call: Arrange, answer: Idle, after: cache } },
    lastAction' = ArrangeCache(cache),
  }

  // fraktor-added: `xtask itf-cache generate`.
  action runGenerate(request: Request): bool = all {
    state' = { seen: generated(request, state.seen.after) },
    lastAction' = RunGenerate(request),
  }

  // fraktor-added: `xtask itf-cache verify --entry` on the entry of the broken model.
  action runVerify: bool = all {
    state' = { seen: verified(state.seen.after) },
    lastAction' = RunVerify,
  }

  // fraktor-added: two steps reach every command on every cache.
  action step: bool = {
    nondet first = TRACES.oneOf()
    nondet second = TRACES.oneOf()
    nondet mutant = TRACES.oneOf()
    nondet edits = Set(NoEdits, CommentEdits, BugEdits).oneOf()
    nondet target = Set(SpecPath, FirstEntry, MutantEntry).oneOf()
    nondet source = Set(NoSource, SameSpec, CommentOnly, MutatedSpec, CommentList, BugList).oneOf()
    nondet skip = Set(false, true).oneOf()
    any {
      arrangeCache({ first: first, second: second, mutant: mutant, edits: edits }),
      runGenerate({ target: target, source: source, skip: skip }),
      runVerify,
    }
  }

  // fraktor-added: negative control, a `generate` that writes the unmutated states over the mutant.
  action mutantOverwrite: bool = {
    val c = state.seen.after
    val r = { target: MutantEntry, source: NoSource, skip: false }
    all {
      state' = { seen: { before: c, call: Generate(r), answer: Generated, after: committed(r, NoSource, c) } },
      lastAction' = MutantOverwrite,
    }
  }

  // fraktor-added: negative control, a bulk `generate` that compares each new trace with the cached ones alone.
  action mutantBulk: bool = {
    val c = state.seen.after
    val r = { target: SpecPath, source: NoSource, skip: false }
    val coming = committed(r, sourceOf(r, c.edits), c)
    all {
      state' = { seen: { before: c, call: Generate(r), answer: Generated, after: coming } },
      lastAction' = MutantBulk,
    }
  }

  // fraktor-added: the contract at every step.
  val invariant: bool = contractHolds(state.seen)

  // fraktor-added: every request that is refused before Quint runs.
  run refusalTest = init
    .then(runGenerate({ target: MutantEntry, source: NoSource, skip: false }))
    .expect(state.seen.answer == RegenerateRefused and invariant)
    .then(runGenerate({ target: SpecPath, source: NoSource, skip: false }))
    .expect(state.seen.answer == RegenerateRefused and invariant)
    .then(runGenerate({ target: MutantEntry, source: NoSource, skip: true }))
    .expect(state.seen.answer == ExplicitSkipRefused and invariant)
    .then(runGenerate({ target: MutantEntry, source: SameSpec, skip: false }))
    .expect(state.seen.answer == SourceUnchanged and invariant)
    .then(runGenerate({ target: FirstEntry, source: MutatedSpec, skip: false }))
    .expect(state.seen.answer == UnexpectedSource and invariant)
    .then(runGenerate({ target: SpecPath, source: MutatedSpec, skip: false }))
    .expect(state.seen.answer == NeedsOneTarget and invariant)
    .then(runGenerate({ target: MutantEntry, source: MutatedSpec, skip: true }))
    .expect(state.seen.answer == ConflictingFlags and invariant)

  // fraktor-added: `--skip-mutants` writes both baselines and keeps the mutant.
  run skipTest = init
    .then(arrangeCache({ first: Absent, second: Broken, mutant: BugStates, edits: NoEdits }))
    .then(runGenerate({ target: SpecPath, source: NoSource, skip: true }))
    .expect(state.seen.answer == Generated and state.seen.after == GOOD and invariant)
    .then(runGenerate({ target: FirstEntry, source: NoSource, skip: false }))
    .expect(state.seen.answer == Generated and state.seen.after == GOOD and invariant)
    .then(runVerify).expect(state.seen.answer == Verified and invariant)

  // fraktor-added: a check that fails on the second staged trace leaves the first one unwritten.
  run stagedTest = init
    .then(arrangeCache({ first: Absent, second: Absent, mutant: SecondStates, edits: NoEdits }))
    .then(runGenerate({ target: SpecPath, source: NoSource, skip: true }))
    .expect(state.seen.answer == MatchesBaseline and state.seen.after.first == Absent and invariant)
    .then(arrangeCache({ first: Absent, second: Absent, mutant: Broken, edits: NoEdits }))
    .then(runGenerate({ target: SpecPath, source: NoSource, skip: true }))
    .expect(state.seen.answer == UnreadableMutant and invariant)
    .then(arrangeCache({ first: Absent, second: Absent, mutant: Absent, edits: NoEdits }))
    .then(runGenerate({ target: SpecPath, source: NoSource, skip: true }))
    .expect(state.seen.answer == Generated and invariant)

  // fraktor-added: a new mutant trace is written only when it differs from both baselines.
  run divergenceTest = init
    .then(arrangeCache({ ...GOOD, mutant: Absent }))
    .then(runGenerate({ target: MutantEntry, source: CommentOnly, skip: false }))
    .expect(state.seen.answer == MatchesBaseline and invariant)
    .then(runGenerate({ target: MutantEntry, source: MutatedSpec, skip: false }))
    .expect(state.seen.answer == Generated and state.seen.after == GOOD and invariant)
    .then(arrangeCache({ ...GOOD, second: Absent }))
    .then(runGenerate({ target: MutantEntry, source: MutatedSpec, skip: false }))
    .expect(state.seen.answer == UnverifiableBaseline and invariant)

  // fraktor-added: the recorded edits make the mutant without a flag, and a flag goes before them.
  run recordedTest = init
    .then(arrangeCache({ ...GOOD, mutant: Absent, edits: BugEdits }))
    .then(runGenerate({ target: MutantEntry, source: NoSource, skip: false }))
    .expect(state.seen.answer == Generated and state.seen.after == { ...GOOD, edits: BugEdits } and invariant)
    .then(runGenerate({ target: MutantEntry, source: NoSource, skip: true }))
    .expect(state.seen.answer == ExplicitSkipRefused and invariant)
    .then(runGenerate({ target: SpecPath, source: NoSource, skip: true }))
    .expect(state.seen.answer == Generated and state.seen.after.edits == BugEdits and invariant)
    .then(runGenerate({ target: MutantEntry, source: CommentList, skip: false }))
    .expect(state.seen.answer == MatchesBaseline and state.seen.after.edits == BugEdits and invariant)
    .then(runGenerate({ target: MutantEntry, source: MutatedSpec, skip: false }))
    .expect(state.seen.answer == Generated and state.seen.after == GOOD and invariant)
    .then(runGenerate({ target: MutantEntry, source: NoSource, skip: false }))
    .expect(state.seen.answer == RegenerateRefused and invariant)
    .then(runGenerate({ target: MutantEntry, source: BugList, skip: false }))
    .expect(state.seen.answer == Generated and state.seen.after.edits == BugEdits and invariant)

  // fraktor-added: a run that renews baselines and mutant compares the new traces with each other. The cached
  // ones differ from both, as after a change of the file.
  run bulkTest = init
    .then(arrangeCache({ first: FirstStates, second: BugStates, mutant: BugStates, edits: CommentEdits }))
    .then(runGenerate({ target: SpecPath, source: NoSource, skip: false }))
    .expect(state.seen.answer == MatchesBaseline and state.seen.after.second == BugStates and invariant)
    .then(arrangeCache({ first: Absent, second: Broken, mutant: Broken, edits: BugEdits }))
    .then(runGenerate({ target: SpecPath, source: NoSource, skip: false }))
    .expect(state.seen.answer == Generated and state.seen.after == { ...GOOD, edits: BugEdits } and invariant)
    .then(runVerify).expect(state.seen.answer == Verified and invariant)

  // fraktor-added: every answer of `verify` for the mutant entry.
  run verifyTest = init
    .then(runVerify).expect(state.seen.answer == Verified and invariant)
    .then(arrangeCache({ ...GOOD, mutant: SecondStates }))
    .then(runVerify).expect(state.seen.answer == MatchesBaseline and invariant)
    .then(arrangeCache({ ...GOOD, first: Broken }))
    .then(runVerify).expect(state.seen.answer == UnverifiableBaseline and invariant)
    .then(arrangeCache({ ...GOOD, mutant: Absent }))
    .then(runVerify).expect(state.seen.answer == MissingMutant and invariant)
    .then(arrangeCache({ ...GOOD, mutant: Broken }))
    .then(runVerify).expect(state.seen.answer == UnreadableMutant and invariant)

  // fraktor-added: the negative control breaks the contract.
  run mutantOverwriteTest = init.then(mutantOverwrite).expect(not(invariant))

  // fraktor-added: the contract also rejects a bulk run that leaves the mutant equal to a baseline.
  run mutantBulkTest = init
    .then(arrangeCache({ first: FirstStates, second: BugStates, mutant: BugStates, edits: CommentEdits }))
    .then(mutantBulk).expect(not(invariant))
}
