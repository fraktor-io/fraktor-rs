// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// When `xtask qnt-spec-lint` and `xtask spec-kind` take a spec that names a `proof_part_of` for a
// proof part of a 1-step induction, and which broken rule they name (#3212, docs/design/spec-kind.md
// section 4.4).
//
// The rules are the numbered list of that section. The facts are what a registration and the two
// texts hold on disk, not what the commands read from them.
//
// Pekko: no counterpart.
module proof_part_rules {
  // fraktor-added: the entries for the spec in `quint-verify/`. Each of them may declare the part.
  type PartEntry = UnderItsName | UnderOtherName | Twice

  // fraktor-added: what `proof_part_of` holds.
  type Named = AnotherSpec | NoPath | Gone | Itself

  // fraktor-added: what `max_steps` or `full_max_steps` holds.
  type Steps = Absent | One | Other

  // fraktor-added: the entries for the parent. A `Whole` one names no parent of its own.
  type ParentEntry = Whole | PartItself | Unregistered | ParentUnderOtherName | ParentTwice

  // fraktor-added: the `// spec-kind:` line of a text.
  type Header = Impl | Boundary | Interface | Undeclared

  // fraktor-added: what the part declares besides definitions and actions.
  type Own = NoOwn | OwnVar | OwnRun

  // fraktor-added: how the part imports the file of its parent.
  type ParentImport = Direct | ThroughAnother | NoImport

  // fraktor-added: a `var` of a third file that the part imports. The parent may import it as well.
  type ThirdState = NoThird | SharedThird | ForeignThird

  // fraktor-added: what is on disk about the part and its parent.
  type Facts = {
    partEntry: PartEntry, named: Named, maxSteps: Steps, fullMaxSteps: Steps,
    parentEntry: ParentEntry, partHeader: Header, parentHeader: Header,
    own: Own, parentImport: ParentImport, third: ThirdState,
  }

  // fraktor-added: a proof part, or the rule that a command names.
  type Eligibility =
    | Eligible
    | EntryNotSole
    | ParentMalformed
    | ParentMissing
    | ParentItself
    | StepsNotOne
    | FullStepsNotOne
    | ParentEntryNotSole
    | ParentIsPart
    | NotImpl
    | OwnDeclaration
    | ParentNotImported
    | ForeignState

  // fraktor-added: what is on disk, and the answer of each command.
  type Contract = { facts: Facts, lint: Eligibility, kind: Eligibility }

  // fraktor-added: rule 1, the one entry for the spec names another spec and takes one step.
  pure def keepsRule1(facts: Facts): bool = and {
    facts.partEntry == UnderItsName, facts.named == AnotherSpec,
    facts.maxSteps == One, facts.fullMaxSteps != Other,
  }

  // fraktor-added: rules 2 to 5, a registered parent, two models, and no state but the parent's.
  pure def keepsRules2To5(facts: Facts): bool = and {
    facts.parentEntry == Whole,
    facts.partHeader == Impl and facts.parentHeader == Impl,
    facts.parentImport == Direct,
    facts.own == NoOwn and facts.third != ForeignThird,
  }

  // fraktor-added: the rejections in the order in which a command looks for them.
  pure val REJECTIONS: List[Eligibility] = [
    EntryNotSole, ParentMalformed, ParentMissing, ParentItself, StepsNotOne, FullStepsNotOne,
    ParentEntryNotSole, ParentIsPart, NotImpl, OwnDeclaration, ParentNotImported, ForeignState,
  ]

  // fraktor-added: whether what a rejection says is true. A spec that is a part breaks nothing.
  pure def isBroken(facts: Facts, said: Eligibility): bool =
    match said {
      | Eligible => false
      | EntryNotSole => facts.partEntry != UnderItsName
      | ParentMalformed => facts.named == NoPath
      | ParentMissing => facts.named == Gone
      | ParentItself => facts.named == Itself
      | StepsNotOne => facts.maxSteps != One
      | FullStepsNotOne => facts.fullMaxSteps == Other
      | ParentEntryNotSole => not(facts.parentEntry.in(Set(Whole, PartItself)))
      | ParentIsPart => facts.parentEntry == PartItself
      | NotImpl => facts.partHeader != Impl or facts.parentHeader != Impl
      | OwnDeclaration => facts.own != NoOwn
      | ParentNotImported => facts.parentImport != Direct
      | ForeignState => facts.third == ForeignThird
    }

  // fraktor-added: both commands accept exactly the parts, and name the first broken rule of others.
  pure def contractHolds(c: Contract): bool = and {
    c.lint == c.kind,
    c.lint == Eligible iff (keepsRule1(c.facts) and keepsRules2To5(c.facts)),
    REJECTIONS.indices().forall(i => c.lint == REJECTIONS[i] implies and {
      isBroken(c.facts, REJECTIONS[i]),
      REJECTIONS.indices().forall(j => j < i implies not(isBroken(c.facts, REJECTIONS[j]))),
    }),
  }
}

module proof_part_boundary {
  import proof_part_rules.*

  // fraktor-added: the example of section 4.4.
  pure val PART: Facts = {
    partEntry: UnderItsName, named: AnotherSpec, maxSteps: One, fullMaxSteps: One,
    parentEntry: Whole, partHeader: Impl, parentHeader: Impl,
    own: NoOwn, parentImport: Direct, third: NoThird,
  }

  // fraktor-added: one record, whose contract holds the facts and the answers.
  type State = { seen: Contract }

  // fraktor-added: the call that a replay makes, with what it writes to disk.
  type Action = Init | Judge(Facts) | MutantAccept | MutantReject | MutantLintAlone

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the call for the replay.
  var lastAction: Action

  // fraktor-added: the example, which both commands accept.
  pure val initial: State = { seen: { facts: PART, lint: Eligible, kind: Eligible } }

  // fraktor-added: rules 2 to 5 of a spec whose own entry is right.
  pure def answerOnSources(facts: Facts): Eligibility =
    match facts.parentEntry {
      | PartItself => ParentIsPart
      | Whole =>
        if (Set(facts.partHeader, facts.parentHeader) != Set(Impl)) NotImpl
        else if (facts.own != NoOwn) OwnDeclaration
        else if (facts.parentImport != Direct) ParentNotImported
        else if (facts.third == ForeignThird) ForeignState
        else Eligible
      | _ => ParentEntryNotSole
    }

  // fraktor-added: rule 1, and then the other rules.
  pure def answer(facts: Facts): Eligibility =
    if (facts.partEntry != UnderItsName) EntryNotSole
    else match facts.named {
      | NoPath => ParentMalformed
      | Gone => ParentMissing
      | Itself => ParentItself
      | AnotherSpec =>
        if (facts.maxSteps != One) StepsNotOne
        else if (facts.fullMaxSteps == Other) FullStepsNotOne
        else answerOnSources(facts)
    }

  // fraktor-added: starts at the example.
  action init: bool = all { state' = initial, lastAction' = Init }

  // fraktor-added: both commands on one tree.
  action judge(facts: Facts): bool = all {
    state' = { seen: { facts: facts, lint: answer(facts), kind: answer(facts) } },
    lastAction' = Judge(facts),
  }

  // fraktor-added: every tree. Two branches keep one half right, so that walks reach every rule.
  action step: bool = {
    nondet partEntry = Set(UnderItsName, UnderOtherName, Twice).oneOf()
    nondet named = Set(AnotherSpec, NoPath, Gone, Itself).oneOf()
    nondet maxSteps = Set(Absent, One, Other).oneOf()
    nondet fullMaxSteps = Set(Absent, One, Other).oneOf()
    nondet parentEntry = Set(Whole, PartItself, Unregistered, ParentUnderOtherName, ParentTwice).oneOf()
    nondet partHeader = Set(Impl, Boundary, Interface, Undeclared).oneOf()
    nondet parentHeader = Set(Impl, Boundary, Interface, Undeclared).oneOf()
    nondet own = Set(NoOwn, OwnVar, OwnRun).oneOf()
    nondet parentImport = Set(Direct, ThroughAnother, NoImport).oneOf()
    nondet third = Set(NoThird, SharedThird, ForeignThird).oneOf()
    val drawn: Facts = {
      partEntry: partEntry, named: named, maxSteps: maxSteps, fullMaxSteps: fullMaxSteps,
      parentEntry: parentEntry, partHeader: partHeader, parentHeader: parentHeader,
      own: own, parentImport: parentImport, third: third,
    }
    any {
      judge(drawn),
      judge({ ...PART, maxSteps: maxSteps, fullMaxSteps: fullMaxSteps, third: third }),
      judge({ ...PART, parentHeader: parentHeader, own: own, parentImport: parentImport, third: third }),
    }
  }

  // fraktor-added: negative control, both commands accept a part with a state of its own.
  action mutantAccept: bool = all {
    state' = { seen: { facts: { ...PART, own: OwnVar }, lint: Eligible, kind: Eligible } },
    lastAction' = MutantAccept,
  }

  // fraktor-added: negative control, both commands reject a part without `full_max_steps`.
  action mutantReject: bool = all {
    state' = {
      seen: { facts: { ...PART, fullMaxSteps: Absent }, lint: FullStepsNotOne, kind: FullStepsNotOne },
    },
    lastAction' = MutantReject,
  }

  // fraktor-added: negative control, only `qnt-spec-lint` sees the foreign state.
  action mutantLintAlone: bool = all {
    state' = { seen: { facts: { ...PART, third: ForeignThird }, lint: ForeignState, kind: Eligible } },
    lastAction' = MutantLintAlone,
  }

  // fraktor-added: no command accepts a spec that has a state besides the one of its parent.
  val acceptsNoOwnState: bool =
    (state.seen.lint == Eligible or state.seen.kind == Eligible) implies
      (state.seen.facts.own == NoOwn and state.seen.facts.third != ForeignThird)

  // fraktor-added: the contract at every step.
  val invariant: bool = and { acceptsNoOwnState, contractHolds(state.seen) }

  // fraktor-added: a part without `full_max_steps`, and one that shares a third state.
  run eligibleTest = init
    .then(judge({ ...PART, fullMaxSteps: Absent })).expect(state.seen.lint == Eligible and invariant)
    .then(judge({ ...PART, third: SharedThird })).expect(state.seen.kind == Eligible and invariant)

  // fraktor-added: each way to break rule 1.
  run entryTest = init
    .then(judge({ ...PART, partEntry: UnderOtherName })).expect(state.seen.lint == EntryNotSole and invariant)
    .then(judge({ ...PART, partEntry: Twice })).expect(state.seen.lint == EntryNotSole and invariant)
    .then(judge({ ...PART, named: NoPath })).expect(state.seen.lint == ParentMalformed and invariant)
    .then(judge({ ...PART, named: Gone })).expect(state.seen.lint == ParentMissing and invariant)
    .then(judge({ ...PART, named: Itself })).expect(state.seen.lint == ParentItself and invariant)
    .then(judge({ ...PART, maxSteps: Other })).expect(state.seen.lint == StepsNotOne and invariant)
    .then(judge({ ...PART, maxSteps: Absent })).expect(state.seen.lint == StepsNotOne and invariant)
    .then(judge({ ...PART, fullMaxSteps: Other })).expect(state.seen.lint == FullStepsNotOne and invariant)

  // fraktor-added: each way to break rules 2 and 3.
  run parentTest = init
    .then(judge({ ...PART, parentEntry: Unregistered })).expect(state.seen.lint == ParentEntryNotSole and invariant)
    .then(judge({ ...PART, parentEntry: ParentUnderOtherName })).expect(state.seen.lint == ParentEntryNotSole and invariant)
    .then(judge({ ...PART, parentEntry: ParentTwice })).expect(state.seen.lint == ParentEntryNotSole and invariant)
    .then(judge({ ...PART, parentEntry: PartItself })).expect(state.seen.lint == ParentIsPart and invariant)
    .then(judge({ ...PART, partHeader: Interface })).expect(state.seen.lint == NotImpl and invariant)
    .then(judge({ ...PART, partHeader: Undeclared })).expect(state.seen.lint == NotImpl and invariant)
    .then(judge({ ...PART, parentHeader: Boundary })).expect(state.seen.lint == NotImpl and invariant)

  // fraktor-added: each way to break rules 4 and 5.
  run sourceTest = init
    .then(judge({ ...PART, own: OwnVar })).expect(state.seen.lint == OwnDeclaration and invariant)
    .then(judge({ ...PART, own: OwnRun })).expect(state.seen.lint == OwnDeclaration and invariant)
    .then(judge({ ...PART, parentImport: ThroughAnother })).expect(state.seen.lint == ParentNotImported and invariant)
    .then(judge({ ...PART, parentImport: NoImport })).expect(state.seen.lint == ParentNotImported and invariant)
    .then(judge({ ...PART, third: ForeignThird })).expect(state.seen.lint == ForeignState and invariant)

  // fraktor-added: a spec that breaks many rules hears of the first one.
  run firstRuleTest = {
    val sources = { ...PART, parentHeader: Boundary, own: OwnRun, parentImport: NoImport, third: ForeignThird }
    val parent = { ...sources, fullMaxSteps: Other, parentEntry: PartItself }
    init
      .then(judge({ ...parent, partEntry: Twice, named: Gone, maxSteps: Other })).expect(state.seen.lint == EntryNotSole and invariant)
      .then(judge({ ...parent, named: Gone, maxSteps: Other })).expect(state.seen.lint == ParentMissing and invariant)
      .then(judge({ ...parent, maxSteps: Other })).expect(state.seen.lint == StepsNotOne and invariant)
      .then(judge(parent)).expect(state.seen.lint == FullStepsNotOne and invariant)
      .then(judge({ ...parent, fullMaxSteps: One })).expect(state.seen.lint == ParentIsPart and invariant)
      .then(judge(sources)).expect(state.seen.lint == NotImpl and invariant)
      .then(judge({ ...sources, parentHeader: Impl })).expect(state.seen.lint == OwnDeclaration and invariant)
      .then(judge({ ...sources, parentHeader: Impl, own: NoOwn })).expect(state.seen.lint == ParentNotImported and invariant)
  }

  // fraktor-added: each negative control breaks the contract.
  run mutantAcceptTest = init.then(mutantAccept).expect(not(contractHolds(state.seen)))

  // fraktor-added: a wrong rejection breaks the contract.
  run mutantRejectTest = init.then(mutantReject).expect(not(contractHolds(state.seen)))

  // fraktor-added: two different answers break the contract.
  run mutantLintAloneTest = init.then(mutantLintAlone).expect(not(contractHolds(state.seen)))
}
