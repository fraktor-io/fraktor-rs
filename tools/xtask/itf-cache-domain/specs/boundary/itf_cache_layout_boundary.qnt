// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// Which files may lie in the ITF trace cache, and which of them `xtask itf-cache generate` writes (#3889).
//
// The cache has the two trace directories `demo` and `other` with one trace each. A manifest file
// may hold the entries `demo/one` and `other/one`, and each entry may name either trace.
//
// Pekko: no counterpart.
module itf_cache_layout_rules {
  // fraktor-added: a spec stem, which names a manifest file and a trace directory.
  type Stem = Demo | Other

  // fraktor-added: an entry by the directory of its trace, when a file has the entry.
  type Slot = NoEntry | TraceIn(Stem)

  // fraktor-added: a manifest file with its entries `demo/one` and `other/one`.
  type File = Missing | Entries({ demo: Slot, other: Slot })

  // fraktor-added: the manifest files `demo.json` and `other.json`, the single manifest of all specs, and
  // a file with another name next to the manifests.
  type Layout = { demo: File, other: File, legacy: bool, stray: bool }

  // fraktor-added: what the last step did.
  type Call = Arrange | Verify | Generate(Stem)

  // fraktor-added: the end of a command.
  type Answer = Idle | Accepted | Refused | UnknownTarget

  // fraktor-added: the faults that a command reports, one field for each message.
  type Faults = {
    legacy: bool, stray: bool, noManifests: bool, empty: bool, foreignEntry: bool, foreignTrace: bool,
    duplicate: bool, orphan: bool,
  }

  // fraktor-added: the last command with the layout it found and the manifest files it wrote.
  type Contract = { layout: Layout, call: Call, answer: Answer, faults: Faults, wroteDemo: bool, wroteOther: bool }

  // fraktor-added: no message.
  pure val NO_FAULTS: Faults = {
    legacy: false, stray: false, noManifests: false, empty: false, foreignEntry: false, foreignTrace: false,
    duplicate: false, orphan: false,
  }

  // fraktor-added: the manifest file of `stem` owns an entry that has `stem` in its ID and in its trace.
  pure def isOwner(stem: Stem, id: Stem, trace: Stem): bool = id == stem and trace == stem

  // fraktor-added: a file with nothing but the entry of `stem`, whose trace lies under `stem`.
  pure def ownFile(stem: Stem): File =
    if (stem == Demo) Entries({ demo: TraceIn(Demo), other: NoEntry })
    else Entries({ demo: NoEntry, other: TraceIn(Other) })

  // fraktor-added: each manifest file that exists holds its own entry alone, and nothing else lies there.
  pure def isPlaced(l: Layout): bool = and {
    not(l.legacy), not(l.stray),
    l.demo == Missing or l.demo == ownFile(Demo), l.other == Missing or l.other == ownFile(Other),
    l.demo != Missing or l.other != Missing,
  }

  // fraktor-added: the file of `stem`.
  pure def fileOf(l: Layout, stem: Stem): File = if (stem == Demo) l.demo else l.other

  // fraktor-added: `verify` accepts one layout alone and writes nothing. `generate` needs the entry in its
  // place and writes the manifest file of that entry alone. A refusal names a fault and writes nothing.
  pure def contractHolds(c: Contract): bool = and {
    c.answer == Refused iff c.faults != NO_FAULTS,
    match c.call {
      | Arrange => c.answer == Idle and not(c.wroteDemo) and not(c.wroteOther)
      | Verify => and {
          c.answer == Accepted iff (isPlaced(c.layout) and c.layout.demo != Missing and c.layout.other != Missing),
          c.answer == Accepted or c.answer == Refused, not(c.wroteDemo), not(c.wroteOther),
        }
      | Generate(stem) => and {
          c.answer == Accepted iff (isPlaced(c.layout) and fileOf(c.layout, stem) != Missing),
          c.answer == Refused iff not(isPlaced(c.layout)), c.answer != Idle,
          c.wroteDemo iff (c.answer == Accepted and stem == Demo),
          c.wroteOther iff (c.answer == Accepted and stem == Other),
        }
    },
  }
}

module itf_cache_layout_boundary {
  import itf_cache_layout_rules.*

  // fraktor-added: every entry in the manifest file of its stem.
  pure val GOOD: Layout = { demo: ownFile(Demo), other: ownFile(Other), legacy: false, stray: false }

  // fraktor-added: every content of a slot.
  pure val SLOTS: Set[Slot] = Set(NoEntry, TraceIn(Demo), TraceIn(Other))

  // fraktor-added: one record, whose contract holds the last command.
  type State = { seen: Contract }

  // fraktor-added: the step that a replay plays, with its arguments.
  type Action =
    | Init
    | ArrangeLayout(Layout)
    | RunVerify
    | RunGenerate({ target: Stem })
    | MutantForeignEntry

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // fraktor-added: a layout that somebody has put in place.
  pure def arranged(l: Layout): Contract =
    { layout: l, call: Arrange, answer: Idle, faults: NO_FAULTS, wroteDemo: false, wroteOther: false }

  // fraktor-added: a slot of the file of `stem` against the owner of its entry.
  pure def isForeignTrace(stem: Stem, id: Stem, slot: Slot): bool =
    match slot {
      | NoEntry => false
      | TraceIn(trace) => id == stem and not(isOwner(stem, id, trace))
    }

  // fraktor-added: the slots of a file. A missing file has no entries.
  pure def slots(f: File): { demo: Slot, other: Slot } =
    match f {
      | Missing => { demo: NoEntry, other: NoEntry }
      | Entries(s) => s
    }

  // fraktor-added: every fault but the traces without an entry, which `generate` does not look for.
  pure def placementFaults(l: Layout): Faults = {
    val d = slots(l.demo)
    val o = slots(l.other)
    val nothing = { demo: NoEntry, other: NoEntry }
    {
      legacy: l.legacy,
      stray: l.stray,
      noManifests: l.demo == Missing and l.other == Missing,
      empty: l.demo == Entries(nothing) or l.other == Entries(nothing),
      foreignEntry: d.other != NoEntry or o.demo != NoEntry,
      foreignTrace: isForeignTrace(Demo, Demo, d.demo) or isForeignTrace(Other, Other, o.other),
      duplicate: (d.demo != NoEntry and o.demo != NoEntry) or (d.other != NoEntry and o.other != NoEntry),
      orphan: false,
    }
  }

  // fraktor-added: whether an entry names the trace of `stem`. A repeated entry counts as in `demo.json`.
  pure def isNamed(l: Layout, stem: Stem): bool = {
    val d = slots(l.demo)
    val o = slots(l.other)
    val first = if (d.demo != NoEntry) d.demo else o.demo
    val second = if (d.other != NoEntry) d.other else o.other
    first == TraceIn(stem) or second == TraceIn(stem)
  }

  // fraktor-added: every fault that `verify` reports.
  pure def faults(l: Layout): Faults =
    { ...placementFaults(l), orphan: not(isNamed(l, Demo)) or not(isNamed(l, Other)) }

  // fraktor-added: `xtask itf-cache verify` on a layout.
  pure def verified(l: Layout): Contract = {
    val found = faults(l)
    { ...arranged(l), call: Verify, answer: if (found == NO_FAULTS) Accepted else Refused, faults: found }
  }

  // fraktor-added: `xtask itf-cache generate <stem>/one` on a layout.
  pure def generated(l: Layout, stem: Stem): Contract = {
    val found = placementFaults(l)
    val answer =
      if (found != NO_FAULTS) Refused
      else if (fileOf(l, stem) == Missing) UnknownTarget
      else Accepted
    {
      layout: l, call: Generate(stem), answer: answer, faults: found,
      wroteDemo: answer == Accepted and stem == Demo, wroteOther: answer == Accepted and stem == Other,
    }
  }

  // fraktor-added: starts with a good layout.
  action init: bool = all { state' = { seen: arranged(GOOD) }, lastAction' = Init }

  // fraktor-added: somebody puts files in place, with the right hashes in every entry.
  action arrangeLayout(layout: Layout): bool = all {
    state' = { seen: arranged(layout) },
    lastAction' = ArrangeLayout(layout),
  }

  // fraktor-added: `xtask itf-cache verify`.
  action runVerify: bool = all {
    state' = { seen: verified(state.seen.layout) },
    lastAction' = RunVerify,
  }

  // fraktor-added: `xtask itf-cache generate <stem>/one`.
  action runGenerate(stem: Stem): bool = all {
    state' = { seen: generated(state.seen.layout, stem) },
    lastAction' = RunGenerate({ target: stem }),
  }

  // fraktor-added: two steps reach every command on every layout. A random layout is seldom good, so half
  // of the layouts keep the good `demo.json` and nothing beside it.
  action step: bool = {
    nondet demoSlot = SLOTS.oneOf()
    nondet otherSlot = SLOTS.oneOf()
    nondet file = Set(Missing, ownFile(Demo), ownFile(Other), Entries({ demo: demoSlot, other: otherSlot })).oneOf()
    nondet demoSlot2 = SLOTS.oneOf()
    nondet otherSlot2 = SLOTS.oneOf()
    nondet file2 = Set(Missing, ownFile(Other), Entries({ demo: demoSlot2, other: otherSlot2 })).oneOf()
    nondet legacy = Set(false, true).oneOf()
    nondet stray = Set(false, true).oneOf()
    nondet stem = Set(Demo, Other).oneOf()
    any {
      arrangeLayout({ demo: file, other: file2, legacy: legacy, stray: stray }),
      arrangeLayout({ ...GOOD, other: file2 }),
      runVerify,
      runGenerate(stem),
    }
  }

  // fraktor-added: negative control, a `verify` that takes an entry in the file of another stem.
  action mutantForeignEntry: bool = all {
    state' = {
      seen: {
        ...arranged({ ...GOOD, demo: Entries({ demo: TraceIn(Demo), other: TraceIn(Other) }), other: Missing }),
        call: Verify, answer: Accepted,
      },
    },
    lastAction' = MutantForeignEntry,
  }

  // fraktor-added: the contract at every step.
  val invariant: bool = contractHolds(state.seen)

  // fraktor-added: `verify` takes the good layout, and `generate` writes the one file that owns the entry.
  run ownedTest = init
    .then(runVerify).expect(state.seen.answer == Accepted and invariant)
    .then(runGenerate(Demo))
    .expect(state.seen.answer == Accepted and state.seen.wroteDemo and not(state.seen.wroteOther) and invariant)
    .then(runGenerate(Other))
    .expect(state.seen.answer == Accepted and state.seen.wroteOther and not(state.seen.wroteDemo) and invariant)
    .then(runVerify).expect(state.seen.answer == Accepted and invariant)

  // fraktor-added: both commands refuse the single manifest of all specs, and files of other names.
  run legacyTest = init
    .then(arrangeLayout({ ...GOOD, legacy: true }))
    .then(runVerify).expect(state.seen.faults == { ...NO_FAULTS, legacy: true } and invariant)
    .then(runGenerate(Demo)).expect(state.seen.faults == { ...NO_FAULTS, legacy: true } and invariant)
    .then(arrangeLayout({ ...GOOD, stray: true }))
    .then(runVerify).expect(state.seen.faults == { ...NO_FAULTS, stray: true } and invariant)
    .then(runGenerate(Demo)).expect(state.seen.faults == { ...NO_FAULTS, stray: true } and invariant)

  // fraktor-added: an entry belongs into the file of its stem, with a trace under that stem, and once.
  run foreignTest = init
    .then(arrangeLayout({ ...GOOD, demo: Entries({ demo: TraceIn(Demo), other: TraceIn(Other) }), other: Missing }))
    .then(runVerify).expect(state.seen.faults == { ...NO_FAULTS, foreignEntry: true } and invariant)
    .then(runGenerate(Other)).expect(state.seen.answer == Refused and invariant)
    .then(arrangeLayout({ ...GOOD, other: Entries({ demo: TraceIn(Demo), other: TraceIn(Other) }) }))
    .then(runVerify)
    .expect(state.seen.faults == { ...NO_FAULTS, foreignEntry: true, duplicate: true } and invariant)
    .then(arrangeLayout({
      ...GOOD,
      demo: Entries({ demo: TraceIn(Other), other: NoEntry }),
      other: Entries({ demo: NoEntry, other: TraceIn(Demo) }),
    }))
    .then(runVerify).expect(state.seen.faults == { ...NO_FAULTS, foreignTrace: true } and invariant)

  // fraktor-added: a file without entries, a trace without an entry, and no manifest file at all.
  run emptyTest = init
    .then(arrangeLayout({ ...GOOD, other: Entries({ demo: NoEntry, other: NoEntry }) }))
    .then(runVerify).expect(state.seen.faults == { ...NO_FAULTS, empty: true, orphan: true } and invariant)
    .then(runGenerate(Demo)).expect(state.seen.faults == { ...NO_FAULTS, empty: true } and invariant)
    .then(arrangeLayout({ ...GOOD, other: Missing }))
    .then(runVerify).expect(state.seen.faults == { ...NO_FAULTS, orphan: true } and invariant)
    .then(runGenerate(Demo)).expect(state.seen.answer == Accepted and invariant)
    .then(runGenerate(Other)).expect(state.seen.answer == UnknownTarget and invariant)
    .then(arrangeLayout({ ...GOOD, demo: Missing, other: Missing }))
    .then(runVerify).expect(state.seen.faults == { ...NO_FAULTS, noManifests: true, orphan: true } and invariant)

  // fraktor-added: the negative control breaks the contract.
  run mutantForeignEntryTest = init.then(mutantForeignEntry).expect(not(invariant))
}
