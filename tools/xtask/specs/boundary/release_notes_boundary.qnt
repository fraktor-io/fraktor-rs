// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// Which commits `xtask release-notes` lists, under which section, and which nightly tag it asks for
// (#3295).
//
// The history is a Git history with merges. A commit has the parts that its author wrote, not the
// ones that the command reads.
//
// Pekko: no counterpart.
module release_notes_rules {
  // fraktor-added: the type at the start of a subject. `Docs` stands for each type without a section.
  type Word = Feat | Perf | Fix | Refactor | Docs

  // fraktor-added: how the subject is written. Only the first three are headers of Conventional Commits.
  type Form = Plain | Scoped | Capital | OpenScope | NoSpace | NoType

  // fraktor-added: the lines after the subject.
  type Body =
    // No line at all.
    | Empty
    // `BREAKING CHANGE: ...` as the last paragraph.
    | Spaced
    // `BREAKING-CHANGE: ...` after another footer.
    | Hyphenated
    // `BREAKING CHANGE: ...` in a paragraph above the last one.
    | QuotedAbove
    // `BREAKING CHANGE: ...` inside a last paragraph of prose.
    | QuotedInProse
    // `BREAKING CHANGE: ...` right after the subject, without a blank line.
    | NoBlankLine
    // `breaking change: ...` as the last paragraph.
    | SmallLetters

  // fraktor-added: a commit as its author wrote it.
  type Message = { word: Word, form: Form, bang: bool, body: Body }

  // fraktor-added: a section of the notes.
  type Section = Breaking | Features | Performance | BugFixes | Refactors | Others

  // fraktor-added: the kind of a tag.
  type Kind = Milestone | Nightly

  // fraktor-added: `version` of `[workspace.package]`: none, 0.0.0, 0.0.1, or 0.1.0.
  type Version = NoVersion | Zero | Patch | Minor

  // fraktor-added: a commit. `at` numbers the commits, parents first.
  type Commit = { at: int, message: Message }

  // fraktor-added: a tag, with the number of its commit and its distance from HEAD in parent links.
  type Tag = { kind: Kind, at: int, hops: int }

  // fraktor-added: a line of the notes.
  type Line = { at: int, section: Section }

  // fraktor-added: what a run of the command ends with. `Warned` is a warning, no tag, and no notes.
  type Outcome = NotRun | Quiet | Warned | Refused | Released

  // fraktor-added: a run, with what it could read and what it wrote. `hour` is the one of a new nightly
  // tag.
  type Contract = {
    kind: Kind, version: Version, commits: Set[Commit], tags: Set[Tag],
    outcome: Outcome, hour: int, lines: Set[Line],
  }

  // fraktor-added: Conventional Commits 1.0.0, items 1 to 5.
  pure def isHeader(form: Form): bool = Set(Plain, Scoped, Capital).contains(form)

  // fraktor-added: Conventional Commits 1.0.0, items 8 and 11 to 16.
  pure def isBreaking(message: Message): bool = or {
    isHeader(message.form) and message.bang,
    Set(Spaced, Hyphenated).contains(message.body),
  }

  // fraktor-added: whether a commit may stand under a section.
  pure def fits(message: Message, section: Section): bool =
    match section {
      | Breaking => isBreaking(message)
      | Features => not(isBreaking(message)) and isHeader(message.form) and message.word == Feat
      | Performance => not(isBreaking(message)) and isHeader(message.form) and message.word == Perf
      | BugFixes => not(isBreaking(message)) and isHeader(message.form) and message.word == Fix
      | Refactors => not(isBreaking(message)) and isHeader(message.form) and message.word == Refactor
      | Others => not(isBreaking(message)) and (not(isHeader(message.form)) or message.word == Docs)
    }

  // fraktor-added: a milestone starts from a milestone, and a nightly from either kind.
  pure def isEligible(release: Kind, tag: Tag): bool = tag.kind == Milestone or release == Nightly

  // fraktor-added: the notes start from `tag`, because no eligible tag is nearer.
  pure def isStart(c: Contract, tag: Tag): bool =
    isEligible(c.kind, tag) and
      c.tags.forall(other => isEligible(c.kind, other) implies tag.hops <= other.hops)

  // fraktor-added: docs/guides/releasing.md, the workspace has no version, or 0.0.0, until its first release.
  pure def hasNightly(version: Version): bool = Set(Patch, Minor).contains(version)

  // fraktor-added: each commit after the start is listed once, under its section, and no other commit.
  pure def contractHolds(c: Contract): bool = and {
    c.outcome != Released implies c.lines == Set(),
    c.lines.forall(line => c.commits.exists(commit =>
      commit.at == line.at and fits(commit.message, line.section))),
    c.lines.forall(line => c.lines.forall(other => line.at == other.at implies line == other)),
    c.outcome == Released implies c.commits.forall(commit =>
      c.lines.exists(line => line.at == commit.at) iff
        c.tags.forall(tag => isStart(c, tag) implies tag.at < commit.at)),
    (c.outcome == Released and c.kind == Nightly) implies (0 <= c.hour and c.hour < 24 and c.lines != Set()),
    (c.outcome == Released and c.kind == Nightly) implies hasNightly(c.version),
    c.outcome == Warned implies (c.kind == Nightly and not(hasNightly(c.version))),
  }
}

module release_notes_boundary {
  import release_notes_rules.*

  // fraktor-added: the subjects of the commits on a side branch.
  pure val SIDE: Message = { word: Docs, form: Plain, bang: false, body: Empty }

  // fraktor-added: the first commit of the repository.
  pure val START: Message = { word: Feat, form: Plain, bang: false, body: Empty }

  // fraktor-added: the subject of a commit that changes the version.
  pure val BUMP: Message = { word: Docs, form: Plain, bang: false, body: Empty }

  // fraktor-added: bound of the commits in one run of the model.
  pure val MAX_COMMITS = 12

  // fraktor-added: the last run, and the repository after it. `used` holds the nightly tags by name.
  type State = {
    seen: Contract, version: Version, commits: Set[Commit], tags: Set[Tag], last: int,
    used: Set[{ version: Version, hour: int }],
  }

  // fraktor-added: the call that a replay makes.
  type Action =
    | Init
    | Write(Message)
    | MergeSide({ kind: Kind })
    | SetVersion({ version: Version })
    | ReleaseMilestone
    | ReleaseNightly({ hour: int, scheduled: bool })
    | MutantBangOnly
    | MutantTopoOrder
    | MutantNightlyStart
    | MutantReleasesZero
    | MutantSkipsPatch

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the call for the replay.
  var lastAction: Action

  // fraktor-added: a repository at version 0.1.0 with one commit and no tag.
  pure val initial: State = {
    seen: {
      kind: Nightly, version: Minor, commits: Set(), tags: Set(), outcome: NotRun, hour: 0, lines: Set(),
    },
    version: Minor, commits: Set({ at: 1, message: START }), tags: Set(), last: 1, used: Set(),
  }

  // fraktor-added: the section of a commit.
  pure def sectionOf(message: Message): Section =
    if (isBreaking(message)) Breaking
    else if (not(isHeader(message.form))) Others
    else match message.word {
      | Feat => Features
      | Perf => Performance
      | Fix => BugFixes
      | Refactor => Refactors
      | Docs => Others
    }

  // fraktor-added: the notes of a release of this kind at HEAD.
  pure def linesOf(s: State, kind: Kind): Set[Line] = {
    val eligible = s.tags.filter(tag => isEligible(kind, tag))
    val nearest = eligible.filter(tag => eligible.forall(other => tag.hops <= other.hops))
    s.commits
      .filter(commit => nearest.forall(tag => tag.at < commit.at))
      .map(commit => { at: commit.at, section: sectionOf(commit.message) })
  }

  // fraktor-added: every tag is one parent link farther from a new HEAD.
  pure def farther(tags: Set[Tag]): Set[Tag] = tags.map(tag => { ...tag, hops: tag.hops + 1 })

  // fraktor-added: what a run reads and writes.
  pure def ran(s: State, kind: Kind, outcome: Outcome, hour: int, lines: Set[Line]): Contract = {
    kind: kind, version: s.version, commits: s.commits, tags: s.tags, outcome: outcome, hour: hour, lines: lines,
  }

  // fraktor-added: the lines of a run on `s` that a mutant changes.
  pure def swapped(s: State, kind: Kind, lines: Set[Line]): State =
    { ...s, seen: ran(s, kind, Released, 0, lines) }

  // fraktor-added: starts with one commit.
  action init: bool = all { state' = initial, lastAction' = Init }

  // fraktor-added: a commit on HEAD.
  action write(message: Message): bool = all {
    state.last < MAX_COMMITS,
    state' = {
      ...state, last: state.last + 1, tags: farther(state.tags),
      commits: state.commits.union(Set({ at: state.last + 1, message: message })),
    },
    lastAction' = Write(message),
  }

  // fraktor-added: a branch of two commits from HEAD, whose first commit has a tag, and its merge. HEAD
  // itself stays one link away, and the tag of the branch is two links away. Two tags at the same
  // distance on different commits are left out, because their names decide.
  action mergeSide(side: { kind: Kind }): bool = all {
    state.last + 2 <= MAX_COMMITS,
    state.tags.forall(tag => tag.hops != 1),
    state' = {
      ...state, last: state.last + 2,
      tags: farther(state.tags).union(Set({ kind: side.kind, at: state.last + 1, hops: 2 })),
      commits: state.commits.union(Set({ at: state.last + 1, message: SIDE }, { at: state.last + 2, message: SIDE })),
    },
    lastAction' = MergeSide(side),
  }

  // fraktor-added: a commit on HEAD that writes another version into `Cargo.toml`, or removes it.
  action setVersion(bump: { version: Version }): bool = all {
    state.last < MAX_COMMITS,
    state.version != bump.version,
    state' = {
      ...state, version: bump.version, last: state.last + 1, tags: farther(state.tags),
      commits: state.commits.union(Set({ at: state.last + 1, message: BUMP })),
    },
    lastAction' = SetVersion(bump),
  }

  // fraktor-added: HEAD gets a milestone tag, and the command writes its notes.
  action releaseMilestone: bool = all {
    state.tags.forall(tag => tag.kind == Milestone implies tag.hops != 0),
    state' = {
      ...state, seen: ran(state, Milestone, Released, 0, linesOf(state, Milestone)),
      tags: state.tags.union(Set({ kind: Milestone, at: state.last, hops: 0 })),
    },
    lastAction' = ReleaseMilestone,
  }

  // fraktor-added: the command writes the notes of a nightly, and HEAD gets the tag it asks for. It looks
  // for a commit first, then at the version, and at the hour last.
  action releaseNightly(run_: { hour: int, scheduled: bool }): bool = {
    val lines = linesOf(state, Nightly)
    val hour = if (run_.scheduled) (if (run_.hour < 12) 0 else 12) else run_.hour
    val refused = run_.hour >= 24 or state.used.contains({ version: state.version, hour: hour })
    all {
      state' = if (lines == Set()) { ...state, seen: ran(state, Nightly, Quiet, 0, Set()) }
        else if (not(hasNightly(state.version))) { ...state, seen: ran(state, Nightly, Warned, 0, Set()) }
        else if (refused) { ...state, seen: ran(state, Nightly, Refused, 0, Set()) }
        else {
          ...state, seen: ran(state, Nightly, Released, hour, lines),
          used: state.used.union(Set({ version: state.version, hour: hour })),
          tags: state.tags.union(Set({ kind: Nightly, at: state.last, hops: 0 })),
        },
      lastAction' = ReleaseNightly(run_),
    }
  }

  // fraktor-added: every message, and every way to release.
  action step: bool = {
    nondet word = Set(Feat, Perf, Fix, Refactor, Docs).oneOf()
    nondet form = Set(Plain, Scoped, Capital, OpenScope, NoSpace, NoType).oneOf()
    nondet bang = Set(true, false).oneOf()
    nondet body = Set(Empty, Spaced, Hyphenated, QuotedAbove, QuotedInProse, NoBlankLine, SmallLetters).oneOf()
    nondet kind = Set(Milestone, Nightly).oneOf()
    nondet version = Set(NoVersion, Zero, Patch, Minor).oneOf()
    nondet hour = Set(0, 9, 11, 12, 23, 24).oneOf()
    nondet scheduled = Set(true, false).oneOf()
    any {
      write({ word: word, form: form, bang: bang, body: body }),
      mergeSide({ kind: kind }),
      setVersion({ version: version }),
      releaseMilestone,
      releaseNightly({ hour: hour, scheduled: scheduled }),
    }
  }

  // fraktor-added: negative control, only a `!` marks a breaking change.
  action mutantBangOnly: bool = all {
    state' = swapped(state, Nightly, state.commits.map(commit => {
      at: commit.at, section: if (commit.message.bang) Breaking else sectionOf({ ...commit.message, body: Empty }),
    })),
    lastAction' = MutantBangOnly,
  }

  // fraktor-added: negative control, the newest tag wins over a nearer one.
  action mutantTopoOrder: bool = all {
    state' = swapped(state, Nightly, state.commits
      .filter(commit => state.tags.forall(tag => tag.at < commit.at))
      .map(commit => { at: commit.at, section: sectionOf(commit.message) })),
    lastAction' = MutantTopoOrder,
  }

  // fraktor-added: negative control, a milestone starts from a nightly.
  action mutantNightlyStart: bool = all {
    state' = swapped(state, Milestone, linesOf(state, Nightly)),
    lastAction' = MutantNightlyStart,
  }

  // fraktor-added: negative control, a nightly of version 0.0.0.
  action mutantReleasesZero: bool = all {
    state.version == Zero,
    state' = swapped(state, Nightly, linesOf(state, Nightly)),
    lastAction' = MutantReleasesZero,
  }

  // fraktor-added: negative control, each version below 0.1.0 counts as 0.0.0.
  action mutantSkipsPatch: bool = all {
    state.version == Patch,
    state' = { ...state, seen: ran(state, Nightly, Warned, 0, Set()) },
    lastAction' = MutantSkipsPatch,
  }

  // fraktor-added: a message with a quoted or misplaced footer and no `!` is no breaking change.
  val quotesDoNotBreak: bool = state.seen.lines.forall(line => state.seen.commits.forall(commit =>
    (commit.at == line.at and line.section == Breaking) implies or {
      commit.message.bang,
      not(Set(Empty, QuotedAbove, QuotedInProse, NoBlankLine, SmallLetters).contains(commit.message.body)),
    }))

  // fraktor-added: the contract at every step.
  val invariant: bool = and { quotesDoNotBreak, contractHolds(state.seen) }

  // fraktor-added: each type and each form of a header, with and without a `!`.
  run headersTest = init
    .then(write({ word: Feat, form: Scoped, bang: true, body: Empty }))
    .then(write({ word: Perf, form: Plain, bang: false, body: Empty }))
    .then(write({ word: Fix, form: Capital, bang: false, body: Empty }))
    .then(write({ word: Refactor, form: Scoped, bang: false, body: Empty }))
    .then(write({ word: Docs, form: Plain, bang: true, body: Empty }))
    .then(write({ word: Feat, form: OpenScope, bang: true, body: Empty }))
    .then(write({ word: Fix, form: NoSpace, bang: true, body: Empty }))
    .then(write({ word: Docs, form: NoType, bang: true, body: Empty }))
    .then(releaseNightly({ hour: 9, scheduled: false }))
    .expect(and {
      state.seen.lines == Set(
        { at: 1, section: Features }, { at: 2, section: Breaking }, { at: 3, section: Performance },
        { at: 4, section: BugFixes }, { at: 5, section: Refactors }, { at: 6, section: Breaking },
        { at: 7, section: Others }, { at: 8, section: Others }, { at: 9, section: Others }),
      state.seen.hour == 9,
      invariant,
    })

  // fraktor-added: each body, once with a header and once without.
  run footersTest = init
    .then(write({ word: Fix, form: Plain, bang: false, body: Spaced }))
    .then(write({ word: Fix, form: Plain, bang: false, body: Hyphenated }))
    .then(write({ word: Fix, form: Plain, bang: false, body: QuotedAbove }))
    .then(write({ word: Fix, form: Plain, bang: false, body: QuotedInProse }))
    .then(write({ word: Fix, form: Plain, bang: false, body: NoBlankLine }))
    .then(write({ word: Fix, form: Plain, bang: false, body: SmallLetters }))
    .then(write({ word: Docs, form: NoType, bang: false, body: Spaced }))
    .then(write({ word: Docs, form: NoType, bang: false, body: QuotedAbove }))
    .then(releaseMilestone)
    .expect(and {
      state.seen.lines == Set(
        { at: 1, section: Features }, { at: 2, section: Breaking }, { at: 3, section: Breaking },
        { at: 4, section: BugFixes }, { at: 5, section: BugFixes }, { at: 6, section: BugFixes },
        { at: 7, section: BugFixes }, { at: 8, section: Breaking }, { at: 9, section: Others }),
      invariant,
    })

  // fraktor-added: a nightly releases each commit once, a milestone lists the ones of its nightlies
  // again, and a scheduled run takes the hour of its slot.
  run releasesTest = init
    .then(releaseNightly({ hour: 11, scheduled: true })).expect(state.seen.hour == 0 and invariant)
    .then(releaseNightly({ hour: 23, scheduled: true })).expect(state.seen.outcome == Quiet and invariant)
    .then(write({ word: Fix, form: Plain, bang: false, body: Empty }))
    .then(releaseNightly({ hour: 0, scheduled: false })).expect(state.seen.outcome == Refused and invariant)
    .then(releaseNightly({ hour: 24, scheduled: true })).expect(state.seen.outcome == Refused and invariant)
    .then(releaseNightly({ hour: 23, scheduled: true }))
    .expect(state.seen.hour == 12 and state.seen.lines == Set({ at: 2, section: BugFixes }) and invariant)
    .then(releaseMilestone)
    .expect(state.seen.lines == Set({ at: 1, section: Features }, { at: 2, section: BugFixes }) and invariant)

  // fraktor-added: the tag on HEAD before a merge is nearer than the one on the side branch.
  run mergeTest = init
    .then(releaseMilestone)
    .then(mergeSide({ kind: Milestone }))
    .then(releaseNightly({ hour: 12, scheduled: false }))
    .expect(state.seen.lines == Set({ at: 2, section: Others }, { at: 3, section: Others }) and invariant)

  // fraktor-added: without a nearer tag the one on the side branch counts, also for a later release.
  run sideTagTest = init
    .then(mergeSide({ kind: Nightly }))
    .then(releaseNightly({ hour: 12, scheduled: false }))
    .expect(state.seen.lines == Set({ at: 3, section: Others }) and invariant)
    .then(releaseMilestone)
    .expect(state.seen.lines == Set(1, 2, 3).map(n => { at: n, section: if (n == 1) Features else Others }) and invariant)

  // fraktor-added: no version and 0.0.0 end with a warning, also at a wrong hour, and leave the commits to the
  // nightly of the next version. The same hour of another version is free.
  run versionsTest = init
    .then(setVersion({ version: Zero }))
    .then(releaseNightly({ hour: 9, scheduled: false })).expect(state.seen.outcome == Warned and invariant)
    .then(setVersion({ version: NoVersion }))
    .then(releaseNightly({ hour: 24, scheduled: false })).expect(state.seen.outcome == Warned and invariant)
    .then(setVersion({ version: Patch }))
    .then(releaseNightly({ hour: 9, scheduled: false }))
    .expect(state.seen.lines.map(line => line.at) == Set(1, 2, 3, 4) and state.seen.hour == 9 and invariant)
    .then(setVersion({ version: Minor }))
    .then(releaseNightly({ hour: 9, scheduled: false }))
    .expect(state.seen.lines == Set({ at: 5, section: Others }) and state.seen.hour == 9 and invariant)
    .then(setVersion({ version: Zero }))
    .then(releaseMilestone).expect(state.seen.outcome == Released and invariant)
    .then(releaseNightly({ hour: 9, scheduled: false })).expect(state.seen.outcome == Quiet and invariant)

  // fraktor-added: each negative control breaks the contract.
  run mutantBangOnlyTest = init
    .then(write({ word: Fix, form: Plain, bang: false, body: Spaced }))
    .then(mutantBangOnly).expect(not(contractHolds(state.seen)))

  // fraktor-added: a wrong start leaves out the first commit of the side branch.
  run mutantTopoOrderTest = init
    .then(releaseMilestone).then(mergeSide({ kind: Milestone }))
    .then(mutantTopoOrder).expect(not(contractHolds(state.seen)))

  // fraktor-added: a wrong start leaves out the commits of the nightly.
  run mutantNightlyStartTest = init
    .then(releaseNightly({ hour: 12, scheduled: false }))
    .then(mutantNightlyStart).expect(not(contractHolds(state.seen)))

  // fraktor-added: a nightly of 0.0.0 breaks the contract.
  run mutantReleasesZeroTest = init
    .then(setVersion({ version: Zero }))
    .then(mutantReleasesZero).expect(not(contractHolds(state.seen)))

  // fraktor-added: a warning at 0.0.1 breaks the contract.
  run mutantSkipsPatchTest = init
    .then(setVersion({ version: Patch }))
    .then(mutantSkipsPatch).expect(not(contractHolds(state.seen)))
}
