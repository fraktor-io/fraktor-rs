// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// Content-aware PR Quint spec selection (Refs #1352, #2228):
// - Specs whose non-comment content or transitive imports changed, whose registration changed
//   in anything other than `spec`, that cannot be read or compared, or that are touched while
//   not covered by `ci.yml`'s typecheck run the full check.
// - Touched, typecheck-covered specs whose comment-stripped content, transitive imports, and
//   registration (excluding `spec`) match a same-filename base spec covered by the same check
//   run `quint typecheck` only.
// - Untouched unchanged specs, deleted specs, and non-target files run nothing.
module quint_pr_specs {
  // One candidate path between base and head, numbered by `id` within its pull request.
  // place:
  //   spec    target spec (crate specs/*.qnt in ci.yml; registered spec in quint-verify-pr)
  //   nested  a .qnt in a directory under crates/<crate>/specs
  //   tools   a .qnt outside crates when running crate-spec mode
  //   hidden  crates/<crate>/specs/.<name>.qnt
  //   other   a file that is not a .qnt
  // present: exists at head (false when deleted).
  // touched: spec path, own file, transitive import, or registration was touched in the diff.
  // comparable: all inputs (base tree, head file, transitive imports, lexing, registration) readable.
  // contentMatchesBase: comment-stripped content + transitive imports match a same-filename base spec
  //   covered by the same check.
  // registrationMatchesBase: registration (excluding `spec`) matches that base spec.
  // typecheckCovered: whether `ci.yml` typechecks this spec when reduced to typecheck-only.
  type Change = {
    id: int,
    place: str,
    present: bool,
    touched: bool,
    comparable: bool,
    contentMatchesBase: bool,
    registrationMatchesBase: bool,
    typecheckCovered: bool,
  }

  // base: git can diff base against head.
  // typecheckOk: `quint typecheck` exits 0.
  // scriptOk: `scripts/quint-check-specs.sh` exits 0.
  type Pr = {
    changes: List[Change],
    base: bool,
    typecheckOk: bool,
    scriptOk: bool,
  }

  var index: int
  var lastPr: Pr
  var lastFull: Set[int]
  var lastTypecheck: Set[int]
  var lastRanTypecheck: bool
  var lastRanFull: bool
  var lastExit: int

  pure def isFull(c: Change): bool =
    c.place == "spec" and c.present and (
      not(c.comparable)
      or not(c.contentMatchesBase)
      or not(c.registrationMatchesBase)
      or (c.touched and not(c.typecheckCovered))
    )

  pure def isTypecheck(c: Change): bool =
    c.place == "spec"
    and c.present
    and c.comparable
    and c.contentMatchesBase
    and c.registrationMatchesBase
    and c.touched
    and c.typecheckCovered

  pure def fullSelection(pr: Pr): Set[int] =
    if (pr.base) pr.changes.select(c => isFull(c)).foldl(Set(), (s, c) => s.union(Set(c.id))) else Set()

  pure def typecheckSelection(pr: Pr): Set[int] =
    if (pr.base) pr.changes.select(c => isTypecheck(c)).foldl(Set(), (s, c) => s.union(Set(c.id))) else Set()

  pure def mkChange(
    id: int,
    place: str,
    present: bool,
    touched: bool,
    comparable: bool,
    contentMatchesBase: bool,
    registrationMatchesBase: bool,
    typecheckCovered: bool
  ): Change = {
    id: id,
    place: place,
    present: present,
    touched: touched,
    comparable: comparable,
    contentMatchesBase: contentMatchesBase,
    registrationMatchesBase: registrationMatchesBase,
    typecheckCovered: typecheckCovered,
  }

  pure val prs: List[Pr] = [
    // 0: empty diff
    { changes: [], base: true, typecheckOk: true, scriptOk: true },
    // 1: non-spec file only
    { changes: [mkChange(0, "other", true, true, true, false, true, true)], base: true, typecheckOk: true, scriptOk: true },
    // 2: content-changed spec -> full
    { changes: [mkChange(0, "spec", true, true, true, false, true, true)], base: true, typecheckOk: true, scriptOk: true },
    // 3: moved or comment-only crate spec (same content & reg) -> typecheck only
    { changes: [mkChange(0, "spec", true, true, true, true, true, true)], base: true, typecheckOk: true, scriptOk: true },
    // 4: registration non-path change (content unchanged) -> full
    { changes: [mkChange(0, "spec", true, true, true, true, false, true)], base: true, typecheckOk: true, scriptOk: true },
    // 5: uncomparable (unterminated comment/string or unreadable) -> full
    { changes: [mkChange(0, "spec", true, true, false, true, true, true)], base: true, typecheckOk: true, scriptOk: true },
    // 6: untouched unchanged spec -> skip
    { changes: [mkChange(0, "spec", true, false, true, true, true, true)], base: true, typecheckOk: true, scriptOk: true },
    // 7: deleted spec -> nothing
    { changes: [mkChange(0, "spec", false, true, true, false, true, true)], base: true, typecheckOk: true, scriptOk: true },
    // 8: nested / tools / hidden -> nothing
    {
      changes: [
        mkChange(0, "nested", true, true, true, false, true, true),
        mkChange(1, "tools", true, true, true, false, true, false),
        mkChange(2, "hidden", true, true, true, false, true, true),
      ],
      base: true,
      typecheckOk: true,
      scriptOk: true,
    },
    // 9: mixed PR (full + typecheck + reg-full + uncomparable-full + skip + deleted + outside)
    {
      changes: [
        mkChange(0, "spec", true, true, true, false, true, true),
        mkChange(1, "spec", true, true, true, true, true, true),
        mkChange(2, "spec", true, true, true, true, false, true),
        mkChange(3, "spec", true, true, false, true, true, true),
        mkChange(4, "spec", true, false, true, true, true, true),
        mkChange(5, "spec", false, true, true, false, true, true),
        mkChange(6, "other", true, true, true, false, true, true),
      ],
      base: true,
      typecheckOk: true,
      scriptOk: true,
    },
    // 10: typecheck fails -> exit 1, full script not run
    {
      changes: [
        mkChange(0, "spec", true, true, true, false, true, true),
        mkChange(1, "spec", true, true, true, true, true, true),
      ],
      base: true,
      typecheckOk: false,
      scriptOk: true,
    },
    // 11: full script fails -> exit 1
    { changes: [mkChange(0, "spec", true, true, true, false, true, true)], base: true, typecheckOk: true, scriptOk: false },
    // 12: unreadable base -> exit 1, runs nothing
    { changes: [mkChange(0, "spec", true, true, true, false, true, true)], base: false, typecheckOk: true, scriptOk: true },
    // 13: importer whose imported library's content changed -> both full
    {
      changes: [
        mkChange(0, "spec", true, true, true, false, true, true),
        mkChange(1, "spec", true, true, true, false, true, true),
      ],
      base: true,
      typecheckOk: true,
      scriptOk: true,
    },
    // 14: importer whose imported library only moved (updated import path, same content) -> both typecheck
    {
      changes: [
        mkChange(0, "spec", true, true, true, true, true, true),
        mkChange(1, "spec", true, true, true, true, true, true),
      ],
      base: true,
      typecheckOk: true,
      scriptOk: true,
    },
    // 15: touched spec not covered by ci.yml typecheck (e.g. registered tools spec) -> full, never typecheck
    {
      changes: [mkChange(0, "spec", true, true, true, true, true, false)],
      base: true,
      typecheckOk: true,
      scriptOk: true,
    },
  ]

  action init = all {
    index' = 0,
    lastPr' = { changes: [], base: true, typecheckOk: true, scriptOk: true },
    lastFull' = Set(),
    lastTypecheck' = Set(),
    lastRanTypecheck' = false,
    lastRanFull' = false,
    lastExit' = -1,
  }

  action apply(pr: Pr): bool = {
    val full = fullSelection(pr)
    val tc = typecheckSelection(pr)
    val ranTc = tc != Set()
    val ranFull = full != Set() and (not(ranTc) or pr.typecheckOk)
    val exitCode =
      if (not(pr.base)) 1
      else if (ranTc and not(pr.typecheckOk)) 1
      else if (ranFull and not(pr.scriptOk)) 1
      else 0
    all {
      index' = index + 1,
      lastPr' = pr,
      lastFull' = full,
      lastTypecheck' = tc,
      lastRanTypecheck' = ranTc,
      lastRanFull' = ranFull,
      lastExit' = exitCode,
    }
  }

  action step = {
    nondet k = 0.to(prs.length() - 1).oneOf()
    apply(prs[k])
  }

  action replay = apply(prs[index % prs.length()])

  // Only present target specs are ever selected for full check or typecheck.
  val onlyTargetSpecs = and {
    lastFull.forall(i => lastPr.changes.foldl(false, (found, c) =>
      found or (c.id == i and c.place == "spec" and c.present))),
    lastTypecheck.forall(i => lastPr.changes.foldl(false, (found, c) =>
      found or (c.id == i and c.place == "spec" and c.present))),
  }

  // Full and typecheck selections are disjoint.
  val disjointSelections = lastFull.intersect(lastTypecheck) == Set()

  // Every present spec whose content or transitive imports changed is checked in full
  // and is never reduced to typecheck.
  val everyChangedContentOrImportIsFull = lastPr.base implies lastPr.changes.foldl(true, (acc, c) =>
    acc and (
      (c.place == "spec" and c.present and not(c.contentMatchesBase))
        implies (lastFull.contains(c.id) and not(lastTypecheck.contains(c.id)))
    ))

  // Every present spec whose registration changed in anything other than path is checked in full.
  val everyChangedRegistrationIsFull = lastPr.base implies lastPr.changes.foldl(true, (acc, c) =>
    acc and (
      (c.place == "spec" and c.present and not(c.registrationMatchesBase))
        implies (lastFull.contains(c.id) and not(lastTypecheck.contains(c.id)))
    ))

  // Every present spec that cannot be read or compared fails closed to a full check.
  val everyUncomparableIsFull = lastPr.base implies lastPr.changes.foldl(true, (acc, c) =>
    acc and (
      (c.place == "spec" and c.present and not(c.comparable))
        implies (lastFull.contains(c.id) and not(lastTypecheck.contains(c.id)))
    ))

  // Every touched present spec not covered by ci.yml's typecheck is checked in full, never reduced.
  val everyUncoveredTouchedIsFull = lastPr.base implies lastPr.changes.foldl(true, (acc, c) =>
    acc and (
      (c.place == "spec" and c.present and c.touched and not(c.typecheckCovered))
        implies (lastFull.contains(c.id) and not(lastTypecheck.contains(c.id)))
    ))

  // Every touched, typecheck-covered present spec whose content, imports, and registration match base gets typecheck.
  val everyUnchangedTouchedIsTypecheck = lastPr.base implies lastPr.changes.foldl(true, (acc, c) =>
    acc and (
      (c.place == "spec" and c.present and c.comparable and c.contentMatchesBase and c.registrationMatchesBase and c.touched and c.typecheckCovered)
        implies (lastTypecheck.contains(c.id) and not(lastFull.contains(c.id)))
    ))

  // An untouched, comparable, unchanged spec is neither full-checked nor typechecked.
  val untouchedUnchangedNotSelected = lastPr.changes.foldl(true, (acc, c) =>
    acc and (
      (c.place == "spec" and c.present and c.comparable and c.contentMatchesBase and c.registrationMatchesBase and not(c.touched))
        implies (not(lastFull.contains(c.id)) and not(lastTypecheck.contains(c.id)))
    ))

  // Execution flags match the selections and stop before full when typecheck fails.
  val runsMatchSelections = and {
    lastRanTypecheck iff lastTypecheck != Set(),
    lastRanFull iff (lastFull != Set() and (not(lastRanTypecheck) or lastPr.typecheckOk)),
  }

  // Unreadable base, failed typecheck, or failed full script all exit 1.
  val failClosed = index > 0 implies and {
    not(lastPr.base) implies (lastExit == 1 and not(lastRanTypecheck) and not(lastRanFull)),
    lastExit == 0 iff (
      lastPr.base
        and (not(lastRanTypecheck) or lastPr.typecheckOk)
        and (not(lastRanFull) or lastPr.scriptOk)
    ),
  }

  val safe = and {
    onlyTargetSpecs,
    disjointSelections,
    everyChangedContentOrImportIsFull,
    everyChangedRegistrationIsFull,
    everyUncomparableIsFull,
    everyUncoveredTouchedIsFull,
    everyUnchangedTouchedIsTypecheck,
    untouchedUnchangedNotSelected,
    runsMatchSelections,
    failClosed,
  }

  run noSpecRunsNothingTest =
    init.then(apply(prs[1])).expect(not(lastRanTypecheck) and not(lastRanFull) and lastExit == 0)

  run movedOrCommentOnlyGetsTypecheckOnlyTest =
    init.then(apply(prs[3])).expect(lastRanTypecheck and not(lastRanFull) and lastTypecheck == Set(0) and lastFull == Set() and lastExit == 0)

  run regChangeGetsFullTest =
    init.then(apply(prs[4])).expect(not(lastRanTypecheck) and lastRanFull and lastFull == Set(0) and lastExit == 0)

  run uncomparableGetsFullTest =
    init.then(apply(prs[5])).expect(not(lastRanTypecheck) and lastRanFull and lastFull == Set(0) and lastExit == 0)

  run mixedPrSplitsFullAndTypecheckTest =
    init.then(apply(prs[9])).expect(lastRanTypecheck and lastRanFull and lastFull == Set(0, 2, 3) and lastTypecheck == Set(1) and lastExit == 0)

  run typecheckFailureStopsBeforeFullTest =
    init.then(apply(prs[10])).expect(lastRanTypecheck and not(lastRanFull) and lastExit == 1)

  run unreadableBaseFailsClosedTest =
    init.then(apply(prs[12])).expect(not(lastRanTypecheck) and not(lastRanFull) and lastExit == 1)

  run uncoveredTouchedNeverReducedTest =
    init.then(apply(prs[15])).expect(not(lastRanTypecheck) and lastRanFull and lastFull == Set(0) and lastTypecheck == Set() and lastExit == 0)
}
