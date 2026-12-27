// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
//
// Which rows of `docs/verification/spec-separation.lock` `xtask spec-kind` accepts
// (docs/design/spec-kind.md, section 5, #2745). The command is a tool, and Pekko has no counterpart
// for it.
//
// A pull request edits a tree of two specs and the list. The command compares it with `main`, and
// only a tree that passes is merged. One merge follows the other, as in the merge queue. Before the
// first merge `main` has no list.
//
// A spec is reduced to its shape: what its text and its replay show. The replay
// `tools/xtask/tests/spec_separation_mbt.rs` writes a real spec for each shape and runs the real
// command. How the command reads a text is tested in `tools/xtask/tests/spec_separation.rs`.
module spec_separation {
  import xtask_spec_types.* from "./spec_kind"

  // `specs` maps a path to a shape, `rows` to `none`, `bare`, `reasoned` or `broken`. `list` says
  // whether the file is there, with or without rows.
  type Tree = { specs: str -> str, rows: str -> str, list: bool }
  type Event =
    | Started
    | Wrote({ path: str, shape: str })
    | Listed({ path: str, row: str })
    | RemovedList
    | Merged

  pure val LIST = "docs/verification/spec-separation.lock"
  pure val A = "crates/lib-a/specs/a.qnt"
  pure val B = "crates/lib-a/specs/b.qnt"
  pure val PATHS = Set(A, B)
  pure val ROWS = Set("none", "bare", "reasoned", "broken")
  pure val NO_ROWS = Map(A -> "none", B -> "none")

  // What the command finds in a spec of each shape.
  pure val SHAPES: str -> Set[str] = Map(
    "absent" -> Set(),
    "separated" -> Set(),
    "unseen" -> Set("STATE_NOT_SEEN"),
    "uncited" -> Set("NO_PEKKO_LINES"),
    "hidden" -> Set("HIDDEN_ITEM"),
    "hidden-unseen" -> Set("HIDDEN_ITEM", "STATE_NOT_SEEN"),
    "in-crate" -> Set("INTERFACE_REPLAY_IN_CRATE"),
    "through-tool" -> Set("INTERFACE_REPLAY_OFF_SURFACE"),
    "open-boundary" -> Set("NO_CONTRACT_FORM"),
    "loose-model" -> Set("NO_CONTRACT_ABOVE"),
    "caution" -> Set("CAUTION_NOT_APPROVED"),
    "hidden-caution" -> Set("HIDDEN_ITEM", "CAUTION_NOT_APPROVED"),
    "undeclared" -> Set("KIND_UNDECLARED"),
    "unreadable" -> Set("SPEC_KIND_INPUT"),
  )
  pure val HINTS = Set("STATE_NOT_SEEN", "NO_PEKKO_LINES")
  pure val ERRORS = Set("CAUTION_NOT_APPROVED", "KIND_UNDECLARED", "SPEC_KIND_INPUT")

  pure def findings(t: Tree, p: str): Set[str] = SHAPES.get(t.specs.get(p))
  pure def certain(t: Tree, p: str): Set[str] = findings(t, p).exclude(HINTS).exclude(ERRORS)
  pure def errors(t: Tree, p: str): Set[str] = findings(t, p).intersect(ERRORS)

  // The rules, for one spec and its row in `t` against `base`.
  pure def codesAt(t: Tree, base: Tree, p: str): Set[str] = {
    val row = t.rows.get(p)
    val before = base.rows.get(p)
    val isNew = base.specs.get(p) == "absent"
    if (errors(t, p) != Set()) errors(t, p).union(if (row == "none") certain(t, p) else Set())
    else if (row == "broken") Set()
    else if (row == "none" and certain(t, p) != Set()) certain(t, p)
    else if (row == "none") if (findings(t, p) != Set() and before != "none") Set("ROW_REMOVED") else Set()
    else if (findings(t, p) == Set()) Set("ROW_UNUSED")
    else if (not(base.list)) Set()
    else if (before == "none" and not(isNew)) Set("ROW_ADDED")
    else if (row == "bare" and (isNew or before == "reasoned")) Set("REASON_MISSING")
    else Set()
  }

  pure def at(p: str, codes: Set[str]): Set[Finding] = codes.map(c => { code: c, path: p })

  // The errors of one run: for each spec, for a line of the list in no known form, for the list.
  pure def reported(t: Tree, base: Tree): Set[Finding] =
    PATHS.map(p => at(p, codesAt(t, base, p))).flatten()
      .union(at(LIST, if (PATHS.exists(p => t.rows.get(p) == "broken")) Set("SPEC_KIND_INPUT") else Set()))
      .union(at(LIST, if (base.list and not(t.list)) Set("LIST_GONE") else Set()))

  // The warnings of one run: the findings behind every row that is accepted.
  pure def warnings(t: Tree, base: Tree): Set[Finding] =
    PATHS.filter(p => Set("bare", "reasoned").contains(t.rows.get(p)) and codesAt(t, base, p) == Set())
      .map(p => at(p, findings(t, p))).flatten()

  // `main` has no row before it has a list. After that it passes against itself.
  pure def canBeMain(t: Tree): bool = if (t.list) reported(t, t) == Set() else t.rows == NO_ROWS

  var tree: Tree
  var main: Tree
  var report: Set[Finding]
  var warned: Set[Finding]
  var passes: bool
  var event: Event
  // The history of `main`: the specs it has had without a row ever since it has a list, and
  // whether it has had one.
  var unlisted: Set[str]
  var hadList: bool

  pure def unlistedIn(t: Tree): Set[str] =
    PATHS.filter(p => t.list and t.specs.get(p) != "absent" and t.rows.get(p) == "none")

  action init = {
    val first = { specs: Map(A -> "hidden", B -> "absent"), rows: NO_ROWS, list: false }
    all {
      tree' = first,
      main' = first,
      report' = reported(first, first),
      warned' = Set(),
      passes' = false,
      event' = Started,
      unlisted' = Set(),
      hadList' = false,
    }
  }

  // Any tree on top of any `main` that can come about, for the proof by induction below.
  action anyStart = {
    nondet specOfA = SHAPES.keys().oneOf()
    nondet specOfB = SHAPES.keys().oneOf()
    nondet rowOfA = ROWS.oneOf()
    nondet rowOfB = ROWS.oneOf()
    nondet hasList = Set(true, false).oneOf()
    nondet mainOfA = SHAPES.keys().oneOf()
    nondet mainOfB = SHAPES.keys().oneOf()
    nondet mainRowOfA = ROWS.oneOf()
    nondet mainRowOfB = ROWS.oneOf()
    nondet mainHasList = Set(true, false).oneOf()
    val t = { specs: Map(A -> specOfA, B -> specOfB), rows: Map(A -> rowOfA, B -> rowOfB), list: hasList }
    val base =
      { specs: Map(A -> mainOfA, B -> mainOfB), rows: Map(A -> mainRowOfA, B -> mainRowOfB), list: mainHasList }
    all {
      t.list or t.rows == NO_ROWS,
      canBeMain(base),
      tree' = t,
      main' = base,
      report' = reported(t, base),
      warned' = warnings(t, base),
      passes' = (reported(t, base) == Set()),
      event' = Started,
      unlisted' = unlistedIn(base),
      hadList' = base.list,
    }
  }

  action edit(t: Tree, what: Event): bool = all {
    tree' = t,
    main' = main,
    report' = reported(t, main),
    warned' = warnings(t, main),
    passes' = (reported(t, main) == Set()),
    event' = what,
    unlisted' = unlisted,
    hadList' = hadList,
  }

  action writeSpec(p: str, shape: str): bool = all {
    tree.specs.get(p) != shape,
    edit({ ...tree, specs: tree.specs.set(p, shape) }, Wrote({ path: p, shape: shape })),
  }

  // `none` deletes the row and keeps the file.
  action writeRow(p: str, row: str): bool = all {
    tree.rows.get(p) != row,
    edit({ ...tree, rows: tree.rows.set(p, row), list: true }, Listed({ path: p, row: row })),
  }

  action removeList = all {
    tree.list,
    edit({ ...tree, rows: NO_ROWS, list: false }, RemovedList),
  }

  action merge = all {
    passes,
    tree' = tree,
    main' = tree,
    report' = reported(tree, tree),
    warned' = warnings(tree, tree),
    passes' = (reported(tree, tree) == Set()),
    event' = Merged,
    unlisted' = unlistedIn(tree).union(unlisted.filter(p => tree.specs.get(p) != "absent")),
    hadList' = (hadList or tree.list),
  }

  action step = {
    nondet p = PATHS.oneOf()
    nondet shape = SHAPES.keys().oneOf()
    nondet row = ROWS.oneOf()
    any {
      writeSpec(p, shape),
      writeRow(p, row),
      removeList,
      merge,
    }
  }

  // A spec that `main` has had without a row never gets one, however many changes are merged.
  val noRowForASpecOfMain = unlisted.forall(p => main.rows.get(p) == "none")
  // The list stays once it is there.
  val theListStays = (hadList implies main.list)
  // A change that touches nothing passes on every `main` that has the list.
  val everyMainPasses = canBeMain(main)
  // A spec with a certain finding passes only with a row.
  val certainNeedsARow =
    passes implies PATHS.forall(p => certain(tree, p) != Set() implies tree.rows.get(p) != "none")
  // A row whose finding or whose spec is gone does not pass.
  val everyRowStandsForAFinding =
    passes implies PATHS.forall(p => tree.rows.get(p) != "none" implies
      (tree.specs.get(p) != "absent" and findings(tree, p) != Set()))
  // No row excuses a header, or a difference from Pekko.
  val noRowExcusesAnError = passes implies PATHS.forall(p => errors(tree, p) == Set())
  // A row without a reason is as old as the list: the reason of a new row stays with it.
  val everyLaterRowSaysWhy =
    (passes and main.list) implies PATHS.forall(p => tree.rows.get(p) == "bare" implies main.rows.get(p) == "bare")
  // A row goes only together with the last finding.
  val aRowGoesWithItsFindings =
    passes implies PATHS.forall(p =>
      (main.rows.get(p) != "none" and tree.rows.get(p) == "none") implies findings(tree, p) == Set())
  // Names alone stop no new spec.
  val hintsStopNoNewSpec =
    PATHS.forall(p =>
      (main.specs.get(p) == "absent" and tree.rows.get(p) == "none" and findings(tree, p).subseteq(HINTS))
        implies not(report.exists(f => f.path == p)))
  // What cannot be separated at once goes in with a reason.
  val aReasonLetsANewSpecPass =
    PATHS.forall(p =>
      (main.specs.get(p) == "absent" and tree.rows.get(p) == "reasoned" and errors(tree, p) == Set()
        and findings(tree, p) != Set())
        implies not(report.exists(f => f.path == p)))
  // Every row that passes prints a warning.
  val everyRowWarns =
    passes implies PATHS.forall(p => (tree.rows.get(p) != "none") iff warned.exists(f => f.path == p))
  // The command fails exactly when it reports an error.
  val passesIffClean = (passes iff report == Set())

  val invariant = and {
    noRowForASpecOfMain,
    theListStays,
    everyMainPasses,
    certainNeedsARow,
    everyRowStandsForAFinding,
    noRowExcusesAnError,
    everyLaterRowSaysWhy,
    aRowGoesWithItsFindings,
    hintsStopNoNewSpec,
    aReasonLetsANewSpecPass,
    everyRowWarns,
    passesIffClean,
  }

  run firstListTest =
    init
      .then(writeRow(A, "bare"))
      .then(merge)
      .then(writeSpec(B, "loose-model"))
      .then(writeRow(B, "bare"))
      .then(writeRow(B, "reasoned"))
      .then(merge)
      .then(writeRow(B, "bare"))
      .then(writeRow(B, "none"))
      .then(writeSpec(B, "separated"))
      .then(merge)
      .expect(passes and invariant)

  run shrinkingListTest =
    init
      .then(writeRow(A, "bare"))
      .then(merge)
      .then(writeSpec(A, "separated"))
      .then(writeRow(A, "none"))
      .then(merge)
      .then(writeSpec(A, "hidden"))
      .then(writeRow(A, "reasoned"))
      .then(writeSpec(A, "absent"))
      .then(writeRow(A, "none"))
      .then(merge)
      .then(writeSpec(A, "in-crate"))
      .then(writeRow(A, "reasoned"))
      .expect(passes and invariant)

  run hintsTest =
    init
      .then(writeSpec(A, "unseen"))
      .then(writeRow(A, "bare"))
      .then(merge)
      .then(writeRow(A, "none"))
      .then(writeRow(A, "bare"))
      .then(writeSpec(B, "uncited"))
      .then(merge)
      .then(writeRow(B, "reasoned"))
      .then(writeRow(B, "none"))
      .expect(passes and invariant)

  run errorsTest =
    init
      .then(writeRow(A, "bare"))
      .then(merge)
      .then(writeSpec(B, "caution"))
      .then(writeRow(B, "reasoned"))
      .then(writeSpec(B, "hidden-caution"))
      .then(writeRow(B, "none"))
      .then(writeSpec(B, "undeclared"))
      .then(writeSpec(B, "unreadable"))
      .then(writeSpec(B, "absent"))
      .expect(passes and invariant)

  run brokenRowTest =
    init
      .then(writeRow(A, "broken"))
      .then(writeRow(A, "bare"))
      .then(merge)
      .then(writeRow(A, "broken"))
      .then(writeRow(A, "reasoned"))
      .expect(passes and invariant)

  run listGoneTest =
    init
      .then(writeRow(A, "bare"))
      .then(merge)
      .then(removeList)
      .then(writeRow(A, "bare"))
      .then(writeSpec(A, "separated"))
      .then(writeRow(A, "none"))
      .then(merge)
      .then(removeList)
      .expect(not(passes) and invariant)

  run shapesTest =
    init
      .then(writeRow(A, "bare"))
      .then(merge)
      .then(writeSpec(B, "open-boundary"))
      .then(writeRow(B, "reasoned"))
      .then(writeSpec(B, "through-tool"))
      .then(writeSpec(B, "hidden-unseen"))
      .then(writeSpec(B, "unseen"))
      .then(writeSpec(B, "uncited"))
      .then(merge)
      .expect(passes and invariant)
}

// One step from every state that satisfies the invariant: the proof covers any number of changes.
module spec_separation_induction {
  import spec_separation as separation

  action init = separation::anyStart
  action step = separation::step
  val invariant = separation::invariant
}
