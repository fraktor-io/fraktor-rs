// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
/// The check that every workflow file has one row in the failure report table (#2235).
///
/// People add and remove workflow files and rows in any order. After each change,
/// `xtask check-workflows` compares the files with the table and names every workflow at fault.
module main_report {
  type Fault = str // "none", "no-row", "no-file" or "repeated"

  /// "fuzz.yml" has a file and a row on main. "unlisted.yml" has neither.
  pure val NAMES = Set("fuzz.yml", "unlisted.yml")
  pure val MAX_ROWS = 2

  /// The workflow files in `.github/workflows`.
  var files: Set[str]
  /// The number of rows about each whole workflow.
  var rows: str -> int
  /// What the check says about each name.
  var faults: str -> Fault
  /// The number of changes so far.
  var changes: int

  /// One name: does its file exist, and how many rows does it have.
  pure def rowFault(fileExists: bool, count: int): Fault =
    if (fileExists)
      if (count == 0) "no-row" else if (count == 1) "none" else "repeated"
    else if (count == 0) "none" else "no-file"

  action check(nextFiles: Set[str], nextRows: str -> int): bool = all {
    files' = nextFiles,
    rows' = nextRows,
    faults' = NAMES.mapBy(n => rowFault(n.in(nextFiles), nextRows.get(n))),
  }

  /// One change that is possible in this state.
  action change(operation: str, name: str): bool = all {
    if (operation == "add-file") not(name.in(files))
    else if (operation == "remove-file") name.in(files)
    else if (operation == "add-row") rows.get(name) < MAX_ROWS
    else rows.get(name) > 0,
    changes' = changes + 1,
    check(
      if (operation == "add-file") files.union(Set(name))
      else if (operation == "remove-file") files.exclude(Set(name))
      else files,
      NAMES.mapBy(n =>
        if (n != name) rows.get(n)
        else if (operation == "add-row") rows.get(n) + 1
        else if (operation == "remove-row") rows.get(n) - 1
        else rows.get(n))
    ),
  }

  action init = all {
    changes' = 0,
    check(Set("fuzz.yml"), Map("fuzz.yml" -> 1, "unlisted.yml" -> 0)),
  }

  /// Every state is at most 5 changes from `init`: "fuzz.yml" needs 2 and "unlisted.yml" 3. The
  /// invariants look at one state, so 5 steps cover the whole model.
  action step = {
    nondet operation = Set("add-file", "remove-file", "add-row", "remove-row").oneOf()
    nondet name = NAMES.oneOf()
    change(operation, name)
  }

  val passes = NAMES.forall(n => faults.get(n) == "none")

  /// The check passes exactly when the names in the table are the workflow files and none repeats.
  val passesOnlyWhenTableMatchesFiles =
    passes iff and {
      NAMES.filter(n => rows.get(n) > 0) == files,
      NAMES.forall(n => rows.get(n) <= 1),
    }

  /// A file without a row, and a row without a file, are named themselves.
  val namesTheWorkflowAtFault = and {
    files.forall(n => rows.get(n) == 0 iff faults.get(n) == "no-row"),
    NAMES.exclude(files).forall(n => rows.get(n) > 0 iff faults.get(n) == "no-file"),
  }

  val safe = passesOnlyWhenTableMatchesFiles and namesTheWorkflowAtFault

  /// The registered replay. The table of the real check is compiled in, so the real check runs in
  /// the states where the rows are those of main.
  pure val SCRIPT = [
    { operation: "add-file", name: "unlisted.yml" },
    { operation: "add-row", name: "unlisted.yml" },
    { operation: "add-row", name: "unlisted.yml" },
    { operation: "remove-file", name: "unlisted.yml" },
    { operation: "remove-row", name: "unlisted.yml" },
    { operation: "remove-row", name: "unlisted.yml" },
    { operation: "remove-file", name: "fuzz.yml" },
    { operation: "add-file", name: "fuzz.yml" },
  ]

  // One choice each: the replay reads its inputs from the choices in the trace.
  action replay = {
    nondet operation = Set(SCRIPT[changes].operation).oneOf()
    nondet name = Set(SCRIPT[changes].name).oneOf()
    change(operation, name)
  }

  run replayTest =
    init.expect(passes)
      .then(replay).expect(faults == Map("fuzz.yml" -> "none", "unlisted.yml" -> "no-row"))
      .then(replay).expect(passes)
      .then(replay).expect(faults == Map("fuzz.yml" -> "none", "unlisted.yml" -> "repeated"))
      .then(replay).expect(faults == Map("fuzz.yml" -> "none", "unlisted.yml" -> "no-file"))
      .then(replay).expect(faults == Map("fuzz.yml" -> "none", "unlisted.yml" -> "no-file"))
      .then(replay).expect(passes)
      .then(replay).expect(faults == Map("fuzz.yml" -> "no-file", "unlisted.yml" -> "none"))
      .then(replay).expect(passes)
}
