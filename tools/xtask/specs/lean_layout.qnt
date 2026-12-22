// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// The rules of `xtask lean-layout` (#2224): the group and the directory of a Lean target, the owner
// of a Lean file, and the result of a whole run. Every input is one of `caseCount` cases. `init`
// picks any case, so one step checks them all; `first` starts the replay at case 0, and `step`
// visits the cases in order.
module lean_layout {
  pure val rustPaths = ["crates/a/src/x.rs", "examples/src/y.rs", "tools/z/src/*"]
  pure val declared = ["", "product", "tooling", "examples", "other"]
  pure val srcDirs = ["product", "tooling/ledger-domain", "examples", "", "products", "product/../tooling"]

  // The group whose directory holds a source directory. The last three are inside none.
  pure def directoryGroup(srcDir: str): str =
    if (srcDir == "product") "product"
    else if (srcDir == "tooling/ledger-domain") "tooling"
    else if (srcDir == "examples") "examples"
    else "none"

  pure val targetCases = 240
  pure val fileCases = 12
  pure val runCases = 4
  pure val caseCount = targetCases + fileCases + runCases

  type Case = {
    kind: str,
    product: bool, examples: bool, tooling: bool, group: str, srcDir: str,
    owners: int, libraryRoot: bool, listed: bool,
    targets: int, faults: int,
  }

  pure val blank: Case = {
    kind: "", product: false, examples: false, tooling: false, group: "", srcDir: "",
    owners: 0, libraryRoot: false, listed: false, targets: 0, faults: 0,
  }

  pure def caseAt(i: int): Case =
    if (i < targetCases) {
      ...blank,
      kind: "target",
      product: i % 2 == 1,
      examples: (i / 2) % 2 == 1,
      tooling: (i / 4) % 2 == 1,
      group: declared[(i / 8) % 5],
      srcDir: srcDirs[i / 40],
    }
    else if (i < targetCases + fileCases) {
      val j = i - targetCases
      { ...blank, kind: "file", owners: j % 3, libraryRoot: (j / 3) % 2 == 1, listed: j / 6 == 1 }
    }
    else {
      val j = i - targetCases - fileCases
      { ...blank, kind: "run", targets: j % 2, faults: j / 2 }
    }

  pure def rustGroups(c: Case): Set[str] =
    Set(("product", c.product), ("examples", c.examples), ("tooling", c.tooling))
      .filter(g => g._2).map(g => g._1)

  pure def place(group: str, srcDir: str): str =
    if (directoryGroup(srcDir) == group) "placed" else "wrong-directory"

  pure def targetVerdict(c: Case): str = {
    val groups = rustGroups(c)
    if (groups.size() > 1) "mixed-groups"
    else if (groups.size() == 0) {
      if (c.group == "") "missing-group"
      else if (c.group == "other") "unknown-group"
      else place(c.group, c.srcDir)
    }
    else if (c.group != "") "redundant-group"
    else if (groups.forall(g => place(g, c.srcDir) == "placed")) "placed"
    else "wrong-directory"
  }

  pure def fileVerdict(c: Case): str =
    if (c.owners == 1) "owned"
    else if (c.owners > 1) "several-owners"
    else if (c.libraryRoot and c.listed) "shared"
    else if (c.libraryRoot) "unlisted"
    else "no-owner"

  pure def verdict(c: Case): str =
    if (c.kind == "target") targetVerdict(c)
    else if (c.kind == "file") fileVerdict(c)
    else if (c.targets > 0 and c.faults == 0) "pass"
    else "fail"

  var index: int
  var input: Case
  var result: str

  action visit(i: int): bool = {
    val c = caseAt(i)
    all { index' = i, input' = c, result' = verdict(c) }
  }

  action init = {
    nondet i = 0.to(caseCount - 1).oneOf()
    visit(i)
  }
  action first = visit(0)
  action step = visit((index + 1) % caseCount)

  // A placed target has one group, named by its Rust paths or declared, and lives in its directory.
  val placedIsUnambiguous = (input.kind == "target" and result == "placed") implies and {
    rustGroups(input).union(if (input.group == "") Set() else Set(input.group)) == Set(directoryGroup(input.srcDir)),
    (input.group == "") iff (rustGroups(input).size() == 1),
  }
  // A file without exactly one owner passes only as a listed root of a library without a target.
  val fileHasOneOwner = (input.kind == "file" and result.in(Set("owned", "shared"))) implies or {
    input.owners == 1,
    input.owners == 0 and input.libraryRoot and input.listed,
  }
  val emptyRunFails = (input.kind == "run" and result == "pass") implies (input.targets > 0 and input.faults == 0)

  val safe = placedIsUnambiguous and fileHasOneOwner and emptyRunFails

  run placementTest = visit(1)
    .then(all { assert(result == "placed"), visit(0) })
    .then(all { assert(result == "missing-group"), visit(3) })
    .then(all { assert(result == "mixed-groups"), visit(8) })
    .then(all { assert(result == "placed"), visit(9) })
    .then(all { assert(result == "redundant-group"), visit(32) })
    .then(all { assert(result == "unknown-group"), visit(41) })
    .then(all { assert(result == "wrong-directory"), visit(44) })
    .then(all { assert(result == "placed"), visit(204) })
    .then(all { assert(result == "wrong-directory"), visit(204) })

  run ownerTest = visit(targetCases)
    .then(all { assert(result == "no-owner"), visit(targetCases + 1) })
    .then(all { assert(result == "owned"), visit(targetCases + 2) })
    .then(all { assert(result == "several-owners"), visit(targetCases + 3) })
    .then(all { assert(result == "unlisted"), visit(targetCases + 9) })
    .then(all { assert(result == "shared"), visit(targetCases + fileCases) })
    .then(all { assert(result == "fail"), visit(targetCases + fileCases + 1) })
    .then(all { assert(result == "pass"), visit(targetCases + fileCases + 3) })
    .then(all { assert(result == "fail"), visit(0) })
}
