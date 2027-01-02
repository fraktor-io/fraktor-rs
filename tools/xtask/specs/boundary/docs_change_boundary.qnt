// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// Which changed paths are documentation, and when a whole change is documentation alone (#3635).
//
// The rules are those of section 3 of docs/design/ci-md-only-skip-design.md. A path is the list of
// its directories and a file name of two parts, because Quint does not look inside a string. Lean
// proves the contract of a single path for every path, regular file or not, in
// tools/lean/tooling/DocsChange/Proofs.lean. The walks sample it, and only they cover a change of
// several paths.
//
// Out of scope: a `Cargo.toml` or `Cargo.lock` of the two site trees. The rules take it for
// documentation, but the selector reads every manifest as code before it asks them.
//
// Pekko: no counterpart.
module docs_change_rules {
  // fraktor-added: `suffix` is the part of the file name from its last dot, or empty.
  type Path = { directories: List[str], stem: str, suffix: str }

  // fraktor-added: what a path is in the tree of a commit.
  type File = RegularFile | SymbolicLink | Submodule

  // fraktor-added: one path of a change.
  type Changed = { path: Path, file: File }

  // fraktor-added: a changed path, and whether the classifier takes it for documentation.
  type Answer = { changed: Changed, documentation: bool }

  // fraktor-added: the answers for the paths of one change, and whether the whole change is
  // documentation alone.
  type Contract = { answers: Set[Answer], docsOnly: bool }

  // fraktor-added: `path` is somewhere below `directory`.
  pure def isBelow(path: Path, directory: List[str]): bool = and {
    path.directories.length() >= directory.length(),
    directory.indices().forall(i => path.directories[i] == directory[i]),
  }

  // fraktor-added: `path` goes through a directory `name` that is not at the root.
  pure def goesThrough(path: Path, name: str): bool =
    path.directories.indices().exists(i => i > 0 and path.directories[i] == name)

  // fraktor-added: text, or an image that a text shows.
  pure def isTextOrImage(path: Path): bool = path.suffix.in(Set(".md", ".png"))

  // fraktor-added: the two trees whose own workflow checks them.
  pure def isInSite(path: Path): bool =
    isBelow(path, ["website"]) or isBelow(path, ["tools", "doc-semantic-verify"])

  // fraktor-added: the two pages that a test reads.
  pure def isTestPage(path: Path): bool = and {
    path.directories == ["docs", "design"],
    path.stem.in(Set("spec-kind", "spec-kind.ja")),
    path.suffix == ".md",
  }

  // fraktor-added: where a build or a test may read any file, its text files included.
  pure def isInCode(path: Path): bool = or {
    isBelow(path, ["crates"]),
    isBelow(path, ["tools"]) and (goesThrough(path, "src") or goesThrough(path, "tests")),
  }

  // fraktor-added: the data of the ledger, by its full name alone.
  pure def isLedgerData(path: Path): bool =
    path == { directories: ["ledger"], stem: "nodes", suffix: ".yaml" }

  // fraktor-added: the owners of the code.
  pure def isCodeOwners(path: Path): bool =
    path == { directories: [".github"], stem: "CODEOWNERS", suffix: "" }

  // fraktor-added: the directories of `.github/` that a workflow executes.
  pure def isGithubCode(path: Path): bool =
    isBelow(path, [".github", "actions"]) or isBelow(path, [".github", "tests"])

  // fraktor-added: a form for a new issue.
  pure def isIssueForm(path: Path): bool =
    isBelow(path, [".github", "ISSUE_TEMPLATE"]) and path.suffix.in(Set(".yaml", ".yml"))

  // fraktor-added: a documentation path satisfies one of six rules, each complete in itself, so no
  // order between them matters. `Accepted` and `Docs` in DocsChange/Spec.lean say the same.
  pure def isAccepted(changed: Changed): bool = {
    val path = changed.path
    and {
      changed.file == RegularFile,
      or {
        isLedgerData(path),
        isInSite(path) and path.suffix != ".qnt",
        isCodeOwners(path),
        isBelow(path, [".github"]) and path.suffix == ".md" and not(isGithubCode(path)),
        isIssueForm(path),
        and {
          isTextOrImage(path),
          not(isTestPage(path)),
          not(isInSite(path)),
          not(isBelow(path, [".github"])),
          not(isInCode(path)),
        },
      },
    }
  }

  // fraktor-added: every answer follows the rules, and a change is documentation alone when it has
  // a path and each of its paths is documentation.
  pure def contractHolds(c: Contract): bool = and {
    c.answers.forall(a => a.documentation == isAccepted(a.changed)),
    c.docsOnly == (c.answers != Set() and c.answers.forall(a => isAccepted(a.changed))),
  }
}

module docs_change_boundary {
  import docs_change_rules.*

  // fraktor-added: the documentation paths, by the rule that accepts them.
  pure val DOCUMENTS: Set[Path] = Set(
    // Text and images at the root and in directories without a rule of their own.
    { directories: [], stem: "README", suffix: ".md" },
    { directories: [], stem: "", suffix: ".md" },
    { directories: ["docs", "guides"], stem: "testing.ja", suffix: ".md" },
    { directories: ["docs", "design"], stem: "spec-layout", suffix: ".md" },
    { directories: ["docs", "assets"], stem: "logo", suffix: ".png" },
    { directories: ["examples"], stem: "README", suffix: ".md" },
    { directories: ["scripts"], stem: "README", suffix: ".md" },
    // Near `crates/`, and outside the sources and the tests of a tool.
    { directories: ["cratesx"], stem: "README", suffix: ".md" },
    { directories: ["docs", "crates"], stem: "README", suffix: ".md" },
    { directories: ["docs", "src"], stem: "page", suffix: ".md" },
    { directories: ["tools", "xtask"], stem: "README", suffix: ".md" },
    // The ledger.
    { directories: ["ledger"], stem: "nodes", suffix: ".yaml" },
    { directories: ["ledger"], stem: "README", suffix: ".md" },
    // The two site trees, their sources and tests included.
    { directories: ["website"], stem: "package", suffix: ".json" },
    { directories: ["website", "src"], stem: "index", suffix: ".tsx" },
    { directories: ["tools", "doc-semantic-verify", "src"], stem: "main", suffix: ".rs" },
    { directories: ["tools", "doc-semantic-verify", "tests"], stem: "page", suffix: ".md" },
    // The documents of `.github/`.
    { directories: [".github"], stem: "CODEOWNERS", suffix: "" },
    { directories: [".github"], stem: "pull_request_template", suffix: ".md" },
    { directories: [".github", "workflows"], stem: "README", suffix: ".md" },
    { directories: [".github", "ISSUE_TEMPLATE"], stem: "bug_report", suffix: ".md" },
    { directories: [".github", "ISSUE_TEMPLATE"], stem: "config", suffix: ".yml" },
    { directories: [".github", "ISSUE_TEMPLATE"], stem: "feature", suffix: ".yaml" }
  )

  // fraktor-added: every other kind of path, by the rule that it misses.
  pure val OTHERS: Set[Path] = Set(
    // No path at all, and names at the root without the right suffix.
    { directories: [], stem: "", suffix: "" },
    { directories: [], stem: "README", suffix: "" },
    { directories: [], stem: "README", suffix: ".MD" },
    { directories: [], stem: "README.md", suffix: ".rs" },
    { directories: [], stem: "website", suffix: "" },
    { directories: [], stem: "Cargo", suffix: ".toml" },
    { directories: ["docs", "assets"], stem: "logo", suffix: ".svg" },
    { directories: ["scripts"], stem: "check_pr", suffix: ".sh" },
    // The two pages that a test reads.
    { directories: ["docs", "design"], stem: "spec-kind", suffix: ".md" },
    { directories: ["docs", "design"], stem: "spec-kind.ja", suffix: ".md" },
    // Code, the texts and images beside it included.
    { directories: ["crates", "actor", "kernel"], stem: "README", suffix: ".md" },
    { directories: ["crates", "actor", "kernel", "src"], stem: "lib", suffix: ".rs" },
    { directories: ["tools", "xtask", "src"], stem: "notes", suffix: ".md" },
    { directories: ["tools", "syn-check", "tests", "ui"], stem: "logo", suffix: ".png" },
    { directories: ["tools", "src"], stem: "page", suffix: ".md" },
    // Near the ledger data.
    { directories: [], stem: "nodes", suffix: ".yaml" },
    { directories: ["ledger"], stem: "nodes", suffix: ".yml" },
    { directories: ["ledger", "old"], stem: "nodes", suffix: ".yaml" },
    { directories: ["ledger", "tools"], stem: "pekko_baseline", suffix: ".py" },
    // Quint models, and files near the two site trees.
    { directories: ["website", "docs"], stem: "model", suffix: ".qnt" },
    { directories: ["tools", "doc-semantic-verify"], stem: "model", suffix: ".qnt" },
    { directories: ["docs"], stem: "model", suffix: ".qnt" },
    { directories: ["docs", "website"], stem: "package", suffix: ".json" },
    { directories: ["tools", "doc-semantic-verify2"], stem: "main", suffix: ".py" },
    // The workflows, and what they execute.
    { directories: [".github", "workflows"], stem: "ci", suffix: ".yml" },
    { directories: [".github", "actions", "setup"], stem: "README", suffix: ".md" },
    { directories: [".github", "tests"], stem: "README", suffix: ".md" },
    { directories: [".github"], stem: "logo", suffix: ".png" },
    { directories: [".github"], stem: "dependabot", suffix: ".yml" },
    { directories: [".github", "ISSUE_TEMPLATE"], stem: "logo", suffix: ".png" },
    { directories: ["docs"], stem: "CODEOWNERS", suffix: "" }
  )

  // fraktor-added: a page at the root.
  pure val README: Changed =
    { path: { directories: [], stem: "README", suffix: ".md" }, file: RegularFile }

  // fraktor-added: a page below `docs/`.
  pure val GUIDE: Changed =
    { path: { directories: ["docs"], stem: "guide", suffix: ".md" }, file: RegularFile }

  // fraktor-added: a source file of a crate.
  pure val SOURCE: Changed = {
    path: { directories: ["crates", "actor", "kernel", "src"], stem: "lib", suffix: ".rs" },
    file: RegularFile,
  }

  // fraktor-added: one record, whose contract holds the answers for the last change.
  type State = { seen: Contract }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Init
    | Judge({ changes: Set[Changed] })
    | MutantAccept({ changes: Set[Changed] })
    | MutantReject({ changes: Set[Changed] })
    | MutantAnyDocument({ changes: Set[Changed] })

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // fraktor-added: a change without a path is no documentation change.
  pure val initial: State = { seen: { answers: Set(), docsOnly: false } }

  // fraktor-added: a changed regular file.
  pure def regular(path: Path): Changed = { path: path, file: RegularFile }

  // fraktor-added: the answers of `is_docs_path` below `.github/`, in the order of its questions.
  pure def isGithubDocument(path: Path): bool =
    if (isGithubCode(path)) false
    else isCodeOwners(path) or path.suffix == ".md" or isIssueForm(path)

  // fraktor-added: `is_docs_change`, in the order of its questions.
  pure def isDocument(changed: Changed): bool = {
    val path = changed.path
    if (changed.file != RegularFile) false
    else if (isLedgerData(path)) true
    else if (isInSite(path)) path.suffix != ".qnt"
    else if (isBelow(path, [".github"])) isGithubDocument(path)
    else isTextOrImage(path) and not(isTestPage(path)) and not(isInCode(path))
  }

  // fraktor-added: the answer for each path, and for the whole change.
  pure def judged(changes: Set[Changed]): Contract = {
    answers: changes.map(c => { changed: c, documentation: isDocument(c) }),
    docsOnly: changes != Set() and changes.forall(c => isDocument(c)),
  }

  // fraktor-added: starts at `initial`.
  action init: bool = all { state' = initial, lastAction' = Init }

  // fraktor-added: the selector reads a change, independently of the one before it.
  action judge(changes: Set[Changed]): bool = all {
    state' = { seen: judged(changes) },
    lastAction' = Judge({ changes: changes }),
  }

  // fraktor-added: no path, every path as every kind of file, and documentation beside another
  // path.
  action step: bool = {
    nondet document = DOCUMENTS.oneOf()
    nondet other = OTHERS.oneOf()
    nondet file = Set(RegularFile, SymbolicLink, Submodule).oneOf()
    any {
      judge(Set()),
      judge(Set({ path: document, file: file })),
      judge(Set({ path: other, file: file })),
      judge(Set({ path: document, file: file }, regular(other))),
    }
  }

  // fraktor-added: negative control, a classifier without the rule that keeps `changes` out.
  action mutantAccept(changes: Set[Changed]): bool = all {
    state' = {
      seen: { answers: changes.map(c => { changed: c, documentation: true }), docsOnly: true },
    },
    lastAction' = MutantAccept({ changes: changes }),
  }

  // fraktor-added: negative control, a classifier without the rule that lets `changes` in.
  action mutantReject(changes: Set[Changed]): bool = all {
    state' = {
      seen: { answers: changes.map(c => { changed: c, documentation: false }), docsOnly: false },
    },
    lastAction' = MutantReject({ changes: changes }),
  }

  // fraktor-added: negative control, a change that passes when any of its paths is documentation.
  action mutantAnyDocument(changes: Set[Changed]): bool = all {
    state' = {
      seen: { ...judged(changes), docsOnly: changes.exists(c => isDocument(c)) },
    },
    lastAction' = MutantAnyDocument({ changes: changes }),
  }

  // fraktor-added: `irregular_is_rejected` in DocsChange/Proofs.lean.
  val irregularIsRejected: bool = state.seen.answers.forall(a =>
    a.changed.file != RegularFile implies not(a.documentation))

  // fraktor-added: `ledger_file_iff` in DocsChange/Proofs.lean.
  val ledgerFile: bool = state.seen.answers.forall(a =>
    a.changed.file == RegularFile and isBelow(a.changed.path, ["ledger"]) implies
      a.documentation == (isLedgerData(a.changed.path) or isTextOrImage(a.changed.path)))

  // fraktor-added: `crate_file_is_rejected` in DocsChange/Proofs.lean.
  val crateFileIsRejected: bool = state.seen.answers.forall(a =>
    isBelow(a.changed.path, ["crates"]) implies not(a.documentation))

  // fraktor-added: `script_is_rejected` in DocsChange/Proofs.lean.
  val scriptIsRejected: bool = state.seen.answers.forall(a =>
    isBelow(a.changed.path, ["scripts"]) and not(isTextOrImage(a.changed.path)) implies
      not(a.documentation))

  // fraktor-added: `workflow_file_iff` in DocsChange/Proofs.lean.
  val workflowFile: bool = state.seen.answers.forall(a =>
    a.changed.file == RegularFile and isBelow(a.changed.path, [".github", "workflows"]) implies
      a.documentation == (a.changed.path.suffix == ".md"))

  // fraktor-added: `github_code_is_rejected` in DocsChange/Proofs.lean.
  val githubCodeIsRejected: bool = state.seen.answers.forall(a =>
    isGithubCode(a.changed.path) implies not(a.documentation))

  // fraktor-added: `test_page_is_rejected` in DocsChange/Proofs.lean.
  val testPageIsRejected: bool = state.seen.answers.forall(a =>
    isTestPage(a.changed.path) implies not(a.documentation))

  // fraktor-added: `tool_source_is_rejected` in DocsChange/Proofs.lean.
  val toolSourceIsRejected: bool = state.seen.answers.forall(a =>
    and {
      isBelow(a.changed.path, ["tools"]),
      not(isBelow(a.changed.path, ["tools", "doc-semantic-verify"])),
      goesThrough(a.changed.path, "src") or goesThrough(a.changed.path, "tests"),
    } implies not(a.documentation))

  // fraktor-added: `model_is_rejected` in DocsChange/Proofs.lean.
  val modelIsRejected: bool = state.seen.answers.forall(a =>
    a.changed.path.suffix == ".qnt" implies not(a.documentation))

  // fraktor-added: `docs_file_iff` in DocsChange/Proofs.lean.
  val docsFile: bool = state.seen.answers.forall(a =>
    a.changed.file == RegularFile and isBelow(a.changed.path, ["docs"]) implies
      a.documentation == (isTextOrImage(a.changed.path) and not(isTestPage(a.changed.path))))

  // fraktor-added: `root_file_iff` in DocsChange/Proofs.lean.
  val rootFile: bool = state.seen.answers.forall(a =>
    a.changed.file == RegularFile and a.changed.path.directories == [] implies
      a.documentation == isTextOrImage(a.changed.path))

  // fraktor-added: `github_document_is_accepted` in DocsChange/Proofs.lean.
  val githubDocumentIsAccepted: bool = state.seen.answers.forall(a =>
    and {
      a.changed.file == RegularFile,
      or {
        isCodeOwners(a.changed.path),
        isIssueForm(a.changed.path),
        isBelow(a.changed.path, [".github", "ISSUE_TEMPLATE"]) and a.changed.path.suffix == ".md",
      },
    } implies a.documentation)

  // fraktor-added: `site_file_iff` in DocsChange/Proofs.lean.
  val siteFile: bool = state.seen.answers.forall(a =>
    a.changed.file == RegularFile and isInSite(a.changed.path) implies
      a.documentation == (a.changed.path.suffix != ".qnt"))

  // fraktor-added: what the contract means for whole families of paths.
  val familiesHold: bool = and {
    irregularIsRejected, ledgerFile, crateFileIsRejected, scriptIsRejected, workflowFile,
    githubCodeIsRejected, testPageIsRejected, toolSourceIsRejected, modelIsRejected, docsFile,
    rootFile, githubDocumentIsAccepted, siteFile,
  }

  // fraktor-added: `accepted_iff` and `rejected_iff` in DocsChange/Proofs.lean, and the change as a
  // whole.
  val invariant: bool = contractHolds(state.seen) and familiesHold

  // fraktor-added: a change of every documentation path is documentation alone.
  run everyDocumentTest = init
    .then(judge(DOCUMENTS.map(p => regular(p))))
    .expect(state.seen.answers.forall(a => a.documentation) and state.seen.docsOnly and invariant)

  // fraktor-added: no other path is documentation.
  run everyOtherPathTest = init
    .then(judge(OTHERS.map(p => regular(p))))
    .expect(state.seen.answers.forall(a => not(a.documentation)) and invariant)
    .expect(not(state.seen.docsOnly))

  // fraktor-added: a symbolic link and a submodule never pass, not even as the ledger data.
  run irregularFileTest = init
    .then(judge(DOCUMENTS.map(p => { path: p, file: SymbolicLink })))
    .expect(state.seen.answers.forall(a => not(a.documentation)) and invariant)
    .then(judge(DOCUMENTS.map(p => { path: p, file: Submodule })))
    .expect(state.seen.answers.forall(a => not(a.documentation)) and invariant)

  // fraktor-added: an empty change is no documentation change, and one other path, or one symbolic
  // link, ends the documentation route for all paths beside it.
  run mixedChangeTest = init.expect(not(state.seen.docsOnly) and invariant)
    .then(judge(Set(README, GUIDE))).expect(state.seen.docsOnly and invariant)
    .then(judge(Set(README, GUIDE, SOURCE)))
    .expect(not(state.seen.docsOnly) and invariant)
    .then(judge(Set(README, { ...GUIDE, file: SymbolicLink })))
    .expect(not(state.seen.docsOnly) and invariant)
    .then(judge(Set(SOURCE))).expect(not(state.seen.docsOnly) and invariant)
    .then(judge(Set(README))).expect(state.seen.docsOnly and invariant)
    .then(judge(Set())).expect(not(state.seen.docsOnly) and invariant)

  // fraktor-added: a classifier that ignores the kind of a file.
  run mutantSymbolicLinkTest = init
    .then(mutantAccept(Set({ ...GUIDE, file: SymbolicLink })))
    .expect(not(contractHolds(state.seen)) and not(irregularIsRejected))

  // fraktor-added: a classifier that takes every page below `.github/`.
  run mutantActionPageTest = init
    .then(mutantAccept(Set(regular({
      directories: [".github", "actions", "setup"], stem: "README", suffix: ".md" }))))
    .expect(not(contractHolds(state.seen)) and not(githubCodeIsRejected))

  // fraktor-added: a classifier that takes every file of the two site trees.
  run mutantQuintModelTest = init
    .then(mutantAccept(Set(regular({
      directories: ["website", "docs"], stem: "model", suffix: ".qnt" }))))
    .expect(not(contractHolds(state.seen)) and not(modelIsRejected) and not(siteFile))

  // fraktor-added: a classifier that takes the page of a crate.
  run mutantCratePageTest = init
    .then(mutantAccept(Set(regular({
      directories: ["crates", "actor", "kernel"], stem: "README", suffix: ".md" }))))
    .expect(not(contractHolds(state.seen)) and not(crateFileIsRejected))

  // fraktor-added: a classifier that does not know the data of the ledger.
  run mutantLedgerDataTest = init
    .then(mutantReject(Set(regular({ directories: ["ledger"], stem: "nodes", suffix: ".yaml" }))))
    .expect(not(contractHolds(state.seen)) and not(ledgerFile))

  // fraktor-added: a page hides the source file that changes with it. Each single answer is right.
  run mutantMixedChangeTest = init
    .then(mutantAnyDocument(Set(README, SOURCE)))
    .expect(not(contractHolds(state.seen)) and familiesHold)
}
