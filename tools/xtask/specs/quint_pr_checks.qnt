// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
//
// Selection of the `quint-pr-checks` CI job (#2879). The job runs on a pull request unless the
// change is documentation only or no changed path is an input of the job. Whatever the selector
// cannot tell (no diff, another target branch, an empty diff, a malformed path) runs the job.
// `tools/lean/tooling/ToolsCheck.lean` translates the definitions and the laws of this model.
// The job is repository tooling with no Apache Pekko v2.0.0 counterpart.
module quint_pr_checks {
  pure val CI_EVENTS = Set("pull_request", "merge_group", "schedule", "workflow_dispatch", "other")

  // "listed": the diff to `main` succeeded. "diff_failed": it did not. "other_base": the pull
  // request targets another branch, so its paths are not trusted.
  pure val SOURCES = Set("listed", "diff_failed", "other_base")

  pure val DIFFS = Set("unavailable", "empty", "no_quint_check_path", "has_quint_check_path")

  // "xtask_discovery": the xtask modules that find the product crates for the job and for other
  // commands (#3021).
  pure val REQUIRING_KINDS = Set(
    "invalid_path", "quint_spec", "quint_fixture", "quint_verify", "mbt_replay", "quint_tooling",
    "xtask_discovery", "trace_json", "scoped_json"
  )
  pure val KINDS = REQUIRING_KINDS.union(Set("other"))

  // A malformed path, a `.qnt` file, and an xtask discovery module never count as documentation.
  pure val DOCUMENTATION_KINDS = KINDS.exclude(Set("invalid_path", "quint_spec", "xtask_discovery"))

  pure def pathRequiresQuintPrChecks(kind: str): bool = kind != "other"

  pure def combineRequired(diff: str, required: bool): str =
    if (diff == "unavailable" or diff == "has_quint_check_path") diff
    else if (required) "has_quint_check_path"
    else "no_quint_check_path"

  pure def combineQuintPrPath(diff: str, kind: str): str =
    combineRequired(diff, pathRequiresQuintPrChecks(kind))

  pure def shouldRunQuintPrChecks(ci: str, docs: bool, diff: str): bool =
    ci == "pull_request" and not(docs) and diff != "no_quint_check_path"

  pure def startDiff(src: str): str = if (src == "listed") "empty" else "unavailable"

  type Event =
    | Started
    | OpenDiff({ ci: str, source: str })
    | FoldPath({ kind: str, documentation: bool })

  var event: Event
  var ciEvent: str
  var source: str
  var docsOnly: bool
  var diff: str
  // Whether the last folded path requires the job; false before the first path.
  var pathRequires: bool
  var runs: bool
  // Every kind folded since the diff was opened. No decision reads it.
  var seenKinds: Set[str]

  // `verdict` is what the caller claims. Only a mutant claims a wrong one.
  action recordOpen(ci: str, src: str, verdict: bool): bool = all {
    event' = OpenDiff({ ci: ci, source: src }),
    ciEvent' = ci,
    source' = src,
    docsOnly' = false,
    diff' = startDiff(src),
    pathRequires' = false,
    runs' = verdict,
    seenKinds' = Set(),
  }

  // `required` and `ignoreDocs` are the claims of the caller, as `verdict` is above.
  action recordFold(kind: str, documentation: bool, required: bool, ignoreDocs: bool): bool = {
    val docs = and {
      documentation,
      source == "listed",
      ciEvent == "pull_request" or ciEvent == "merge_group",
      diff == "empty" or docsOnly,
    }
    val folded = combineRequired(diff, required)
    all {
      event' = FoldPath({ kind: kind, documentation: documentation }),
      ciEvent' = ciEvent,
      source' = source,
      docsOnly' = docs,
      diff' = folded,
      pathRequires' = required,
      runs' = shouldRunQuintPrChecks(ciEvent, docs and not(ignoreDocs), folded),
      seenKinds' = seenKinds.union(Set(kind)),
    }
  }

  action openDiff(ci: str, src: str): bool =
    recordOpen(ci, src, shouldRunQuintPrChecks(ci, false, startDiff(src)))

  action foldPath(kind: str, documentation: bool): bool =
    recordFold(kind, documentation, pathRequiresQuintPrChecks(kind), false)

  action init = all {
    event' = Started,
    ciEvent' = "pull_request",
    source' = "listed",
    docsOnly' = false,
    diff' = "empty",
    pathRequires' = false,
    runs' = true,
    seenKinds' = Set(),
  }

  action step = {
    nondet ci = CI_EVENTS.oneOf()
    nondet src = SOURCES.oneOf()
    nondet kind = KINDS.oneOf()
    nondet documentation = Set(true, false).oneOf()
    any {
      openDiff(ci, src),
      foldPath(kind, documentation and DOCUMENTATION_KINDS.contains(kind)),
    }
  }

  // Laws of the pure definitions over their full domain.

  val onlyPullRequestsRun =
    CI_EVENTS.exclude(Set("pull_request")).forall(ci => DIFFS.forall(d =>
      not(shouldRunQuintPrChecks(ci, false, d)) and not(shouldRunQuintPrChecks(ci, true, d))))

  val docsOnlySkips = CI_EVENTS.forall(ci => DIFFS.forall(d => not(shouldRunQuintPrChecks(ci, true, d))))

  val unknownDiffRuns = and {
    shouldRunQuintPrChecks("pull_request", false, "unavailable"),
    shouldRunQuintPrChecks("pull_request", false, "empty"),
  }

  val exactlyRequiringKindsRequire =
    KINDS.forall(k => pathRequiresQuintPrChecks(k) == REQUIRING_KINDS.contains(k))

  val absorbingDiffs = KINDS.forall(k => and {
    combineQuintPrPath("unavailable", k) == "unavailable",
    combineQuintPrPath("has_quint_check_path", k) == "has_quint_check_path",
  })

  val requiringPathMarksDiff =
    DIFFS.exclude(Set("unavailable")).forall(d => REQUIRING_KINDS.forall(k =>
      combineQuintPrPath(d, k) == "has_quint_check_path"))

  val otherPathMarksDiff = and {
    combineQuintPrPath("empty", "other") == "no_quint_check_path",
    combineQuintPrPath("no_quint_check_path", "other") == "no_quint_check_path",
  }

  val requiringPathRuns = DIFFS.forall(d => REQUIRING_KINDS.forall(k =>
    shouldRunQuintPrChecks("pull_request", false, combineQuintPrPath(d, k))))

  // Not from "empty": the first path of an open diff may show that the job has no input.
  val foldMonotoneFromNonEmpty = DIFFS.exclude(Set("empty")).forall(d => KINDS.forall(k =>
    shouldRunQuintPrChecks("pull_request", false, d)
      implies shouldRunQuintPrChecks("pull_request", false, combineQuintPrPath(d, k))))

  // Invariants of the fold, stated from the paths that were seen and not from `diff`.

  val selectionSound = runs == and {
    ciEvent == "pull_request",
    not(docsOnly),
    or {
      source != "listed",
      seenKinds == Set(),
      seenKinds.exists(k => REQUIRING_KINDS.contains(k)),
    },
  }

  val failClosedInvariant =
    (ciEvent == "pull_request" and not(docsOnly) and (source != "listed" or seenKinds.contains("invalid_path")))
      implies runs

  val safe = and {
    onlyPullRequestsRun,
    docsOnlySkips,
    unknownDiffRuns,
    exactlyRequiringKindsRequire,
    absorbingDiffs,
    requiringPathMarksDiff,
    otherPathMarksDiff,
    requiringPathRuns,
    foldMonotoneFromNonEmpty,
    selectionSound,
    failClosedInvariant,
  }

  run eventsTest =
    init.expect(runs and safe)
      .then(openDiff("pull_request", "diff_failed")).expect(runs and safe)
      .then(openDiff("pull_request", "other_base")).expect(runs and safe)
      .then(openDiff("merge_group", "listed")).expect(not(runs) and safe)
      .then(foldPath("quint_spec", false)).expect(not(runs) and safe)
      .then(openDiff("schedule", "diff_failed")).expect(not(runs) and safe)
      .then(openDiff("workflow_dispatch", "listed")).expect(not(runs) and safe)
      .then(openDiff("other", "other_base")).expect(not(runs) and safe)

  run pathKindsTest =
    init.then(foldPath("other", false)).expect(not(runs) and safe)
      .then(openDiff("pull_request", "listed")).then(foldPath("invalid_path", false)).expect(runs and safe)
      .then(openDiff("pull_request", "listed")).then(foldPath("quint_spec", false)).expect(runs and safe)
      .then(openDiff("pull_request", "listed")).then(foldPath("quint_fixture", false)).expect(runs and safe)
      .then(openDiff("pull_request", "listed")).then(foldPath("quint_verify", false)).expect(runs and safe)
      .then(openDiff("pull_request", "listed")).then(foldPath("mbt_replay", false)).expect(runs and safe)
      .then(openDiff("pull_request", "listed")).then(foldPath("quint_tooling", false)).expect(runs and safe)
      .then(openDiff("pull_request", "listed")).then(foldPath("xtask_discovery", false)).expect(runs and safe)
      .then(openDiff("pull_request", "listed")).then(foldPath("trace_json", false)).expect(runs and safe)
      .then(openDiff("pull_request", "listed")).then(foldPath("scoped_json", false)).expect(runs and safe)

  run foldTest =
    init.then(foldPath("other", false)).expect(diff == "no_quint_check_path" and safe)
      .then(foldPath("other", false)).expect(diff == "no_quint_check_path" and safe)
      .then(foldPath("scoped_json", false)).expect(diff == "has_quint_check_path" and safe)
      .then(foldPath("other", false)).expect(diff == "has_quint_check_path" and runs and safe)
      .then(openDiff("pull_request", "other_base"))
      .then(foldPath("other", false)).expect(diff == "unavailable" and runs and safe)
      .then(foldPath("quint_spec", false)).expect(diff == "unavailable" and runs and safe)

  run docsOnlyTest =
    init.then(foldPath("other", true)).expect(docsOnly and not(runs) and safe)
      .then(foldPath("trace_json", true)).expect(docsOnly and not(runs) and safe)
      .then(foldPath("other", false)).expect(not(docsOnly) and runs and safe)
      .then(foldPath("other", true)).expect(not(docsOnly) and runs and safe)
      .then(openDiff("pull_request", "diff_failed"))
      .then(foldPath("other", true)).expect(not(docsOnly) and runs and safe)

  // Broken selectors for the negative controls of the replay. `step` reaches none of them, and
  // `safe` rejects each.

  run skipEmptyDiffMutantTest =
    init.then(foldPath("quint_spec", false))
      .then(recordOpen("pull_request", "listed", false)).expect(not(safe))

  run skipFailedDiffMutantTest =
    init.then(foldPath("other", false))
      .then(recordOpen("pull_request", "diff_failed", false)).expect(not(safe))

  run ignoreInvalidPathMutantTest =
    init.then(foldPath("other", false))
      .then(recordFold("invalid_path", false, false, false)).expect(not(safe))

  run ignoreXtaskDiscoveryMutantTest =
    init.then(foldPath("other", false))
      .then(recordFold("xtask_discovery", false, false, false)).expect(not(safe))

  run runMergeGroupMutantTest =
    init.then(recordOpen("merge_group", "listed", true)).expect(not(safe))

  run runDocsOnlyMutantTest =
    init.then(recordFold("trace_json", true, true, true)).expect(not(safe))
}
