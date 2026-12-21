// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// The forward specification trace rules that `xtask forward-trace` enforces over
// `specs/forward/` (docs/design/config-forward-specs.md and #1001/#1002).
// Each action updates one domain's `scenarios.feature` or `links.yaml`;
// `violations` and `passes` are what the command reports for the tree so far.
module forward_trace {
  type LinkEntry = { quint: bool, refs: Set[str] }
  type Violation = { scenario: str, rule: str }

  pure val SCENARIOS = Set("SCN-DEMO-001", "SCN-DEMO-002", "SCN-DEMO-003")

  pure val REF_HOCON = "HOCON.md#substitutions@v1.4.9"
  pure val REF_README = "README.md#optional-overrides@v1.4.9"
  pure val REF_SUITE = "ConfigTest.scala::test01@v1.4.9"
  pure val REF_RESOURCE = "config/src/test/resources/equiv05/original.conf@v1.4.9"
  pure val VALID_REFS = Set(REF_HOCON, REF_README, REF_SUITE, REF_RESOURCE)

  pure val REF_UNKNOWN = "ConfigTest.scala:63@v1.4.9"
  pure val REF_UNPINNED = "HOCON.md#substitutions@v1.4.8"
  pure val REF_BAD_ANCHOR = "HOCON.md#Bad@v1.4.9"
  pure val REF_BAD_SUITE = "badSuite.scala::test01@v1.4.9"
  pure val REF_BAD_CASE = "ConfigTest.scala::01bad@v1.4.9"
  pure val REF_BAD_RESOURCE = "config/src/test/resources/../escape.conf@v1.4.9"
  pure val ALL_REFS = VALID_REFS.union(Set(
    REF_UNKNOWN, REF_UNPINNED, REF_BAD_ANCHOR, REF_BAD_SUITE, REF_BAD_CASE, REF_BAD_RESOURCE
  ))

  pure val TAG_SHAPES = Set(
    List(),
    List("forward-draft"),
    List("reviewed"),
    List("reverse-draft"),
    List("unknown"),
    List("forward-draft", "reviewed")
  )

  var featureTags: str -> List[str]
  var links: str -> LinkEntry
  var violations: Set[Violation]
  var passes: bool

  pure def statusRule(tags: List[str]): str =
    if (length(tags) == 0) "status-missing"
    else if (length(tags) > 1) "status-several"
    else if (tags[0] == "forward-draft" or tags[0] == "reviewed") ""
    else if (tags[0] == "reverse-draft") "status-reverse-draft"
    else "status-unknown"

  pure def linkRule(inFeature: bool, inLinks: bool, quint: bool): str =
    if (inFeature and not(inLinks)) "link-unlinked"
    else if (not(inFeature) and inLinks) "link-orphan"
    else if (inFeature and inLinks and not(quint)) "link-no-quint"
    else ""

  pure def refRule(r: str): str =
    if (VALID_REFS.contains(r)) ""
    else if (r == REF_UNKNOWN) "ref-unknown-form"
    else if (r == REF_UNPINNED) "ref-unpinned"
    else if (r == REF_BAD_ANCHOR) "ref-bad-anchor"
    else if (r == REF_BAD_SUITE) "ref-bad-suite"
    else if (r == REF_BAD_CASE) "ref-bad-case"
    else "ref-bad-resource"

  pure def found(ft: str -> List[str], ls: str -> LinkEntry): Set[Violation] = {
    val statusVs = ft.keys()
      .filter(s => statusRule(ft.get(s)) != "")
      .map(s => { scenario: s, rule: statusRule(ft.get(s)) })
    val ids = ft.keys().union(ls.keys())
    val linkVs = ids
      .filter(s => linkRule(ft.keys().contains(s), ls.keys().contains(s),
        if (ls.keys().contains(s)) ls.get(s).quint else false) != "")
      .map(s => { scenario: s, rule: linkRule(ft.keys().contains(s), ls.keys().contains(s),
        if (ls.keys().contains(s)) ls.get(s).quint else false) })
    val refVs = ls.keys()
      .map(s => ls.get(s).refs.filter(r => refRule(r) != "").map(r => { scenario: s, rule: refRule(r) }))
      .flatten()
    statusVs.union(linkVs).union(refVs)
  }

  action init = all {
    featureTags' = Map(),
    links' = Map(),
    violations' = Set(),
    passes' = true,
  }

  action setFeature(s: str, tags: List[str]): bool = {
    val nextFt = featureTags.put(s, tags)
    val nextVs = found(nextFt, links)
    all {
      featureTags' = nextFt,
      links' = links,
      violations' = nextVs,
      passes' = (nextVs == Set()),
    }
  }

  action setLinks(s: str, quint: bool, refs: Set[str]): bool = {
    val nextLs = links.put(s, { quint: quint, refs: refs })
    val nextVs = found(featureTags, nextLs)
    all {
      featureTags' = featureTags,
      links' = nextLs,
      violations' = nextVs,
      passes' = (nextVs == Set()),
    }
  }

  action step = any {
    {
      nondet s = SCENARIOS.oneOf()
      nondet tags = TAG_SHAPES.oneOf()
      setFeature(s, tags)
    },
    {
      nondet s = SCENARIOS.oneOf()
      nondet quint = Bool.oneOf()
      nondet emptyRefs = Bool.oneOf()
      nondet r = ALL_REFS.oneOf()
      setLinks(s, quint, if (emptyRefs) Set() else Set(r))
    },
  }

  // Every feature scenario with a single forward-draft or reviewed tag has no status violation,
  // and any other tag shape reports its status rule.
  val statusClosedSet = featureTags.keys().forall(s => {
    val tags = featureTags.get(s)
    val valid = (length(tags) == 1) and ((tags[0] == "forward-draft") or (tags[0] == "reviewed"))
    valid iff violations.forall(v => not(
      (v.scenario == s) and (
        (v.rule == "status-missing")
        or (v.rule == "status-several")
        or (v.rule == "status-reverse-draft")
        or (v.rule == "status-unknown")
      )
    ))
  })

  // reverse-draft is explicitly reported as status-reverse-draft.
  val reverseDraftRejected = featureTags.keys().forall(s =>
    (featureTags.get(s) == List("reverse-draft"))
      implies violations.contains({ scenario: s, rule: "status-reverse-draft" }))

  // Links are total between scenarios.feature and links.yaml, and require Quint coverage.
  val linksTotal = featureTags.keys().union(links.keys()).forall(s => and {
    (featureTags.keys().contains(s) and not(links.keys().contains(s)))
      implies violations.contains({ scenario: s, rule: "link-unlinked" }),
    (not(featureTags.keys().contains(s)) and links.keys().contains(s))
      implies violations.contains({ scenario: s, rule: "link-orphan" }),
    (featureTags.keys().contains(s) and links.keys().contains(s) and not(links.get(s).quint))
      implies violations.contains({ scenario: s, rule: "link-no-quint" }),
  })

  // Every upstream reference outside the four valid pinned forms reports a ref violation.
  val refsWellFormed = links.keys().forall(s =>
    links.get(s).refs.forall(r =>
      (not(VALID_REFS.contains(r))) implies violations.exists(v =>
        (v.scenario == s) and (
          (v.rule == "ref-unknown-form")
          or (v.rule == "ref-unpinned")
          or (v.rule == "ref-bad-anchor")
          or (v.rule == "ref-bad-suite")
          or (v.rule == "ref-bad-case")
          or (v.rule == "ref-bad-resource")
        ))))

  // The command passes iff no violations are reported.
  val passesIffClean = (passes == (violations == Set()))

  val invariant = and {
    statusClosedSet,
    reverseDraftRejected,
    linksTotal,
    refsWellFormed,
    passesIffClean,
  }

  run emptyAndCleanTest =
    init
      .expect(passes and invariant)
      .then(setFeature("SCN-DEMO-001", List("forward-draft")))
      .then(setLinks("SCN-DEMO-001", true, Set(REF_HOCON, REF_README)))
      .then(setFeature("SCN-DEMO-002", List("reviewed")))
      .then(setLinks("SCN-DEMO-002", true, Set(REF_SUITE, REF_RESOURCE)))
      .then(setFeature("SCN-DEMO-003", List("forward-draft")))
      .then(setLinks("SCN-DEMO-003", true, Set()))
      .expect(passes and invariant)

  run statusRulesTest =
    init
      .then(setLinks("SCN-DEMO-001", true, Set()))
      .then(setFeature("SCN-DEMO-001", List()))
      .then(setFeature("SCN-DEMO-001", List("forward-draft", "reviewed")))
      .then(setFeature("SCN-DEMO-001", List("reverse-draft")))
      .then(setFeature("SCN-DEMO-001", List("unknown")))
      .expect(not(passes) and invariant)

  run linkRulesTest =
    init
      .then(setFeature("SCN-DEMO-001", List("forward-draft")))
      .then(setLinks("SCN-DEMO-002", true, Set()))
      .then(setLinks("SCN-DEMO-001", false, Set()))
      .expect(not(passes) and invariant)

  run refRulesTest =
    init
      .then(setFeature("SCN-DEMO-001", List("forward-draft")))
      .then(setLinks("SCN-DEMO-001", true, Set(REF_UNKNOWN)))
      .then(setLinks("SCN-DEMO-001", true, Set(REF_UNPINNED)))
      .then(setLinks("SCN-DEMO-001", true, Set(REF_BAD_ANCHOR)))
      .then(setLinks("SCN-DEMO-001", true, Set(REF_BAD_SUITE)))
      .then(setLinks("SCN-DEMO-001", true, Set(REF_BAD_CASE)))
      .then(setLinks("SCN-DEMO-001", true, Set(REF_BAD_RESOURCE)))
      .expect(not(passes) and invariant)
}
