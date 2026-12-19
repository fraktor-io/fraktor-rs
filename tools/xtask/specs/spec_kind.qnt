// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// What `xtask spec-kind` reports for a repository (docs/design/spec-kind.md, #1191). A replay
// proves `interface` exactly when it is external and names library crates only; a spec declares
// `interface` exactly when its replays prove it.
// The command is a tool, not a library crate under `crates/`, so this spec is a boundary spec.
// The repository starts with two specs that declare `impl`. Each action changes one file: a new
// spec, its header (`none` removes it), or a positive replay in `mbt-replays/`. `merge` and
// `separate` change what the contract `c_contract.qnt` of the `impl` spec `c.qnt` observes:
// `merged` holds the dimensions (state variables, the variables the invariant reads, the fields
// the positive replays compare) in which the contract observes every variable of `c.qnt`, and
// `leak` when the contract's invariant reads a state variable of `c.qnt` while `c.qnt` keeps one of
// its own. A merged `invariant` makes the contract's invariant read them too. `empty` makes the
// contract's invariant `true`, which reads nothing and so overrides `invariant` and `leak`.
// `violations` and `passes` are what the command reports for the result.
module spec_kind {
  // A replay names `lib-a` and, unless `extra` is empty, one more package.
  type Replay = { spec: str, host: str, extra: str }
  type Finding = { code: str, path: str }

  pure val A = "crates/lib-a/specs/a.qnt"
  pure val B = "crates/lib-a/specs/b.qnt"
  pure val C = "crates/lib-b/specs/c.qnt"
  // The contract of C: the pair is the two files `<stem>.qnt` and `<stem>_contract.qnt`.
  pure val D = "crates/lib-b/specs/c_contract.qnt"
  pure val PATHS = Set(A, B, C, D)
  pure val DIMENSIONS = Set("state", "invariant", "compared")
  pure val CHANGES = DIMENSIONS.union(Set("leak", "empty"))
  // The library crates under `crates/`; the examples package and a tool are the other packages.
  pure val LIBRARIES = Set("lib-a", "lib-b")
  pure val EXTRAS = Set("", "lib-b", "demo-examples", "demo-tool")
  pure val KINDS = Set("interface", "boundary", "impl")
  pure val HEADERS = KINDS.union(Set("none"))
  pure val HOSTS = Set("external", "in-crate")

  // Path to `absent`, `none` (no header) or the declared kind.
  var specs: str -> str
  var replays: Set[Replay]
  var merged: Set[str]
  var violations: Set[Finding]
  var passes: bool

  pure def packages(r: Replay): Set[str] = if (r.extra == "") Set("lib-a") else Set("lib-a", r.extra)

  pure def surface(r: Replay): str = if (packages(r).subseteq(LIBRARIES)) "public" else "internal"

  pure def provesInterface(r: Replay): bool = r.host == "external" and surface(r) == "public"

  // An in-crate replay is reported as in-crate even when it also names a package off the surface.
  pure def replayCode(declared: str, r: Replay): str =
    if (declared == "interface")
      if (r.host == "in-crate") "INTERFACE_REPLAY_IN_CRATE"
      else if (surface(r) == "internal") "INTERFACE_REPLAY_OFF_SURFACE"
      else ""
    else if (Set("boundary", "impl").contains(declared) and provesInterface(r)) "KIND_UNDERSTATED"
    else ""

  // The dimensions judged for the pair: without a positive replay of C nothing is compared, and
  // without one of D the contract compares nothing, so C keeps every field it compares.
  pure def judged(rs: Set[Replay]): Set[str] =
    if (rs.exists(r => r.spec == C) and rs.exists(r => r.spec == D)) DIMENSIONS
    else DIMENSIONS.exclude(Set("compared"))

  // What the contract observes: an invariant that is `true` reads no variable at all.
  pure def effective(m: Set[str]): Set[str] = if (m.contains("empty")) m.exclude(Set("invariant", "leak")) else m

  pure def undistinguished(files: str -> str, rs: Set[Replay], m: Set[str]): bool =
    files.get(C) != "absent" and files.get(D) != "absent" and effective(m).intersect(judged(rs)) != Set()

  pure def contractReadsImpl(files: str -> str, m: Set[str]): bool =
    files.get(C) != "absent" and files.get(D) != "absent" and effective(m).intersect(Set("invariant", "leak")) != Set()

  pure def contractEmpty(files: str -> str, m: Set[str]): bool =
    files.get(C) != "absent" and files.get(D) != "absent" and m.contains("empty")

  // The pair declares itself in both headers exactly when it is a sound split: `c.qnt` is `impl`
  // and `c_contract.qnt` is `interface`.
  pure def declaresPair(files: str -> str): bool = files.get(C) == "impl" and files.get(D) == "interface"

  pure def found(files: str -> str, rs: Set[Replay], m: Set[str]): Set[Finding] =
    rs.filter(r => replayCode(files.get(r.spec), r) != "")
      .map(r => { code: replayCode(files.get(r.spec), r), path: r.spec })
      .union(PATHS.filter(p => files.get(p) == "none").map(p => { code: "KIND_UNDECLARED", path: p }))
      .union(if (undistinguished(files, rs, m)) Set({ code: "PAIR_UNDISTINGUISHED", path: D }) else Set())
      .union(if (contractReadsImpl(files, m)) Set({ code: "CONTRACT_INVARIANT_READS_IMPL", path: D }) else Set())
      .union(if (contractEmpty(files, m)) Set({ code: "CONTRACT_INVARIANT_EMPTY", path: D }) else Set())
      .union(if (files.get(C) != "absent" and files.get(D) != "absent" and not(declaresPair(files)))
        Set({ code: "PAIR_UNDECLARED", path: D }) else Set())
      .union(if (files.get(C) == "absent" and files.get(D) != "absent") Set({ code: "PAIR_UNMATCHED", path: D }) else Set())

  action report(files: str -> str, rs: Set[Replay], m: Set[str]): bool = all {
    specs' = files,
    replays' = rs,
    merged' = m,
    violations' = found(files, rs, m),
    passes' = (found(files, rs, m) == Set()),
  }

  action init = report(Map(A -> "impl", B -> "impl", C -> "absent", D -> "absent"), Set(), Set())

  action addSpec(p: str, declared: str): bool = all {
    specs.get(p) == "absent",
    report(specs.set(p, declared), replays, merged),
  }

  action annotate(p: str, k: str): bool = all {
    specs.get(p) != "absent",
    report(specs.set(p, k), replays, merged),
  }

  action addReplay(r: Replay): bool = all {
    specs.get(r.spec) != "absent",
    report(specs, replays.union(Set(r)), merged),
  }

  action merge(d: str): bool = report(specs, replays, merged.union(Set(d)))

  action separate(d: str): bool = report(specs, replays, merged.exclude(Set(d)))

  // `separate` only undoes a `merge` or does nothing, so every state it reaches within k steps is
  // reached without it within k - 1. The runs use it; leaving it out of `step` halves the Apalache run.
  action step = {
    nondet p = PATHS.oneOf()
    nondet k = HEADERS.oneOf()
    nondet host = HOSTS.oneOf()
    nondet extra = EXTRAS.oneOf()
    nondet d = CHANGES.oneOf()
    any {
      addSpec(p, k),
      annotate(p, k),
      addReplay({ spec: p, host: host, extra: extra }),
      merge(d),
    }
  }

  // An interface spec is replayed only from an external test crate.
  val interfaceNeedsExternal = replays.forall(r =>
    (specs.get(r.spec) == "interface" and r.host == "in-crate")
      implies violations.contains({ code: "INTERFACE_REPLAY_IN_CRATE", path: r.spec }))
  // An external replay of an interface spec names library crates under `crates/` only.
  val interfaceNeedsLibraries = replays.forall(r =>
    (specs.get(r.spec) == "interface" and r.host == "external" and not(packages(r).subseteq(LIBRARIES)))
      implies violations.contains({ code: "INTERFACE_REPLAY_OFF_SURFACE", path: r.spec }))
  // Only an interface spec is reported for a replay that does not prove its kind.
  val replayFindingsEarned = violations.forall(v =>
    Set("INTERFACE_REPLAY_IN_CRATE", "INTERFACE_REPLAY_OFF_SURFACE").contains(v.code)
      implies specs.get(v.path) == "interface")
  // A boundary or impl spec with a replay that proves interface is reported, and only such a spec.
  val noUnderstatedKind = replays.forall(r =>
    (Set("boundary", "impl").contains(specs.get(r.spec)) and provesInterface(r))
      implies violations.contains({ code: "KIND_UNDERSTATED", path: r.spec }))
  val understatedEarned = violations.forall(v =>
    v.code == "KIND_UNDERSTATED"
      implies (Set("boundary", "impl").contains(specs.get(v.path))
        and replays.exists(r => r.spec == v.path and provesInterface(r))))
  // Every spec without a header is reported, and only those.
  val everySpecDeclared = PATHS.forall(p =>
    (specs.get(p) == "none") iff violations.contains({ code: "KIND_UNDECLARED", path: p }))
  // A pair is reported exactly when, in a dimension judged, the contract observes every variable of
  // the impl spec; shared variables beside one of its own are allowed.
  // Written from the state, not from `undistinguished` and `judged`: the compared fields count only
  // when both specs have a positive replay.
  val pairDistinguished = violations.contains({ code: "PAIR_UNDISTINGUISHED", path: D }) iff (
    specs.get(C) != "absent" and specs.get(D) != "absent" and (
      merged.contains("state") or (merged.contains("invariant") and not(merged.contains("empty")))
        or (merged.contains("compared") and replays.exists(r => r.spec == C) and replays.exists(r => r.spec == D))
    )
  )
  val pairFindingsEarned = violations.forall(v => v.code == "PAIR_UNDISTINGUISHED" implies v.path == D)
  // The contract's invariant is reported exactly when it reads a state variable of the impl spec,
  // and, separately, when it is `true`. Written from the state, not from `contractReadsImpl`.
  val contractInvariantOwn = violations.contains({ code: "CONTRACT_INVARIANT_READS_IMPL", path: D }) iff (
    specs.get(C) != "absent" and specs.get(D) != "absent" and not(merged.contains("empty"))
      and (merged.contains("invariant") or merged.contains("leak"))
  )
  val contractInvariantEmpty =
    violations.contains({ code: "CONTRACT_INVARIANT_EMPTY", path: D }) iff (specs.get(C) != "absent" and specs.get(D) != "absent" and merged.contains("empty"))
  val contractInvariantEarned = violations.forall(v =>
    Set("CONTRACT_INVARIANT_READS_IMPL", "CONTRACT_INVARIANT_EMPTY").contains(v.code) implies v.path == D)
  // `c_contract.qnt` is reported by its name: undeclared beside `c.qnt` unless the two are an `impl`
  // and an `interface` that declare each other, unmatched without `c.qnt`. Written from the state.
  val contractNamed =
    (violations.contains({ code: "PAIR_UNDECLARED", path: D }) iff (
      specs.get(C) != "absent" and specs.get(D) != "absent"
        and not(specs.get(C) == "impl" and specs.get(D) == "interface")
    ))
    and (violations.contains({ code: "PAIR_UNMATCHED", path: D }) iff (specs.get(C) == "absent" and specs.get(D) != "absent"))
  val contractNamedEarned =
    violations.forall(v => Set("PAIR_UNDECLARED", "PAIR_UNMATCHED").contains(v.code) implies v.path == D)
  // The command fails exactly when it reports a finding.
  val passesIffClean = (passes == (violations == Set()))
  val invariant = and {
    interfaceNeedsExternal,
    interfaceNeedsLibraries,
    replayFindingsEarned,
    noUnderstatedKind,
    understatedEarned,
    everySpecDeclared,
    pairDistinguished,
    pairFindingsEarned,
    contractInvariantOwn,
    contractInvariantEmpty,
    contractInvariantEarned,
    contractNamed,
    contractNamedEarned,
    passesIffClean,
  }

  run cleanTest =
    init
      .then(annotate(A, "interface"))
      .then(addReplay({ spec: A, host: "external", extra: "lib-b" }))
      .then(addReplay({ spec: B, host: "external", extra: "demo-examples" }))
      .then(addSpec(C, "impl"))
      .then(addReplay({ spec: C, host: "in-crate", extra: "demo-tool" }))
      .then(addReplay({ spec: B, host: "in-crate", extra: "" }))
      .expect(passes and invariant)

  run inCrateInterfaceTest =
    init
      .then(annotate(A, "interface"))
      .then(addReplay({ spec: A, host: "in-crate", extra: "" }))
      .then(addReplay({ spec: A, host: "in-crate", extra: "demo-examples" }))
      .then(annotate(A, "boundary"))
      .expect(passes and invariant)

  run examplesInterfaceTest =
    init
      .then(annotate(B, "interface"))
      .then(addReplay({ spec: B, host: "external", extra: "demo-examples" }))
      .then(addReplay({ spec: B, host: "external", extra: "demo-tool" }))
      .then(annotate(B, "boundary"))
      .expect(passes and invariant)

  run undeclaredTest =
    init
      .then(addSpec(C, "none"))
      .then(annotate(A, "none"))
      .then(annotate(C, "interface"))
      .then(addReplay({ spec: C, host: "external", extra: "lib-b" }))
      .then(annotate(A, "impl"))
      .expect(passes and invariant)

  run understatedTest =
    init
      .then(addReplay({ spec: A, host: "external", extra: "lib-b" }))
      .then(addReplay({ spec: A, host: "in-crate", extra: "" }))
      .then(annotate(A, "boundary"))
      .then(addReplay({ spec: A, host: "in-crate", extra: "demo-tool" }))
      .then(annotate(A, "interface"))
      .expect(not(passes) and invariant)

  // Each dimension alone erases the distinction; `compared` counts only once both have a replay.
  run pairTest =
    init
      .then(addSpec(C, "impl"))
      .then(addSpec(D, "interface"))
      .then(merge("compared"))
      .then(addReplay({ spec: C, host: "in-crate", extra: "" }))
      .then(addReplay({ spec: D, host: "external", extra: "lib-b" }))
      .then(separate("compared"))
      .then(merge("state"))
      .then(separate("state"))
      .then(merge("invariant"))
      .then(separate("invariant"))
      .then(merge("leak"))
      .then(separate("leak"))
      .then(merge("empty"))
      .then(separate("empty"))
      .expect(passes and invariant)

  // `c_contract.qnt` alone is unmatched; beside `c.qnt` it is undeclared until the two are a sound
  // `impl` and `interface` split, which declares itself in both headers.
  run pairNamesTest =
    init
      .then(addSpec(D, "interface"))
      .then(addSpec(C, "interface"))
      .then(annotate(C, "impl"))
      .then(annotate(D, "none"))
      .then(annotate(D, "interface"))
      .expect(passes and invariant)
}
