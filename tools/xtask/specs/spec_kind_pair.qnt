// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// What `xtask spec-kind` reports on the declarations of contract pairs (docs/design/spec-kind.md
// section 3.4, #1191). The repository holds the `impl` spec `x.qnt`. `facts` holds what is true:
// `contract` (`x_contract.qnt` exists beside it, `interface` unless `contractImpl`), `xDeclares`
// (`x.qnt` has `// spec-pair: x_contract.qnt`), `contractDeclares` (`x_contract.qnt` has
// `// spec-pair: x.qnt`), `contractElsewhere` (it names the missing `w.qnt` instead), and
// `orphan` (`z_contract.qnt` exists, with no `z.qnt` and no declaration). Each action turns one fact
// on or off. The command is a tool, so this spec is a boundary spec.
module spec_kind_pair {
  type Finding = { code: str, path: str }

  pure val X = "crates/lib-a/specs/x.qnt"
  pure val Y = "crates/lib-a/specs/x_contract.qnt"
  pure val Z = "crates/lib-a/specs/z_contract.qnt"
  pure val FACTS = Set("contract", "xDeclares", "contractDeclares", "contractElsewhere", "contractImpl", "orphan")

  var facts: Set[str]
  var violations: Set[Finding]
  var passes: bool

  // The `// spec-pair:` value of `x_contract.qnt`.
  pure def contractLine(f: Set[str]): str =
    if (f.contains("contractElsewhere")) "w.qnt" else if (f.contains("contractDeclares")) "x.qnt" else ""

  pure def mutual(f: Set[str]): bool =
    f.contains("contract") and f.contains("xDeclares") and contractLine(f) == "x.qnt"

  pure def found(f: Set[str]): Set[Finding] =
    (if (f.contains("xDeclares") and not(f.contains("contract"))) Set({ code: "PAIR_DANGLING", path: X }) else Set())
      .union(if (f.contains("xDeclares") and f.contains("contract") and contractLine(f) != "x.qnt")
        Set({ code: "PAIR_ONE_SIDED", path: X }) else Set())
      .union(if (f.contains("contract") and contractLine(f) == "w.qnt") Set({ code: "PAIR_DANGLING", path: Y }) else Set())
      .union(if (f.contains("contract") and contractLine(f) == "x.qnt" and not(f.contains("xDeclares")))
        Set({ code: "PAIR_ONE_SIDED", path: Y }) else Set())
      .union(if (mutual(f) and f.contains("contractImpl"))
        Set({ code: "PAIR_KINDS", path: X }, { code: "PAIR_KINDS", path: Y }) else Set())
      .union(if (f.contains("contract") and not(mutual(f))) Set({ code: "PAIR_UNDECLARED", path: Y }) else Set())
      .union(if (f.contains("orphan")) Set({ code: "PAIR_UNMATCHED", path: Z }) else Set())

  action report(f: Set[str]): bool = all {
    facts' = f,
    violations' = found(f),
    passes' = (found(f) == Set()),
  }

  action init = report(Set())

  action turnOn(x: str): bool = all {
    not(facts.contains(x)),
    report(facts.union(Set(x))),
  }

  action turnOff(x: str): bool = all {
    facts.contains(x),
    report(facts.exclude(Set(x))),
  }

  action step = {
    nondet x = FACTS.oneOf()
    any { turnOn(x), turnOff(x) }
  }

  // Written from the facts, not from `contractLine`, `mutual` and `found`.
  val bothDeclare = facts.contains("contract") and facts.contains("xDeclares")
    and facts.contains("contractDeclares") and not(facts.contains("contractElsewhere"))
  val oneSidedReported =
    (violations.contains({ code: "PAIR_ONE_SIDED", path: X }) iff (
      facts.contains("xDeclares") and facts.contains("contract")
        and (facts.contains("contractElsewhere") or not(facts.contains("contractDeclares")))
    ))
    and (violations.contains({ code: "PAIR_ONE_SIDED", path: Y }) iff (
      facts.contains("contract") and facts.contains("contractDeclares")
        and not(facts.contains("contractElsewhere")) and not(facts.contains("xDeclares"))
    ))
  val danglingReported =
    (violations.contains({ code: "PAIR_DANGLING", path: X }) iff (facts.contains("xDeclares") and not(facts.contains("contract"))))
    and (violations.contains({ code: "PAIR_DANGLING", path: Y }) iff (
      facts.contains("contract") and facts.contains("contractElsewhere")
    ))
  val kindsReported =
    (violations.contains({ code: "PAIR_KINDS", path: X }) iff (bothDeclare and facts.contains("contractImpl")))
    and (violations.contains({ code: "PAIR_KINDS", path: Y }) iff (bothDeclare and facts.contains("contractImpl")))
  val undeclaredSplitReported =
    violations.contains({ code: "PAIR_UNDECLARED", path: Y }) iff (facts.contains("contract") and not(bothDeclare))
  val unmatchedReported = violations.contains({ code: "PAIR_UNMATCHED", path: Z }) iff facts.contains("orphan")
  val passesIffClean = (passes == (violations == Set()))
  val invariant = and {
    oneSidedReported,
    danglingReported,
    kindsReported,
    undeclaredSplitReported,
    unmatchedReported,
    passesIffClean,
  }

  run pairDeclarationTest =
    init
      .then(turnOn("contract"))
      .then(turnOn("contractDeclares"))
      .then(turnOn("xDeclares"))
      .then(turnOn("contractImpl"))
      .then(turnOff("contractImpl"))
      .then(turnOn("contractElsewhere"))
      .then(turnOff("contractElsewhere"))
      .then(turnOff("contract"))
      .then(turnOff("xDeclares"))
      .then(turnOn("orphan"))
      .then(turnOff("orphan"))
      .expect(passes and invariant)
}
