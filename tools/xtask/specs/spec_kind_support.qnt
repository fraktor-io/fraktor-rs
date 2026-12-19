// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// What `xtask spec-kind` reports for a test-support crate (docs/design/spec-kind.md section 2,
// #1191). The repository holds the `interface` spec `a.qnt` of `lib-a`, replayed from an external
// test crate that names `lib-b`, and the package `demo-support` under `tools/`. `facts` holds what
// is true of `demo-support`: it declares the test-support role (`declared`), is published
// (`published`), is a normal dependency of `lib-b` (`normal`; otherwise a dev-dependency), depends
// on `lib-a` (`product`), and the replay uses it (`used`). Each action turns one fact on or off.
// The command is a tool, so this spec is a boundary spec.
module spec_kind_support {
  type Finding = { code: str, path: str }

  pure val A = "crates/lib-a/specs/a.qnt"
  pure val SUPPORT = "tools/demo-support/Cargo.toml"
  pure val FACTS = Set("declared", "published", "normal", "product", "used")
  pure val MISDECLARED = { code: "TEST_SUPPORT_MISDECLARED", path: SUPPORT }
  pure val OFF_SURFACE = { code: "INTERFACE_REPLAY_OFF_SURFACE", path: A }

  var facts: Set[str]
  var violations: Set[Finding]
  var passes: bool

  // The declaration holds: unpublished, a dev-dependency only, and free of library crates.
  pure def holds(f: Set[str]): bool =
    not(f.contains("published")) and not(f.contains("normal")) and not(f.contains("product"))

  // `demo-support` counts as another package unless it is a test-support crate.
  pure def counts(f: Set[str]): bool = not(f.contains("declared") and holds(f))

  pure def found(f: Set[str]): Set[Finding] =
    (if (f.contains("declared") and not(holds(f))) Set(MISDECLARED) else Set())
      .union(if (f.contains("used") and counts(f)) Set(OFF_SURFACE) else Set())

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

  // Written from the facts, not from `holds` and `counts`.
  val misdeclaredReported = violations.contains(MISDECLARED) iff (
    facts.contains("declared")
      and (facts.contains("published") or facts.contains("normal") or facts.contains("product"))
  )
  val supportNotCounted = violations.contains(OFF_SURFACE) iff (
    facts.contains("used")
      and (not(facts.contains("declared"))
        or facts.contains("published") or facts.contains("normal") or facts.contains("product"))
  )
  val passesIffClean = (passes == (violations == Set()))
  val invariant = and {
    misdeclaredReported,
    supportNotCounted,
    passesIffClean,
  }

  run supportTest =
    init
      .then(turnOn("used"))
      .then(turnOn("declared"))
      .then(turnOn("normal"))
      .then(turnOff("normal"))
      .then(turnOn("published"))
      .then(turnOff("published"))
      .then(turnOn("product"))
      .then(turnOff("product"))
      .expect(passes and invariant)
}
