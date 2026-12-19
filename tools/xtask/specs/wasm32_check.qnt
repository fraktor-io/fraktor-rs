// SPDX-License-Identifier: Apache-2.0
// The verdict `xtask wasm32-check` gives one workspace package in one feature mode (#1711).
module wasm32_check {
  // The facts the CLI reads: the role the words of the package name give it ("none" when the name
  // has no known shape), the feature mode, and whether the normal dependency graph of that mode on
  // wasm32 holds another package whose role is a host adaptor.
  type Package = { role: str, mode: str, reachesHost: bool }

  pure val roles = Set("layer", "adaptor", "host-adaptor", "testkit", "bundle", "none")

  pure def verdict(p: Package): str =
    if (p.role == "none") "unclassified"
    else if (p.role == "layer" or p.role == "adaptor") "check"
    else if (p.role == "host-adaptor") "host-adaptor"
    else if (p.role == "testkit") "testkit"
    else if (p.mode == "default" and p.reachesHost) "host-bundle"
    else "check"

  pure def package(role: str, mode: str, reachesHost: bool): Package =
    { role: role, mode: mode, reachesHost: reachesHost }

  // Every role, mode and graph: the first six give each verdict once, among them a bundle whose
  // default mode reaches a host adaptor and one whose default mode does not.
  pure val cases = [
    package("layer", "no-default", false),
    package("bundle", "default", true),
    package("host-adaptor", "no-default", false),
    package("testkit", "default", false),
    package("none", "no-default", false),
    package("bundle", "default", false),
    package("bundle", "no-default", true),
    package("bundle", "no-default", false),
    package("layer", "no-default", true),
    package("layer", "default", false),
    package("layer", "default", true),
    package("adaptor", "no-default", false),
    package("adaptor", "no-default", true),
    package("adaptor", "default", false),
    package("adaptor", "default", true),
    package("host-adaptor", "no-default", true),
    package("host-adaptor", "default", false),
    package("host-adaptor", "default", true),
    package("testkit", "no-default", false),
    package("testkit", "no-default", true),
    package("testkit", "default", true),
    package("none", "no-default", true),
    package("none", "default", false),
    package("none", "default", true),
  ]

  var index: int
  var current: Package
  var result: str

  action visit(i: int): bool = all {
    index' = i,
    current' = cases[i],
    result' = verdict(cases[i]),
  }
  action init = visit(0)
  action step = visit((index + 1) % cases.length())

  // The rule, stated without the decision order of `verdict`: a package with no role gets no
  // verdict but `unclassified`; layers and adaptors without a host runtime always compile; host
  // adaptors and testkits never do, with their role as the reason; a bundle compiles without its
  // default features, and in its default mode unless that mode brings in a host adaptor.
  val excluded = Set("host-adaptor", "testkit", "host-bundle").contains(result)
  val mustCheck = or {
    Set("layer", "adaptor").contains(current.role),
    current.role == "bundle" and not(current.mode == "default" and current.reachesHost),
  }
  val covered = Set("check", "host-adaptor", "testkit", "host-bundle", "unclassified")
    .forall(v => cases.indices().exists(i => verdict(cases[i]) == v))
  val exhaustive = roles.forall(r => Set("no-default", "default").forall(m => Set(false, true).forall(h =>
    cases.indices().exists(i => cases[i] == package(r, m, h))
  )))
  val safe = and {
    covered,
    exhaustive,
    roles.contains(current.role),
    (result == "unclassified") == (current.role == "none"),
    (result == "check") == mustCheck,
    excluded implies (result == current.role or (result == "host-bundle" and current.role == "bundle")),
  }

  run verdictsTest = init
    .then(all { assert(result == "check"), step })
    .then(all { assert(result == "host-bundle"), step })
    .then(all { assert(result == "host-adaptor"), step })
    .then(all { assert(result == "testkit"), step })
    .then(all { assert(result == "unclassified"), step })
    .then(all { assert(result == "check"), step })
    .then(all { assert(result == "check"), step })
}
