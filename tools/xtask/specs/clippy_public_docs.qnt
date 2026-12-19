// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
module clippy_public_docs {
  type Compilation = { name: str, profile: str, primary: bool, library: bool, harness: bool }

  pure def advisory(c: Compilation): str =
    if (not(c.primary) or not(c.library) or c.profile == "strict") "strict"
    else if (c.harness) "safety"
    else c.profile

  pure def compilation(name: str, profile: str, primary: bool, library: bool, harness: bool): Compilation =
    { name: name, profile: profile, primary: primary, library: library, harness: harness }

  pure val cases = [
    compilation("public-library", "all", true, true, false),
    compilation("library-test-harness", "all", true, true, true),
    compilation("integration-test", "all", true, false, true),
    compilation("dependency-library", "all", false, true, false),
    compilation("documented-errors", "panics-and-safety", true, true, false),
    compilation("documented-errors-and-panics", "safety", true, true, false),
    compilation("explicit-deny", "strict", true, true, false),
  ]

  var index: int
  var current: Compilation
  var result: str

  action visit(i: int): bool = all {
    index' = i,
    current' = cases[i],
    result' = advisory(cases[i]),
  }
  action init = visit(0)
  action step = visit((index + 1) % cases.length())

  action strictLibraryMutant = all {
    index' = 0,
    current' = cases[0],
    result' = "strict",
  }
  action integrationAdvisoryMutant = all {
    index' = 2,
    current' = cases[2],
    result' = "all",
  }
  action harnessProfileMutant = all {
    index' = 1,
    current' = cases[1],
    result' = "all",
  }

  val preserve_strict = (not(current.primary) or not(current.library) or current.profile == "strict") implies result == "strict"
  val harness_safety_only = (current.primary and current.library and current.harness and current.profile != "strict") implies result == "safety"
  val library_profile = (current.primary and current.library and not(current.harness)) implies result == current.profile
  val safe = and { preserve_strict, harness_safety_only, library_profile }

  run profilesTest = init.expect(result == "all")
    .then(step).expect(result == "safety")
    .then(step).expect(result == "strict")
    .then(step).expect(result == "strict")
    .then(step).expect(result == "panics-and-safety")
    .then(step).expect(result == "safety")
    .then(step).expect(result == "strict")
}
