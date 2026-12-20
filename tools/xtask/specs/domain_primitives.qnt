// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// Validation of one ledger/domain-primitives/<primitive>.json entry and the whole catalogue (#1375, #1379).
module domain_primitives {
  // Facts the CLI reads for one catalogue entry: valid primitive identifier and non-empty
  // constraint, tracked Rust source file and declared type matching rust.type, tracked Lean
  // predicate file and non-private predicate symbol, tracked Lean theorem file and
  // non-private correspondence theorem symbol, Lean Verify target registration covering both
  // the theorem and Rust files, and target Axioms.lean coverage for the theorem.
  type Entry = {
    metadata: bool,
    rustFile: bool,
    rustType: bool,
    predicateFile: bool,
    predicate: bool,
    theoremFile: bool,
    theorem: bool,
    theoremTarget: bool,
    theoremAxiomAudit: bool,
  }

  pure def verdict(e: Entry): str =
    if (not(e.metadata)) "invalid-metadata"
    else if (not(e.rustFile)) "missing-rust-file"
    else if (not(e.rustType)) "missing-rust-type"
    else if (not(e.predicateFile)) "missing-predicate-file"
    else if (not(e.predicate)) "missing-predicate"
    else if (not(e.theoremFile)) "missing-theorem-file"
    else if (not(e.theorem)) "missing-theorem"
    else if (not(e.theoremTarget)) "missing-theorem-target"
    else if (not(e.theoremAxiomAudit)) "missing-theorem-axiom-audit"
    else "valid"

  // An entry the CLI can observe: a missing file can declare no Rust type, Lean predicate, or
  // correspondence theorem; without both files no Lean Verify target covers them, and without
  // a target no axioms file covers the theorem.
  pure def realizable(e: Entry): bool = and {
    not(e.rustFile) implies not(e.rustType),
    not(e.predicateFile) implies not(e.predicate),
    not(e.theoremFile) implies not(e.theorem),
    (not(e.theoremFile) or not(e.rustFile)) implies not(e.theoremTarget),
    not(e.theoremTarget) implies not(e.theoremAxiomAudit),
  }

  pure def entry(
    metadata: bool,
    rustFile: bool,
    rustType: bool,
    predicateFile: bool,
    predicate: bool,
    theoremFile: bool,
    theorem: bool,
    theoremTarget: bool,
    theoremAxiomAudit: bool
  ): Entry = {
    metadata: metadata,
    rustFile: rustFile,
    rustType: rustType,
    predicateFile: predicateFile,
    predicate: predicate,
    theoremFile: theoremFile,
    theorem: theorem,
    theoremTarget: theoremTarget,
    theoremAxiomAudit: theoremAxiomAudit,
  }

  pure val cases = [
    entry(true, true, true, true, true, true, true, true, true),
    entry(false, true, true, true, true, true, true, true, true),
    entry(true, false, false, true, true, true, true, false, false),
    entry(true, true, false, true, true, true, true, true, true),
    entry(true, true, true, false, false, true, true, true, true),
    entry(true, true, true, true, false, true, true, true, true),
    entry(true, true, true, true, true, false, false, false, false),
    entry(true, true, true, true, true, true, false, true, false),
    entry(true, true, true, true, true, true, true, false, false),
    entry(true, true, true, true, true, true, true, true, false),
    entry(false, false, false, false, false, false, false, false, false),
    entry(true, false, false, false, false, false, false, false, false),
    entry(true, true, false, true, false, true, false, false, false),
    entry(true, true, true, true, false, true, false, true, false),
  ]

  // Summary across all entries under ledger/domain-primitives/.
  type Catalogue = { nonEmpty: bool, uniqueNames: bool, allValid: bool }

  pure def catalogueVerdict(c: Catalogue): str =
    if (not(c.nonEmpty)) "empty-catalogue"
    else if (not(c.uniqueNames)) "duplicate-name"
    else if (not(c.allValid)) "invalid-entries"
    else "ok"

  pure def catalogue(nonEmpty: bool, uniqueNames: bool, allValid: bool): Catalogue = {
    nonEmpty: nonEmpty,
    uniqueNames: uniqueNames,
    allValid: allValid,
  }

  pure def realizableCatalogue(c: Catalogue): bool =
    not(c.nonEmpty) implies and { c.uniqueNames, c.allValid }

  pure val catalogues = [
    catalogue(true, true, true),
    catalogue(false, true, true),
    catalogue(true, false, true),
    catalogue(true, false, false),
    catalogue(true, true, false),
    catalogue(true, true, true),
    catalogue(false, true, true),
    catalogue(true, false, true),
    catalogue(true, true, false),
    catalogue(true, false, false),
    catalogue(true, true, false),
    catalogue(true, true, true),
    catalogue(true, false, true),
    catalogue(true, true, false),
  ]

  var index: int
  var current: Entry
  var result: str
  var currentCatalogue: Catalogue
  var catalogueResult: str

  action visit(i: int): bool = all {
    index' = i,
    current' = cases[i],
    result' = verdict(cases[i]),
    currentCatalogue' = catalogues[i],
    catalogueResult' = catalogueVerdict(catalogues[i]),
  }

  action init = visit(0)
  action step = visit((index + 1) % cases.length())

  val accepted = and {
    current.metadata,
    current.rustFile,
    current.rustType,
    current.predicateFile,
    current.predicate,
    current.theoremFile,
    current.theorem,
    current.theoremTarget,
    current.theoremAxiomAudit,
  }

  val catalogueAccepted = and {
    currentCatalogue.nonEmpty,
    currentCatalogue.uniqueNames,
    currentCatalogue.allValid,
  }

  val covered = Set(
    "valid",
    "invalid-metadata",
    "missing-rust-file",
    "missing-rust-type",
    "missing-predicate-file",
    "missing-predicate",
    "missing-theorem-file",
    "missing-theorem",
    "missing-theorem-target",
    "missing-theorem-axiom-audit",
  ).forall(v => cases.indices().exists(i => verdict(cases[i]) == v))

  val catalogueCovered = Set(
    "ok",
    "empty-catalogue",
    "duplicate-name",
    "invalid-entries",
  ).forall(v => catalogues.indices().exists(i => catalogueVerdict(catalogues[i]) == v))

  val safe = and {
    covered,
    catalogueCovered,
    catalogues.length() == cases.length(),
    realizable(current),
    realizableCatalogue(currentCatalogue),
    (result == "valid") == accepted,
    (catalogueResult == "ok") == catalogueAccepted,
  }

  run verdictsTest = init
    .then(all { assert(result == "valid"), step })
    .then(all { assert(result == "invalid-metadata"), step })
    .then(all { assert(result == "missing-rust-file"), step })
    .then(all { assert(result == "missing-rust-type"), step })
    .then(all { assert(result == "missing-predicate-file"), step })
    .then(all { assert(result == "missing-predicate"), step })
    .then(all { assert(result == "missing-theorem-file"), step })
    .then(all { assert(result == "missing-theorem"), step })
    .then(all { assert(result == "missing-theorem-target"), step })
    .then(all { assert(result == "missing-theorem-axiom-audit"), step })

  run catalogueTest = init
    .then(all { assert(catalogueResult == "ok"), step })
    .then(all { assert(catalogueResult == "empty-catalogue"), step })
    .then(all { assert(catalogueResult == "duplicate-name"), step })
    .then(all { assert(catalogueResult == "duplicate-name"), step })
    .then(all { assert(catalogueResult == "invalid-entries"), step })
}
