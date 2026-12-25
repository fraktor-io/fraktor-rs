// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface

// Public contract rules for the hash-verified ITF trace cache decision logic
// (`tools/xtask/itf-cache-domain`, #2879, #2887).
//
// Apache Pekko v2.0.0 has no counterpart: this is repository verification tooling.
module itf_cache_rules {
  type Observation = {
    schemaVersion: int,
    schemaValid: bool,
    closureObs: str,
    tracePresent: bool,
    hashMatches: bool,
    jsonValid: bool,
    hasNonEmptyStates: bool,
    metaValid: bool,
    kind: str,
    manifestMbt: bool,
    traceHasMbtMeta: bool,
    symbolPresentInQnt: bool,
    requireFullCoverage: bool,
    replaysReadable: bool,
    requiredTargets: int,
    uncoveredTargets: int,
    orphanedEntries: int,
    entryVerdict: str,
    closureVerdict: str,
    traceVerdict: str,
    coverageVerdict: str,
    manifestVerdict: str,
  }

  type Contract = {
    broken: bool,
  }

  pure val fresh: Contract = { broken: false }

  pure def kindConsistent(kind: str, manifestMbt: bool, traceHasMbtMeta: bool): bool =
    if (kind == "run") manifestMbt == traceHasMbtMeta
    else and { not(manifestMbt), not(traceHasMbtMeta) }

  pure def expectedEntryPasses(o: Observation): bool = and {
    o.schemaValid,
    o.closureObs == "hash_matches",
    o.tracePresent,
    o.hashMatches,
    o.jsonValid,
    o.hasNonEmptyStates,
    o.metaValid,
    kindConsistent(o.kind, o.manifestMbt, o.traceHasMbtMeta),
    o.symbolPresentInQnt,
  }

  pure def expectedCoveragePasses(o: Observation): bool =
    if (not(o.requireFullCoverage)) true
    else and {
      o.replaysReadable,
      o.requiredTargets > 0,
      o.uncoveredTargets == 0,
      o.orphanedEntries == 0,
    }

  pure def observationHolds(o: Observation): bool = and {
    // Static schema failure must reject before inspecting filesystem observations.
    (not(o.schemaValid)) implies (o.entryVerdict == "schema_failed"),
    // Entry passes iff schema, dual SHA-256, ITF structure, kind/mbt, and symbol all hold.
    (o.entryVerdict == "pass") iff expectedEntryPasses(o),
    // Dual SHA-256 closure mismatch or error must never yield ok closure verdict.
    (o.closureVerdict == "ok") iff (o.closureObs == "hash_matches"),
    // Trace structural/kind/symbol check passes iff every Req 2 condition holds.
    (o.traceVerdict == "valid") iff and {
      o.tracePresent,
      o.hashMatches,
      o.jsonValid,
      o.hasNonEmptyStates,
      o.metaValid,
      kindConsistent(o.kind, o.manifestMbt, o.traceHasMbtMeta),
      o.symbolPresentInQnt,
    },
    // Req 1: 1:1 coverage fail-closed when required; skipped only when not required.
    (not(o.requireFullCoverage)) implies (o.coverageVerdict == "not_required"),
    (o.requireFullCoverage) implies ((o.coverageVerdict == "covered") iff expectedCoveragePasses(o)),
    // Top-level manifest gate passes iff schema version == 1, entry passed, and coverage holds.
    (o.manifestVerdict == "pass") iff and {
      o.schemaVersion == 1,
      expectedEntryPasses(o),
      expectedCoveragePasses(o),
    },
  }

  pure def observe(c: Contract, o: Observation): Contract = {
    broken: c.broken or not(observationHolds(o)),
  }

  pure def contractHolds(c: Contract): bool = not(c.broken)
}
