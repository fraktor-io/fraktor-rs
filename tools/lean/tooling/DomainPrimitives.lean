-- SPDX-License-Identifier: Apache-2.0
import DomainPrimitives.Funs

/-!
Proofs for `domain-primitives-domain` (`tools/xtask/domain-primitives-domain/src/lib.rs`),
translating the invariants of `tools/xtask/specs/domain_primitives.qnt` (#1375, #1379):
- `safe` / `accepted` -> `valid_iff`, `invalid_metadata`, `missing_rust_file`,
  `missing_rust_type`, `missing_predicate_file`, `missing_predicate`,
  `missing_theorem_file`, `missing_theorem`, `missing_theorem_target`,
  `missing_theorem_axiom_audit`, `total`
- `catalogueAccepted` -> `catalogue_ok_iff`, `empty_catalogue_rejected`,
  `duplicate_name_rejected`, `invalid_entries_rejected`, `catalogue_total`
- identifier byte predicates -> `dash_never_starts`, `dash_never_continues`,
  `ident_never_starts_with_dash`, `underscore_and_letters_start`, `digit_only_continues`
-/

open Aeneas Aeneas.Std Result
namespace domain_primitives_domain

theorem invalid_metadata (rf rt pf pd tf td tt ta : Bool) :
    verdict ⟨false, rf, rt, pf, pd, tf, td, tt, ta⟩ = ok Verdict.InvalidMetadata := rfl

theorem missing_rust_file (rt pf pd tf td tt ta : Bool) :
    verdict ⟨true, false, rt, pf, pd, tf, td, tt, ta⟩ = ok Verdict.MissingRustFile := rfl

theorem missing_rust_type (pf pd tf td tt ta : Bool) :
    verdict ⟨true, true, false, pf, pd, tf, td, tt, ta⟩ = ok Verdict.MissingRustType := rfl

theorem missing_predicate_file (pd tf td tt ta : Bool) :
    verdict ⟨true, true, true, false, pd, tf, td, tt, ta⟩ = ok Verdict.MissingPredicateFile := rfl

theorem missing_predicate (tf td tt ta : Bool) :
    verdict ⟨true, true, true, true, false, tf, td, tt, ta⟩ = ok Verdict.MissingPredicate := rfl

theorem missing_theorem_file (td tt ta : Bool) :
    verdict ⟨true, true, true, true, true, false, td, tt, ta⟩ = ok Verdict.MissingTheoremFile := rfl

theorem missing_theorem (tt ta : Bool) :
    verdict ⟨true, true, true, true, true, true, false, tt, ta⟩ = ok Verdict.MissingTheorem := rfl

theorem missing_theorem_target (ta : Bool) :
    verdict ⟨true, true, true, true, true, true, true, false, ta⟩ = ok Verdict.MissingTheoremTarget := rfl

theorem missing_theorem_axiom_audit :
    verdict ⟨true, true, true, true, true, true, true, true, false⟩ = ok Verdict.MissingTheoremAxiomAudit := rfl

/-- An entry passes validation if and only if its metadata, Rust file and type, Lean predicate file
and declaration, correspondence theorem file and declaration, Lean Verify target registration, and
target `Axioms.lean` audit coverage all hold. -/
theorem valid_iff (e : Entry) :
    verdict e = ok Verdict.Valid ↔
      e.metadata = true ∧ e.rust_file = true ∧ e.rust_type = true ∧
        e.predicate_file = true ∧ e.predicate_decl = true ∧
        e.theorem_file = true ∧ e.theorem_decl = true ∧
        e.theorem_target = true ∧ e.theorem_axiom_audit = true := by
  obtain ⟨m, rf, rt, pf, pd, tf, td, tt, ta⟩ := e
  cases m
  · simp [verdict]
  · cases rf
    · simp [verdict]
    · cases rt
      · simp [verdict]
      · cases pf
        · simp [verdict]
        · cases pd
          · simp [verdict]
          · cases tf
            · simp [verdict]
            · cases td
              · simp [verdict]
              · cases tt
                · simp [verdict]
                · cases ta <;> simp [verdict]

/-- The entry verdict never fails. -/
theorem total (e : Entry) : ∃ v, verdict e = ok v := by
  obtain ⟨m, rf, rt, pf, pd, tf, td, tt, ta⟩ := e
  cases m
  · exact ⟨_, rfl⟩
  · cases rf
    · exact ⟨_, rfl⟩
    · cases rt
      · exact ⟨_, rfl⟩
      · cases pf
        · exact ⟨_, rfl⟩
        · cases pd
          · exact ⟨_, rfl⟩
          · cases tf
            · exact ⟨_, rfl⟩
            · cases td
              · exact ⟨_, rfl⟩
              · cases tt
                · exact ⟨_, rfl⟩
                · cases ta <;> exact ⟨_, rfl⟩

theorem empty_catalogue_rejected (u a : Bool) :
    catalogue_verdict ⟨false, u, a⟩ = ok CatalogueVerdict.EmptyCatalogue := rfl

theorem duplicate_name_rejected (a : Bool) :
    catalogue_verdict ⟨true, false, a⟩ = ok CatalogueVerdict.DuplicateName := rfl

theorem invalid_entries_rejected :
    catalogue_verdict ⟨true, true, false⟩ = ok CatalogueVerdict.InvalidEntries := rfl

/-- The catalogue check succeeds if and only if the catalogue is non-empty, every entry has a
unique name, and every entry is valid. -/
theorem catalogue_ok_iff (c : Catalogue) :
    catalogue_verdict c = ok CatalogueVerdict.Ok ↔
      c.non_empty = true ∧ c.unique_names = true ∧ c.all_valid = true := by
  obtain ⟨ne, u, a⟩ := c
  cases ne <;> cases u <;> cases a <;> simp [catalogue_verdict]

/-- The catalogue verdict never fails. -/
theorem catalogue_total (c : Catalogue) : ∃ v, catalogue_verdict c = ok v := by
  obtain ⟨ne, u, a⟩ := c
  cases ne <;> cases u <;> cases a <;> exact ⟨_, rfl⟩

/-- `-` (45) neither begins nor continues an identifier segment. -/
theorem dash_never_starts : ident_start 45#u8 = ok false := by
  first | rfl | decide | simp [ident_start]

theorem dash_never_continues : ident_continue 45#u8 = ok false := by
  first | rfl | decide | simp [ident_continue, ident_start]

theorem ident_never_starts_with_dash (b : U8) (h : ident_start b = ok true) : b ≠ 45#u8 := by
  intro hb
  subst hb
  rw [dash_never_starts] at h
  simp at h

/-- `_` (95) and ASCII letters at both ends of each range start an identifier; a digit (`0`, 48)
only continues one. -/
theorem underscore_and_letters_start :
    ident_start 95#u8 = ok true ∧ ident_start 97#u8 = ok true ∧ ident_start 122#u8 = ok true ∧
      ident_start 65#u8 = ok true ∧ ident_start 90#u8 = ok true := by
  first | exact ⟨rfl, rfl, rfl, rfl, rfl⟩ | decide | simp [ident_start]

theorem digit_only_continues : ident_start 48#u8 = ok false ∧ ident_continue 48#u8 = ok true := by
  first | exact ⟨rfl, rfl⟩ | decide | simp [ident_continue, ident_start]

end domain_primitives_domain
