-- SPDX-License-Identifier: Apache-2.0
import ForwardTrace.Funs

/-!
The trace rules of `specs/forward/` (#1001). Target `ForwardTrace` extracts only the decisions
over facts (`check_status`, `check_ref`, `check_links`) and the byte classes of the reference parts.
The functions that read text into those facts (`parse_status`, `upstream_ref`, and the part scans
behind it) are not extracted. The Rust tests in `tools/xtask/tests/forward_trace_domain.rs` cover
them, with negative controls. For the byte classes, this file shows only that the five delimiters
`#`, `.`, `/`, `:`, and `@` belong to none of them.
-/

open Aeneas Aeneas.Std Result
namespace forward_trace_domain
open status status_word status_tags status_verdict ref_form ref_verdict presence link_verdict

/-- A scenario is accepted exactly when it carries one status tag naming `forward-draft` or
`reviewed`, and it keeps the status it names. -/
theorem status_closed_set (t : StatusTags) (s : Status) :
    check_status t = ok (.Accepted s) ↔
      (t = .One .ForwardDraft ∧ s = .ForwardDraft) ∨ (t = .One .Reviewed ∧ s = .Reviewed) := by
  cases t with
  | Missing => cases s <;> simp [check_status]
  | One w => cases w <;> cases s <;> simp [check_status]
  | Several => cases s <;> simp [check_status]

/-- `reverse-draft`, the opening status of `specs/requirements/`, is named, not accepted. -/
theorem reverse_draft_rejected : check_status (.One .ReverseDraft) = ok .ReverseDraft := rfl

/-- A reference is well formed exactly when it is pinned to the upstream tag and takes one of the
two forms with every part well formed. -/
theorem upstream_ref_well_formed (f : RefForm) (pinned : Bool) :
    check_ref f pinned = ok .WellFormed ↔ pinned = true ∧ (f = .Hocon true ∨ f = .Suite true true) := by
  cases f with
  | Hocon anchor => cases anchor <;> cases pinned <;> simp [check_ref]
  | Suite suite c => cases suite <;> cases c <;> cases pinned <;> simp [check_ref]
  | Unknown => cases pinned <;> simp [check_ref]

/-- Text in neither form, a line-numbered path among it, is rejected whatever its tag. -/
theorem unknown_form_rejected (pinned : Bool) : check_ref .Unknown pinned = ok .UnknownForm := by
  cases pinned <;> rfl

/-- `#` (35), `.` (46), `/` (47), `:` (58), and `@` (64) never occur in an anchor, so an anchor
carries no directory, line number, or second tag. -/
theorem anchor_excludes_delimiters :
    anchor_byte 35#u8 = ok false ∧ anchor_byte 46#u8 = ok false ∧ anchor_byte 47#u8 = ok false ∧
      anchor_byte 58#u8 = ok false ∧ anchor_byte 64#u8 = ok false := by
  exact ⟨rfl, rfl, rfl, rfl, rfl⟩

/-- The same delimiters never begin or continue a suite or case name, so a suite reference splits
at its one `.scala::` and carries no directory or line number. `ident_continue` calls `ident_start`,
which calls `suite_start`, and `rfl` cannot evaluate through the bind of the irreducible `Result`, so
each bind is stepped with `bind_tc_ok`. -/
theorem name_excludes_delimiters :
    ident_continue 35#u8 = ok false ∧ ident_continue 46#u8 = ok false ∧ ident_continue 47#u8 = ok false ∧
      ident_continue 58#u8 = ok false ∧ ident_continue 64#u8 = ok false := by
  have known (x : Result Bool) (v : Bool) (f : Bool → Result Bool) (r : Result Bool)
      (hx : x = ok v) (hf : f v = r) : (do let y ← x; f y) = r := by
    rw [hx]
    exact (bind_tc_ok v f).trans hf
  refine ⟨?_, ?_, ?_, ?_, ?_⟩
  all_goals
    unfold ident_continue ident_start
    apply known _ false
    · apply known _ false
      · rfl
      · rfl
    · rfl

/-- The scenario links are total: a scenario is linked exactly when `scenarios.feature` and
`links.yaml` both name it and its entry has Quint runs or an excluded reason. -/
theorem scenario_links_total (p : Presence) (quint : Bool) :
    check_links p quint = ok .Linked ↔ p = .Both ∧ quint = true := by
  cases p <;> cases quint <;> simp [check_links]

/-- A scenario without a links entry is rejected whatever else holds. -/
theorem unlinked_scenario_rejected (quint : Bool) : check_links .Feature quint = ok .Unlinked := by
  cases quint <;> rfl

/-- A links entry without a scenario is rejected whatever else holds. -/
theorem orphan_link_rejected (quint : Bool) : check_links .Links quint = ok .Orphan := by
  cases quint <;> rfl

end forward_trace_domain
