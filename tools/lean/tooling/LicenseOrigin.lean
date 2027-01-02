-- SPDX-License-Identifier: Apache-2.0
import LicenseOrigin.Funs

/-! Proofs for `tools/xtask/check-domain/src/license_origin.rs` (#4168). The statements are the rules
of `docs/design/issue-206-license-policy.md` §3.1 about a Lightbend notice, for notices of every
length, every evidence, every manifest row and every upstream file, and also for facts that the
caller has not read yet.

Outline: `summary_eq` turns the loop over the lines into three questions about the list. Each verdict
then is a finite case split, and each theorem compares it with a rule in words of the policy. -/

open Aeneas Aeneas.Std Result
namespace check_domain.license_origin

/-! ### The policy -/

/-- A line names Lightbend as holder, alone or with others. -/
def NamesLightbend (lines : Slice NoticeLine) : Prop :=
  ∃ l ∈ lines.val, l.holder = .Lightbend ∨ l.holder = .Shared

/-- A line names a holder other than Lightbend. -/
def NamesOther (lines : Slice NoticeLine) : Prop :=
  ∃ l ∈ lines.val, l.holder = .Other ∨ l.holder = .Shared

/-- Every line of the old notice stays, except the ones of Lightbend alone. -/
def KeepsOthers (lines : Slice NoticeLine) : Prop :=
  ∀ l ∈ lines.val, l.holder = .Lightbend ∨ l.stays = true

/-- The file names Pekko, the ledger records it, or its module root was ported for certain. -/
def Proven (o : Origin) : Prop :=
  o.own = .NamesPekko ∨ o.own = .Ledger ∨ o.own = .PortMarker ∨ o.root = .PortMarker

/-- Nothing at all hints at Pekko: not even a generic word or an equal name. -/
def Untied (o : Origin) : Prop := o.own = .Nothing ∧ o.root ≠ .PortMarker

/-- No version of the file hints at Pekko. -/
def UntiedVersions (v : Versions) : Prop := Untied v.now ∧ ∀ b, v.base = some b → Untied b

/-- The manifest has no row for the file, or one that found it self-authored under `Apache-2.0`. -/
def FreeRow (row : Option ManifestRow) : Prop :=
  ∀ r, row = some r → r.self_authored = true ∧ r.apache = true

/-- Each possible upstream file is under the ASF notice alone, and the new notice is theirs. -/
def AsfOnly (s : Sources) : Prop := s.lightbend = false ∧ s.named = true ∧ s.rendered = true

/-! ### The loop over the lines -/

private def lightbendIn (l : NoticeLine) : Bool :=
  match l.holder with | .Lightbend | .Shared => true | _ => false

private def otherIn (l : NoticeLine) : Bool :=
  match l.holder with | .Other | .Shared => true | _ => false

private def lostIn (l : NoticeLine) : Bool :=
  match l.holder with | .Lightbend => false | _ => !l.stays

private theorem ok_of {α : Type} {m : Result α} {p : α → Prop} (h : m ⦃ r => p r ⦄) :
    ∃ r, m = ok r ∧ p r := by
  cases hm : m with
  | ret r => exact ⟨r, rfl, by simpa [hm] using h⟩
  | _ => simp_all

private theorem names_lightbend_eq (l : NoticeLine) : names_lightbend l.holder = ok (lightbendIn l) := by
  unfold names_lightbend lightbendIn
  cases l.holder <;> rfl

private theorem names_other_eq (l : NoticeLine) : names_other l.holder = ok (otherIn l) := by
  unfold names_other otherIn
  cases l.holder <;> rfl

private theorem is_other_loss_eq (l : NoticeLine) : is_other_loss l = ok (lostIn l) := by
  unfold is_other_loss lostIn
  cases l.stays <;> cases l.holder <;> simp

private theorem summary_loop_eq (lines : Slice NoticeLine) (a b c : Bool) (index : Usize) :
    summary_loop lines a b c index =
      ok (a || (lines.val.drop index.val).any lightbendIn, b || (lines.val.drop index.val).any otherIn,
        c || (lines.val.drop index.val).any lostIn) := by
  unfold summary_loop
  by_cases hi : index.val < lines.val.length
  · have ci : index < Slice.len lines := by scalar_tac
    obtain ⟨line, el, hl⟩ := ok_of (Slice.index_usize_spec lines index hi)
    obtain ⟨next, en, hn⟩ := ok_of (Usize.add_spec (x := index) (y := 1#usize) (by scalar_tac))
    have hn : next.val = index.val + 1 := by scalar_tac
    simp only [ci, ite_true, el, bind_ok, names_lightbend_eq, names_other_eq, is_other_loss_eq, en]
    rw [summary_loop_eq lines _ _ _ next, hn, List.drop_eq_getElem_cons hi, ← hl]
    simp [Bool.or_assoc]
  · have ci : ¬ index < Slice.len lines := by scalar_tac
    simp [ci, List.drop_eq_nil_of_le (not_lt.mp hi)]
termination_by lines.val.length - index.val
decreasing_by scalar_tac

private theorem summary_eq (lines : Slice NoticeLine) :
    summary lines =
      ok { lightbend := lines.val.any lightbendIn, other := lines.val.any otherIn,
           other_lost := lines.val.any lostIn } := by
  simp [summary, summary_loop_eq]

private theorem names_lightbend_iff (lines : Slice NoticeLine) :
    NamesLightbend lines ↔ lines.val.any lightbendIn = true := by
  simp only [NamesLightbend, List.any_eq_true]
  refine exists_congr fun l => and_congr_right fun _ => ?_
  unfold lightbendIn
  cases l.holder <;> simp

private theorem names_other_iff (lines : Slice NoticeLine) :
    NamesOther lines ↔ lines.val.any otherIn = true := by
  simp only [NamesOther, List.any_eq_true]
  refine exists_congr fun l => and_congr_right fun _ => ?_
  unfold otherIn
  cases l.holder <;> simp

private theorem keeps_others_iff (lines : Slice NoticeLine) :
    KeepsOthers lines ↔ lines.val.any lostIn = false := by
  simp only [KeepsOthers, List.any_eq_false]
  refine forall_congr' fun l => imp_congr_right fun _ => ?_
  unfold lostIn
  cases l.holder <;> cases l.stays <;> simp

private theorem is_proven_eq (o : Origin) [Decidable (Proven o)] : is_proven o = ok (decide (Proven o)) := by
  obtain ⟨own, root⟩ := o
  cases own <;> cases root <;> simp [is_proven, Proven]

private theorem is_tied_eq (o : Origin) [Decidable (Untied o)] : is_tied o = ok (!decide (Untied o)) := by
  obtain ⟨own, root⟩ := o
  cases own <;> cases root <;> simp [is_tied, Untied]

/-! ### Who may gain a Lightbend notice -/

/-- A notice passes exactly when it does not name Lightbend, a predecessor already did, or the origin
is proven. -/
theorem gain_accepted_iff (now before : Slice NoticeLine) (origin : Option Origin) :
    gain_verdict now before origin = ok .Accepted ↔
      (NamesLightbend now → NamesLightbend before ∨ ∃ o, origin = some o ∧ Proven o) := by
  classical
  rw [names_lightbend_iff, names_lightbend_iff]
  unfold gain_verdict
  simp only [summary_eq, bind_ok]
  cases now.val.any lightbendIn <;> cases before.val.any lightbendIn <;> cases origin with
  | none => simp
  | some o => by_cases h : Proven o <;> simp [is_proven_eq, h]

/-- The origin is asked for exactly when it decides. -/
theorem gain_read_iff (now before : Slice NoticeLine) (origin : Option Origin) :
    gain_verdict now before origin = ok .ReadOrigin ↔
      NamesLightbend now ∧ ¬ NamesLightbend before ∧ origin = none := by
  classical
  rw [names_lightbend_iff, names_lightbend_iff]
  unfold gain_verdict
  simp only [summary_eq, bind_ok]
  cases now.val.any lightbendIn <;> cases before.val.any lightbendIn <;> cases origin with
  | none => simp
  | some o => by_cases h : Proven o <;> simp [is_proven_eq, h]

/-- A notice is refused exactly when it is a new one of Lightbend and the origin is read and not proven. -/
theorem gain_unproven_iff (now before : Slice NoticeLine) (origin : Option Origin) :
    gain_verdict now before origin = ok .Unproven ↔
      NamesLightbend now ∧ ¬ NamesLightbend before ∧ ∃ o, origin = some o ∧ ¬ Proven o := by
  classical
  rw [names_lightbend_iff, names_lightbend_iff]
  unfold gain_verdict
  simp only [summary_eq, bind_ok]
  cases now.val.any lightbendIn <;> cases before.val.any lightbendIn <;> cases origin with
  | none => simp
  | some o => by_cases h : Proven o <;> simp [is_proven_eq, h]

/-- A new Lightbend notice is refused when the file has only generic words of a port or an equal name,
and its module root has no port marker. -/
theorem guess_gains_nothing (now before : Slice NoticeLine) (o : Origin) (new : NamesLightbend now)
    (absent : ¬ NamesLightbend before) (guess : o.own = .GenericWords ∨ o.own = .EqualName ∨ o.own = .Nothing)
    (root : o.root ≠ .PortMarker) : gain_verdict now before (some o) = ok .Unproven := by
  classical
  rw [names_lightbend_iff] at new absent
  have unproven : ¬ Proven o := by
    rcases guess with h | h | h <;> simp [Proven, h, root]
  simp [gain_verdict, summary_eq, new, absent, is_proven_eq, unproven]

/-! ### Who may become an original file -/

/-- Only a row that found the file self-authored under `Apache-2.0` reserves nothing. -/
theorem row_reserves_iff (row : ManifestRow) :
    row_reserves row = ok false ↔ row.self_authored = true ∧ row.apache = true := by
  obtain ⟨self_authored, apache⟩ := row
  cases self_authored <;> cases apache <;> simp [row_reserves]

private theorem free_row_iff (row : ManifestRow) :
    FreeRow (some row) ↔ row.self_authored = true ∧ row.apache = true := by
  simp [FreeRow]

private theorem row_reserves_eq (row : ManifestRow) [Decidable (FreeRow (some row))] :
    row_reserves row = ok (!decide (FreeRow (some row))) := by
  obtain ⟨self_authored, apache⟩ := row
  cases self_authored <;> cases apache <;> simp [free_row_iff, row_reserves]

open Classical in
private theorem original_eq (row : Option ManifestRow) (before : Slice NoticeLine)
    (versions : Option Versions) :
    original_verdict row before versions = ok
      (if ¬ FreeRow row then .ReservedRow
       else if ¬ NamesLightbend before ∨ NamesOther before then .OtherHolder
       else match versions with
         | none => .ReadOrigin
         | some v => if UntiedVersions v then .Accepted else .TiedToPekko) := by
  have free_none : FreeRow none := by simp [FreeRow]
  unfold original_verdict
  simp only [names_lightbend_iff, names_other_iff, summary_eq, bind_ok]
  generalize before.val.any lightbendIn = lightbend
  generalize before.val.any otherIn = other
  rcases row with _ | row
  · cases lightbend <;> cases other <;>
      rcases versions with _ | ⟨_ | base, now⟩
    all_goals first
      | simp [free_none]; done
      | by_cases here : Untied now <;> simp [free_none, is_tied_eq, UntiedVersions, here]; done
      | by_cases here : Untied now <;> by_cases was : Untied base <;>
          simp [free_none, is_tied_eq, UntiedVersions, here, was]
  · by_cases free : FreeRow (some row)
    · cases lightbend <;> cases other <;>
        rcases versions with _ | ⟨_ | base, now⟩
      all_goals first
        | simp [free, row_reserves_eq]; done
        | by_cases here : Untied now <;> simp [free, row_reserves_eq, is_tied_eq, UntiedVersions, here]; done
        | by_cases here : Untied now <;> by_cases was : Untied base <;>
            simp [free, row_reserves_eq, is_tied_eq, UntiedVersions, here, was]
    · simp [free, row_reserves_eq]

/-- A row of the manifest that is not a self-authored `Apache-2.0` one always refuses. -/
theorem reserved_iff (row : Option ManifestRow) (before : Slice NoticeLine)
    (versions : Option Versions) :
    original_verdict row before versions = ok .ReservedRow ↔ ¬ FreeRow row := by
  rw [original_eq]
  repeat' split
  all_goals simp_all

/-- A reviewed original loses its notice exactly when no row reserves it, the notice is one of Lightbend
alone, and nothing ties the file to Pekko, neither in the base commit nor now. -/
theorem original_accepted_iff (row : Option ManifestRow) (before : Slice NoticeLine)
    (versions : Option Versions) :
    original_verdict row before versions = ok .Accepted ↔
      FreeRow row ∧ NamesLightbend before ∧ ¬ NamesOther before ∧
        ∃ v, versions = some v ∧ UntiedVersions v := by
  rw [original_eq]
  repeat' split
  all_goals first | (simp_all; done) | (simp_all; tauto)

/-- The origin is asked for exactly when it decides. -/
theorem original_read_iff (row : Option ManifestRow) (before : Slice NoticeLine)
    (versions : Option Versions) :
    original_verdict row before versions = ok .ReadOrigin ↔
      FreeRow row ∧ NamesLightbend before ∧ ¬ NamesOther before ∧ versions = none := by
  rw [original_eq]
  repeat' split
  all_goals first | (simp_all; done) | (simp_all; tauto)

/-- Evidence of the base commit keeps the notice, whatever the change does to the file and whatever the
manifest row says. A generic word or an equal name is enough for that. -/
theorem base_evidence_stays (row : Option ManifestRow) (before : Slice NoticeLine) (base current : Origin)
    (tied : ¬ Untied base) :
    original_verdict row before (some { base := some base, now := current }) ≠ ok .Accepted := by
  rw [Ne, original_accepted_iff]
  rintro ⟨_, _, _, v, hv, untied⟩
  obtain rfl := Option.some.inj hv
  exact tied (untied.2 base rfl)

/-- Evidence in the current file keeps the notice as well. -/
theorem current_evidence_stays (row : Option ManifestRow) (before : Slice NoticeLine) (base : Option Origin)
    (current : Origin) (tied : ¬ Untied current) :
    original_verdict row before (some { base := base, now := current }) ≠ ok .Accepted := by
  rw [Ne, original_accepted_iff]
  rintro ⟨_, _, _, v, hv, untied⟩
  obtain rfl := Option.some.inj hv
  exact tied untied.1

/-! ### Whose notice may become the one of the ASF alone -/

private theorem is_empty_eq (lines : Slice NoticeLine) :
    core.slice.Slice.is_empty lines = ok (decide (lines.val = [])) := by
  simp [core.slice.Slice.is_empty]

open Classical in
private theorem swap_eq (before now : Slice NoticeLine) (sources : Option Sources) :
    swap_verdict before now sources = ok
      (if ¬ NamesLightbend before then .NoLightbendBefore
       else if now.val = [] ∨ NamesLightbend now then .NoAsfNotice
       else if ¬ KeepsOthers before then .OtherNoticeLost
       else match sources with
         | none => .ReadSources
         | some s =>
           if s.lightbend = true then .LightbendSource
           else if s.named = false then .NoNamedSource
           else if s.rendered = false then .OtherSource
           else .Accepted) := by
  unfold swap_verdict
  simp only [summary_eq, is_empty_eq, bind_ok, names_lightbend_iff, keeps_others_iff]
  by_cases empty : now.val = []
  · cases before.val.any lightbendIn <;> simp [empty]
  · cases before.val.any lightbendIn <;> cases now.val.any lightbendIn <;> cases before.val.any lostIn <;>
      rcases sources with _ | ⟨lightbend, named, rendered⟩
    all_goals first
      | simp [empty]; done
      | cases lightbend <;> cases named <;> cases rendered <;> simp [empty]

/-- The notice of an upstream file replaces one of Lightbend exactly when it does not name Lightbend, no
other notice is lost, and each possible upstream file is under the ASF notice alone. -/
theorem swap_accepted_iff (before now : Slice NoticeLine) (sources : Option Sources) :
    swap_verdict before now sources = ok .Accepted ↔
      NamesLightbend before ∧ now.val ≠ [] ∧ ¬ NamesLightbend now ∧ KeepsOthers before ∧
        ∃ s, sources = some s ∧ AsfOnly s := by
  rw [swap_eq]
  repeat' split
  all_goals first | (simp_all [AsfOnly]; done) | (simp_all [AsfOnly]; tauto)

/-- The upstream files are asked for exactly when they decide. -/
theorem swap_read_iff (before now : Slice NoticeLine) (sources : Option Sources) :
    swap_verdict before now sources = ok .ReadSources ↔
      NamesLightbend before ∧ now.val ≠ [] ∧ ¬ NamesLightbend now ∧ KeepsOthers before ∧ sources = none := by
  rw [swap_eq]
  repeat' split
  all_goals first | (simp_all; done) | (simp_all; tauto)

/-- A line that names Lightbend together with somebody else is never lost in a swap. -/
theorem shared_line_stays (before now : Slice NoticeLine) (sources : Option Sources) (l : NoticeLine)
    (here : l ∈ before.val) (shared : l.holder = .Shared) (lost : l.stays = false) :
    swap_verdict before now sources ≠ ok .Accepted := by
  rw [Ne, swap_accepted_iff]
  rintro ⟨_, _, _, keeps, _⟩
  have := keeps l here
  simp [shared, lost] at this

end check_domain.license_origin
