-- SPDX-License-Identifier: Apache-2.0
import BypassMerge.Funs

open Aeneas Aeneas.Std Result
open bypass_merge_domain

namespace BypassMerge

/-! ## Admission -/

/-- The core check a `Core` names. -/
def core_field (c : admission.CoreChecks) : admission.Core → admission.Check
  | .CheckTests => c.check_tests
  | .CheckLints => c.check_lints
  | .FastGates => c.fast_gates
  | .LeanGate => c.lean_gate
  | .QuintGate => c.quint_gate
  | .Readiness => c.readiness

/-- The fact of the snapshot that justifies each rejection reason. -/
def violates (f : admission.PrSnapshot) (p : admission.Policy) : admission.Rejection → Prop
  | .NotOpen => f.state = .Closed
  | .Draft => f.draft = true
  | .WrongBase => f.base_main = false
  | .Fork => f.same_repo = false
  | .HeadMoved => f.head = .Moved
  | .Conflict => f.mergeable = .Conflicting
  | .MergeabilityUnknown => f.mergeable = .Unknown
  | .ThreadsUnresolved => f.threads = .Unresolved
  | .EvidenceIncomplete => f.threads = .Incomplete ∨ f.evidence_complete = false
  | .CheckFailed => f.any_failed = true
  | .CoreNotGreen c => admission.first_not_green f.core = ok (some c)
  | .QuintFullNotGreen => f.quint_full = .Pending ∨ f.quint_full = .Failed
  | .Held => f.hold = .Foreign
  | .NotEligible => p.labelled_ci_or_bug = false ∧ p.allow_non_ci = false

theorem first_not_green_total (c : admission.CoreChecks) : ∃ o, admission.first_not_green c = ok o := by
  unfold admission.first_not_green
  repeat' split
  all_goals exact ⟨_, rfl⟩

theorem first_not_green_none_iff (c : admission.CoreChecks) :
    admission.first_not_green c = ok none ↔
      (c.check_tests = .Success ∧ c.check_lints = .Success ∧ c.fast_gates = .Success ∧
        c.lean_gate = .Success ∧ c.quint_gate = .Success ∧ c.readiness = .Success) := by
  unfold admission.first_not_green
  repeat' split
  all_goals simp_all

/-- The check `first_not_green` names, if any, is not `Success`. -/
def named_not_green (c : admission.CoreChecks) : Option admission.Core → Prop
  | none => True
  | some k => core_field c k ≠ .Success

theorem first_not_green_names_failing (c : admission.CoreChecks) (o : Option admission.Core)
    (h : admission.first_not_green c = ok o) : named_not_green c o := by
  unfold admission.first_not_green at h
  repeat' split at h
  all_goals (simp at h; subst h; simp_all [named_not_green, core_field])

theorem first_not_green_some (c : admission.CoreChecks) (k : admission.Core)
    (h : admission.first_not_green c = ok (some k)) : core_field c k ≠ .Success := by
  have hk := first_not_green_names_failing c (some k) h
  simp only [named_not_green] at hk
  exact hk

theorem judge_total (f : admission.PrSnapshot) (p : admission.Policy) :
    ∃ v, admission.judge f p = ok v := by
  obtain ⟨o, ho⟩ := first_not_green_total f.core
  simp only [admission.judge, ho, bind_ok]
  repeat' split
  all_goals exact ⟨_, rfl⟩

theorem admit_iff_first_not_green (f : admission.PrSnapshot) (p : admission.Policy) :
    admission.judge f p = ok .Admit ↔
      f.state = .Open ∧ f.draft = false ∧ f.base_main = true ∧ f.same_repo = true ∧
        f.head = .Pinned ∧ f.mergeable = .Yes ∧ f.threads = .Resolved ∧
        f.evidence_complete = true ∧ f.any_failed = false ∧
        admission.first_not_green f.core = ok none ∧
        (f.quint_full = .Success ∨ f.quint_full = .Skipped ∨ f.quint_full = .Absent) ∧
        f.hold ≠ .Foreign ∧
        (p.labelled_ci_or_bug = true ∨ p.allow_non_ci = true) := by
  obtain ⟨o, ho⟩ := first_not_green_total f.core
  simp only [admission.judge, ho, bind_ok]
  repeat' split
  all_goals simp_all

/-- A pull request is admitted exactly when every fact allows a bypass merge. -/
theorem admit_iff (f : admission.PrSnapshot) (p : admission.Policy) :
    admission.judge f p = ok .Admit ↔
      f.state = .Open ∧ f.draft = false ∧ f.base_main = true ∧ f.same_repo = true ∧
        f.head = .Pinned ∧ f.mergeable = .Yes ∧ f.threads = .Resolved ∧
        f.evidence_complete = true ∧ f.any_failed = false ∧
        (f.core.check_tests = .Success ∧ f.core.check_lints = .Success ∧ f.core.fast_gates = .Success ∧
          f.core.lean_gate = .Success ∧ f.core.quint_gate = .Success ∧ f.core.readiness = .Success) ∧
        (f.quint_full = .Success ∨ f.quint_full = .Skipped ∨ f.quint_full = .Absent) ∧
        f.hold ≠ .Foreign ∧
        (p.labelled_ci_or_bug = true ∨ p.allow_non_ci = true) := by
  rw [admit_iff_first_not_green, first_not_green_none_iff]

/-- A rerun on a merged pull request is a no-op, whatever else holds. -/
theorem merged_is_noop (f : admission.PrSnapshot) (p : admission.Policy) (h : f.state = .Merged) :
    admission.judge f p = ok .AlreadyMerged := by
  simp [admission.judge, h]

/-- What a verdict claims about the snapshot. Only a rejection claims a fact. -/
def reason_holds (f : admission.PrSnapshot) (p : admission.Policy) : admission.Verdict → Prop
  | .Admit => True
  | .AlreadyMerged => True
  | .Reject r => violates f p r

theorem verdict_reason_sound (f : admission.PrSnapshot) (p : admission.Policy) (v : admission.Verdict)
    (h : admission.judge f p = ok v) : reason_holds f p v := by
  obtain ⟨o, ho⟩ := first_not_green_total f.core
  simp only [admission.judge, ho, bind_ok] at h
  repeat' split at h
  all_goals (simp at h; subst h; simp_all [reason_holds, violates])

/-- The printed rejection reason is always true of the snapshot. -/
theorem reject_reason_sound (f : admission.PrSnapshot) (p : admission.Policy) (r : admission.Rejection)
    (h : admission.judge f p = ok (.Reject r)) : violates f p r := by
  have hv := verdict_reason_sound f p (.Reject r) h
  simp only [reason_holds] at hv
  exact hv

theorem core_reason_names_failing_check (f : admission.PrSnapshot) (p : admission.Policy) (k : admission.Core)
    (h : admission.judge f p = ok (.Reject (.CoreNotGreen k))) : core_field f.core k ≠ .Success := by
  have hv := reject_reason_sound f p (.CoreNotGreen k) h
  simp only [violates] at hv
  exact first_not_green_some f.core k hv

/-- Any core check other than `Success`, including `Stale`, `Untrusted`, `Skipped`, `Missing` and
`Pending`, blocks admission. -/
theorem core_not_green_rejects (f : admission.PrSnapshot) (p : admission.Policy) (k : admission.Core)
    (h : core_field f.core k ≠ .Success) : admission.judge f p ≠ ok .Admit := by
  intro hadm
  have facts := (admit_iff f p).1 hadm
  cases k <;> simp_all [core_field]

theorem foreign_hold_rejects (f : admission.PrSnapshot) (p : admission.Policy) (h : f.hold = .Foreign) :
    admission.judge f p ≠ ok .Admit := by
  intro hadm
  have facts := (admit_iff f p).1 hadm
  simp_all

theorem incomplete_evidence_rejects (f : admission.PrSnapshot) (p : admission.Policy)
    (h : f.evidence_complete = false ∨ f.threads = .Incomplete) : admission.judge f p ≠ ok .Admit := by
  intro hadm
  have facts := (admit_iff f p).1 hadm
  rcases h with h | h <;> simp_all

theorem head_moved_rejects (f : admission.PrSnapshot) (p : admission.Policy) (h : f.head = .Moved) :
    admission.judge f p ≠ ok .Admit := by
  intro hadm
  have facts := (admit_iff f p).1 hadm
  simp_all

/-! ## Queue guard -/

theorem guard_clear_iff (h : queue.QueueHead) (t : Std.U64) (force : Bool) :
    queue.guard h t force = ok .Clear ↔
      h = .Empty ∨ (∃ e, h = .Building e ∧ (force = true ∨ e < t)) ∨ (h = .Landing ∧ force = true) := by
  cases h <;> cases force <;> simp [queue.guard]

/-- `force_reset_mq` accepts a known cost, never missing evidence. -/
theorem unreadable_never_clear (t : Std.U64) (force : Bool) :
    queue.guard .Unreadable t force ≠ ok .Clear := by
  simp [queue.guard]

theorem protected_head_defers (e t : Std.U64) (h : t ≤ e) :
    queue.guard (.Building e) t false = ok (.Defer .HeadInProgress) := by
  simp [queue.guard]
  scalar_tac

/-! ## Batch -/

theorem execute_iff (t : batch.Tally) (q : queue.QueueVerdict) (m : batch.Mode) :
    batch.plan t q m = ok .Execute ↔
      m = .Execute ∧ t.any_rejected = false ∧ t.any_admitted = true ∧ q = .Clear := by
  rcases t with ⟨a, r⟩
  cases a <;> cases r <;> cases q <;> cases m <;> simp [batch.plan]

theorem dry_run_never_executes (t : batch.Tally) (q : queue.QueueVerdict) :
    batch.plan t q .DryRun ≠ ok .Execute := by
  rcases t with ⟨a, r⟩
  cases a <;> cases r <;> cases q <;> simp [batch.plan]

/-- `tally` folded over the verdicts of a batch in input order. -/
def fold_tally : batch.Tally → List admission.Verdict → Result batch.Tally
  | acc, [] => ok acc
  | acc, v :: vs => do
    let next_acc ← batch.tally acc v
    fold_tally next_acc vs

theorem fold_rejected (vs : List admission.Verdict) :
    ∀ (acc t : batch.Tally), fold_tally acc vs = ok t →
      (t.any_rejected = true ↔ acc.any_rejected = true ∨ ∃ r, admission.Verdict.Reject r ∈ vs) := by
  induction vs with
  | nil =>
    intro acc t h
    simp [fold_tally] at h
    subst h
    simp
  | cons v vs ih =>
    intro acc t h
    cases v with
    | Admit =>
      simp [fold_tally, batch.tally] at h
      rw [ih _ _ h]
      simp
    | AlreadyMerged =>
      simp [fold_tally, batch.tally] at h
      rw [ih _ _ h]
      simp
    | Reject r0 =>
      simp [fold_tally, batch.tally] at h
      rw [ih _ _ h]
      constructor
      · intro _
        exact Or.inr ⟨r0, by simp⟩
      · intro _
        exact Or.inl rfl

/-- A folded batch is rejected exactly when one of its verdicts is a rejection. -/
theorem rejected_iff_exists (vs : List admission.Verdict) (t : batch.Tally)
    (h : fold_tally ⟨false, false⟩ vs = ok t) :
    t.any_rejected = true ↔ ∃ r, admission.Verdict.Reject r ∈ vs := by
  rw [fold_rejected vs _ _ h]
  simp

theorem execute_implies_all_clean (vs : List admission.Verdict) (t : batch.Tally) (q : queue.QueueVerdict)
    (m : batch.Mode) (hf : fold_tally ⟨false, false⟩ vs = ok t) (hp : batch.plan t q m = ok .Execute) :
    ∀ v ∈ vs, v = .Admit ∨ v = .AlreadyMerged := by
  have hr := ((execute_iff t q m).1 hp).2.1
  have hx := rejected_iff_exists vs t hf
  intro v hv
  cases v with
  | Admit => simp
  | AlreadyMerged => simp
  | Reject r =>
    have hrej : t.any_rejected = true := hx.2 ⟨r, hv⟩
    simp [hr] at hrej

/-! ## Claim lifecycle -/

theorem merge_requires_settled (l : lifecycle.Live) (h : lifecycle.next l = ok .Merge) :
    l.merged = false ∧ l.admissible = true ∧ l.hold = true ∧ l.marker = true ∧
      l.armed = false ∧ l.queued = false ∧ l.line_busy = false := by
  rcases l with ⟨m, ad, ho, k, ar, q, b⟩
  cases m <;> cases ad <;> cases ho <;> cases k <;> cases ar <;> cases q <;> cases b <;>
    simp_all [lifecycle.next]

theorem inadmissible_never_advances (l : lifecycle.Live) (hm : l.merged = false) (ha : l.admissible = false) :
    lifecycle.next l = ok .Release ∨ lifecycle.next l = ok .Stop := by
  rcases l with ⟨m, ad, ho, k, ar, q, b⟩
  cases m <;> cases ad <;> cases ho <;> cases k <;> cases ar <;> cases q <;> cases b <;>
    simp_all [lifecycle.next]

theorem merged_only_cleans (l : lifecycle.Live) (hm : l.merged = true) :
    lifecycle.next l = ok .Release ∨ lifecycle.next l = ok .Done := by
  rcases l with ⟨m, ad, ho, k, ar, q, b⟩
  cases m <;> cases ad <;> cases ho <;> cases k <;> cases ar <;> cases q <;> cases b <;>
    simp_all [lifecycle.next]

/-- A hold without the tool's marker is never removed. -/
theorem release_requires_marker (l : lifecycle.Live) (h : lifecycle.next l = ok .Release) :
    l.marker = true := by
  rcases l with ⟨m, ad, ho, k, ar, q, b⟩
  cases m <;> cases ad <;> cases ho <;> cases k <;> cases ar <;> cases q <;> cases b <;>
    simp_all [lifecycle.next]

theorem claim_only_when_clean (l : lifecycle.Live) (h : lifecycle.next l = ok .Claim) :
    l.hold = false ∧ l.marker = false ∧ l.admissible = true ∧ l.merged = false := by
  rcases l with ⟨m, ad, ho, k, ar, q, b⟩
  cases m <;> cases ad <;> cases ho <;> cases k <;> cases ar <;> cases q <;> cases b <;>
    simp_all [lifecycle.next]

/-- The intended effect of each action on the state read next. -/
def apply_effect (a : lifecycle.Action) (l : lifecycle.Live) : lifecycle.Live :=
  match a with
  | .Claim => { l with hold := true, marker := true }
  | .DisableAutoMerge => { l with armed := false }
  | .Dequeue => { l with queued := false }
  | .WaitLine => { l with line_busy := false }
  | .Merge => { l with merged := true }
  | .Release => { l with hold := false, marker := false }
  | .Stop => l
  | .Done => l

def live_rank (l : lifecycle.Live) : Nat :=
  let pending := (if l.armed then 1 else 0) + (if l.queued then 1 else 0) + (if l.line_busy then 1 else 0)
  if l.merged then (if l.marker then 1 else 0)
  else if l.admissible then (if l.marker then (if l.hold then 4 else 12) else 8) + pending
  else (if l.marker then 3 else 2)

/-- Convergence under the assumption that each action takes its intended effect. Whether GitHub
honours an action is checked outside this proof. -/
theorem step_decreases_rank (l : lifecycle.Live) (a : lifecycle.Action) (h : lifecycle.next l = ok a)
    (hs : a ≠ .Stop) (hd : a ≠ .Done) : live_rank (apply_effect a l) < live_rank l := by
  rcases l with ⟨m, ad, ho, k, ar, q, b⟩
  cases m <;> cases ad <;> cases ho <;> cases k <;> cases ar <;> cases q <;> cases b <;>
    simp [lifecycle.next] at h <;> subst h <;> simp_all [apply_effect, live_rank]

end BypassMerge
