-- SPDX-License-Identifier: Apache-2.0
import DraftReady.Funs
namespace DraftReady

inductive Merge where
  | mergeable | conflicting | unknown | missing
  deriving DecidableEq

inductive Scan where
  | absent | skipped | success | neutral | failed | pending

def optionalPass : Scan → Bool
  | .absent | .skipped | .success | .neutral => true
  | .failed | .pending => false

def externalPass : Scan → Bool
  | .absent | .success => true
  | _ => false

def latestPass (prior latest tied : Bool) : Bool :=
  latest && (!tied || prior)

theorem rerun (prior latest : Bool) : latestPass prior latest false = latest := by
  cases latest <;> rfl

theorem tie (prior latest : Bool) : latestPass prior latest true = (latest && prior) := rfl

theorem optional_cases : optionalPass .absent = true ∧ optionalPass .skipped = true ∧
    optionalPass .failed = false ∧ optionalPass .pending = false := by decide

theorem external_cases : externalPass .success = true ∧ externalPass .failed = false ∧
    externalPass .pending = false := by decide

-- Quint Verify runs hourly on main, not on a pull request, so promotion does not read it (#1352).
structure View where
  isOpen : Bool
  draft : Bool
  main : Bool
  sameRepo : Bool
  held : Bool
  returned : Bool
  fraktorSuccess : Bool
  leanSuccess : Bool
  docsSuccess : Bool
  bugSuccess : Bool
  lightPassed : Bool
  merge : Merge
  optional : Scan
  external : Scan
  prior : Bool
  latest : Bool
  tied : Bool
  complete : Bool
  current : Bool

def eligible (v : View) : Bool :=
  v.isOpen && v.draft && v.main && v.sameRepo && !v.held && !v.returned &&
  v.fraktorSuccess && v.leanSuccess && v.lightPassed &&
  v.docsSuccess && v.bugSuccess && decide (v.merge = .mergeable) &&
  optionalPass v.optional && externalPass v.external && latestPass v.prior v.latest v.tied &&
  v.complete && v.current

inductive Read where
  | snapshot (v : View) (unchanged : Bool)
  | missing
  | fatal

inductive Decision where
  | skip
  | write
  | stop

def decide (act stopped : Bool) (r : Read) : Decision :=
  if stopped then .stop else
  match r with
  | .fatal => .stop
  | .missing => .skip
  | .snapshot v same =>
    if act && same && eligible v then .write else .skip

theorem writes_iff (act stopped same : Bool) (v : View) :
    decide act stopped (.snapshot v same) = .write ↔
      stopped = false ∧ act = true ∧ same = true ∧ v.isOpen = true ∧
      v.draft = true ∧ v.main = true ∧ v.sameRepo = true ∧ v.held = false ∧
      v.returned = false ∧ v.fraktorSuccess = true ∧
      v.leanSuccess = true ∧ v.lightPassed = true ∧
      v.docsSuccess = true ∧ v.bugSuccess = true ∧ v.merge = .mergeable ∧
      optionalPass v.optional = true ∧ externalPass v.external = true ∧
      latestPass v.prior v.latest v.tied = true ∧ v.complete = true ∧ v.current = true := by
  cases stopped <;> simp [decide, eligible, and_assoc]

theorem isolated (act : Bool) : decide act false .missing = .skip := rfl

theorem fatal_stops (act : Bool) : decide act false .fatal = .stop := rfl

def halt (d : Decision) (confirmed : Bool) : Bool :=
  match d with
  | .stop => true
  | .write => !confirmed
  | .skip => false

theorem ambiguous_stops (act : Bool) (next : Read) :
    decide act (halt .write false) next = .stop := rfl

theorem skip_continues (act : Bool) (next : Read) :
    decide act (halt .skip false) next = decide act false next := rfl

theorem merge_required (v : View) (h : v.merge ≠ .mergeable) : eligible v = false := by
  simp [eligible, h]

inductive Label where
  | regular | bug | security

def active (queued green : Bool) : Label → Bool
  | .regular => !queued && !green
  | _ => false

theorem excluded (queued green : Bool) (label : Label) :
    active true green label = false ∧ active queued green .bug = false ∧
    active queued green .security = false := by
  cases label <;> simp [active]

def slots (cap : Option Nat) (busy : Nat) := cap.getD 0 - busy

def reserve (left : Nat) : Label → Bool × Nat
  | .regular => (left != 0, left - 1)
  | _ => (true, left)

theorem bypass (left : Nat) :
    reserve left .bug = (true, left) ∧ reserve left .security = (true, left) := by
  exact ⟨rfl, rfl⟩

theorem closed (busy : Nat) :
    reserve (slots none busy) .regular = (false, 0) ∧
    reserve (slots (some 0) busy) .regular = (false, 0) := by
  simp [slots, reserve]

theorem at_capacity (cap busy : Nat) (h : cap ≤ busy) :
    reserve (slots (some cap) busy) .regular = (false, 0) := by
  simp [slots, reserve, Nat.sub_eq_zero_of_le h]

def regularWrites : Nat → List Label → Nat
  | _, [] => 0
  | left, l :: ls =>
    let (grant, next) := reserve left l
    match l with
    | .regular => regularWrites next ls + grant.toNat
    | _ => regularWrites next ls

theorem scan_bound (ls : List Label) (left : Nat) :
    regularWrites left ls ≤ left := by
  induction ls generalizing left with
  | nil => exact Nat.zero_le _
  | cons l ls ih =>
    cases l with
    | bug | security => exact ih left
    | regular =>
      cases left with
      | zero => exact ih 0
      | succ n => exact Nat.succ_le_succ (ih n)

end DraftReady

namespace DraftReady
open Aeneas Aeneas.Std Result draft_ready_domain

theorem exempt_out_of_quota (wipValid : Bool)
    (limit : admission.backpressure_limit.BackpressureLimit)
    (queued slotsLeft : U32) :
    admission.admit_verdict true wipValid limit queued slotsLeft = ok admission.Verdict.OutOfQuota := by
  rfl

theorem exempt_detail (wipValid : Bool)
    (limit : admission.backpressure_limit.BackpressureLimit)
    (queued slotsLeft : U32) :
    admission.needs_detail true wipValid limit queued slotsLeft = ok true := by
  simp [admission.needs_detail, admission.admit_verdict]

theorem invalid_wip_fail_closed (limit : admission.backpressure_limit.BackpressureLimit)
    (queued slotsLeft : U32) :
    admission.admit_verdict false false limit queued slotsLeft = ok admission.Verdict.InvalidCap ∧
    admission.needs_detail false false limit queued slotsLeft = ok false := by
  simp [admission.needs_detail, admission.admit_verdict]

theorem invalid_backpressure_fail_closed (wipValid : Bool) (queued slotsLeft : U32) :
    admission.admit_verdict false wipValid
      admission.backpressure_limit.BackpressureLimit.Invalid queued slotsLeft =
      ok admission.Verdict.InvalidCap ∧
    admission.needs_detail false wipValid
      admission.backpressure_limit.BackpressureLimit.Invalid queued slotsLeft =
      ok false := by
  cases wipValid <;> simp [admission.needs_detail, admission.admit_verdict, admission.is_valid_limit]

theorem unavailable_backpressure_fail_closed (queued slotsLeft : U32) :
    admission.admit_verdict false true
      admission.backpressure_limit.BackpressureLimit.Unavailable queued slotsLeft =
      ok admission.Verdict.Backpressure ∧
    admission.needs_detail false true
      admission.backpressure_limit.BackpressureLimit.Unavailable queued slotsLeft =
      ok false := by
  simp [admission.needs_detail, admission.admit_verdict, admission.is_valid_limit,
    admission.is_backpressured]

theorem unlimited_never_backpressured (queued : U32) :
    admission.is_backpressured admission.backpressure_limit.BackpressureLimit.Unlimited queued =
      ok false := by
  rfl

theorem backpressure_defers_regular (max queued slotsLeft : U32) (h : queued > max) :
    admission.admit_verdict false true
      (admission.backpressure_limit.BackpressureLimit.Max max) queued slotsLeft =
      ok admission.Verdict.Backpressure ∧
    admission.needs_detail false true
      (admission.backpressure_limit.BackpressureLimit.Max max) queued slotsLeft =
      ok false := by
  simp [admission.needs_detail, admission.admit_verdict, admission.is_valid_limit,
    admission.is_backpressured, h]

theorem at_limit_admits_regular (max queued slotsLeft : U32) (h : ¬ queued > max)
    (hslot : slotsLeft ≠ 0#u32) :
    admission.admit_verdict false true
      (admission.backpressure_limit.BackpressureLimit.Max max) queued slotsLeft =
      ok admission.Verdict.WithinCap ∧
    admission.needs_detail false true
      (admission.backpressure_limit.BackpressureLimit.Max max) queued slotsLeft =
      ok true := by
  simp [admission.needs_detail, admission.admit_verdict, admission.is_valid_limit,
    admission.is_backpressured, h, hslot]

theorem next_queued_increments_on_within_cap (max queued : U32) :
    admission.next_queued_heavy_runs
      (admission.backpressure_limit.BackpressureLimit.Max max) queued
      admission.Verdict.WithinCap =
      ok (core.num.U32.saturating_add queued 1#u32) := by
  rfl

theorem next_queued_unchanged_for_out_of_quota
    (limit : admission.backpressure_limit.BackpressureLimit) (queued : U32) :
    admission.next_queued_heavy_runs limit queued admission.Verdict.OutOfQuota = ok queued := by
  cases limit <;> rfl

theorem next_queued_unchanged_when_unlimited (queued : U32) (verdict : admission.Verdict) :
    admission.next_queued_heavy_runs
      admission.backpressure_limit.BackpressureLimit.Unlimited queued verdict = ok queued := by
  rfl

private theorem u32_saturating_add_one_val (x : U32) (h : x.val < U32.max) :
    (core.num.U32.saturating_add x 1#u32).val = x.val + 1 := by
  have hm : UScalar.max UScalarTy.U32 = 2 ^ 32 - 1 := by simp [U32.max_eq]
  simp only [core.num.U32.saturating_add, UScalar.saturating_add, UScalar.val, BitVec.toNat_ofNat]
  rw [hm]
  have h1 : (1#u32).val = 1 := by scalar_tac
  simp only [UScalar.val] at h1
  rw [h1, Nat.min_eq_right (by scalar_tac)]
  simp only [UScalarTy.numBits]
  exact Nat.mod_eq_of_lt (by scalar_tac)

theorem at_limit_second_regular_backpressured (max slotsLeft : U32) (hmax : max.val < U32.max) :
    let nextQueued := core.num.U32.saturating_add max 1#u32
    admission.next_queued_heavy_runs
      (admission.backpressure_limit.BackpressureLimit.Max max) max
      admission.Verdict.WithinCap = ok nextQueued ∧
    admission.admit_verdict false true
      (admission.backpressure_limit.BackpressureLimit.Max max) nextQueued slotsLeft =
      ok admission.Verdict.Backpressure ∧
    admission.needs_detail false true
      (admission.backpressure_limit.BackpressureLimit.Max max) nextQueued slotsLeft =
      ok false := by
  have hval : (core.num.U32.saturating_add max 1#u32).val = max.val + 1 :=
    u32_saturating_add_one_val max hmax
  have hgt : core.num.U32.saturating_add max 1#u32 > max :=
    (UScalar.lt_equiv max (core.num.U32.saturating_add max 1#u32)).mpr
      (by rw [hval]; exact Nat.lt_add_one max.val)
  have hbp := backpressure_defers_regular max (core.num.U32.saturating_add max 1#u32) slotsLeft hgt
  exact ⟨rfl, hbp.1, hbp.2⟩

theorem exhausted_regular (limit : admission.backpressure_limit.BackpressureLimit) (queued : U32)
    (hvalid : admission.is_valid_limit limit = ok true)
    (hbp : admission.is_backpressured limit queued = ok false) :
    admission.admit_verdict false true limit queued 0#u32 = ok admission.Verdict.AtCapacity ∧
    admission.needs_detail false true limit queued 0#u32 = ok false := by
  simp [admission.needs_detail, admission.admit_verdict, hvalid, hbp]

theorem partial_denial (hasNode hasPath : Bool) :
    admission.isolate_forbidden true hasNode hasPath = ok (hasNode || hasPath) := by
  cases hasNode <;> rfl

theorem global_denial (hasNode hasPath : Bool) :
    admission.isolate_forbidden false hasNode hasPath = ok false := by
  rfl

end DraftReady
