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

private theorem u32_saturating_add_val (x y : U32) :
    (core.num.U32.saturating_add x y).val = min (UScalar.max .U32) (x.val + y.val) := by
  have hMaxLt : UScalar.max .U32 < 2 ^ 32 := by scalar_tac
  have hMinLt : min (UScalar.max .U32) (x.val + y.val) < 2 ^ 32 :=
    Nat.lt_of_le_of_lt (Nat.min_le_left _ _) hMaxLt
  change (BitVec.ofNat 32 (min (UScalar.max .U32) (x.val + y.val))).toNat = _
  rw [BitVec.toNat_ofNat, Nat.mod_eq_of_lt hMinLt]

private theorem u32_saturating_sub_val (x y : U32) :
    (core.num.U32.saturating_sub x y).val = x.val - y.val := by
  have hx : x.val < 2 ^ 32 := by scalar_tac
  have hSubLt : x.val - y.val < 2 ^ 32 := Nat.lt_of_le_of_lt (Nat.sub_le x.val y.val) hx
  change (BitVec.ofNat 32 (max 0 (x.val - y.val))).toNat = _
  rw [Nat.max_eq_right (Nat.zero_le _), BitVec.toNat_ofNat, Nat.mod_eq_of_lt hSubLt]

private theorem u32_saturating_add_one_val (x : U32) (h : x.val < U32.max) :
    (core.num.U32.saturating_add x 1#u32).val = x.val + 1 := by
  have h1 : (1#u32).val = 1 := by scalar_tac
  rw [u32_saturating_add_val, h1]
  exact Nat.min_eq_right (by scalar_tac)

private theorem u32_saturating_sub_one_lt (x : U32) (hpos : 0 < x.val) :
    core.num.U32.saturating_sub x 1#u32 < x := by
  have hsub : (core.num.U32.saturating_sub x 1#u32).val = x.val - (1#u32).val :=
    u32_saturating_sub_val x 1#u32
  have h1 : (1#u32).val = 1 := by scalar_tac
  exact (UScalar.lt_equiv (core.num.U32.saturating_sub x 1#u32) x).mpr
    (by rw [hsub, h1]; exact Nat.sub_lt hpos Nat.one_pos)

private theorem u32_le_refl (a : U32) : a ≤ a :=
  (UScalar.le_equiv a a).mpr (Nat.le_refl a.val)

private theorem u32_le_trans {a b c : U32} (h1 : a ≤ b) (h2 : b ≤ c) : a ≤ c :=
  (UScalar.le_equiv a c).mpr
    (Nat.le_trans ((UScalar.le_equiv a b).mp h1) ((UScalar.le_equiv b c).mp h2))

private theorem u32_le_of_lt {a b : U32} (h : a < b) : a ≤ b :=
  (UScalar.le_equiv a b).mpr (Nat.le_of_lt ((UScalar.lt_equiv a b).mp h))

private theorem u32_le_of_not_lt {a b : U32} (h : ¬ a < b) : b ≤ a :=
  (UScalar.le_equiv b a).mpr (Nat.not_lt.mp fun hlt => h ((UScalar.lt_equiv a b).mpr hlt))

private theorem u32_le_saturating_add_left (a b : U32) :
    a ≤ core.num.U32.saturating_add a b := by
  have ha : a.val ≤ UScalar.max .U32 := by scalar_tac
  exact (UScalar.le_equiv a (core.num.U32.saturating_add a b)).mpr (by
    rw [u32_saturating_add_val]
    exact Nat.le_min.mpr ⟨ha, Nat.le_add_right a.val b.val⟩)

private theorem u32_ne_zero_of_le {a b : U32} (hle : a ≤ b) (ha : a ≠ 0#u32) : b ≠ 0#u32 := by
  intro hb
  apply ha
  have h0 : (0#u32).val = 0 := by scalar_tac
  have hle' := (UScalar.le_equiv a b).mp hle
  rw [hb, h0] at hle'
  exact UScalar.eq_of_val_eq (by rw [Nat.eq_zero_of_le_zero hle', h0])

private def effectiveCapPure
    (policy : admission.pull_boost_policy.PullBoostPolicy) (mqDepth : U32) : U32 :=
  if policy.base_cap = 0#u32 then policy.base_cap
  else if mqDepth >= policy.target_mq_depth then policy.base_cap
  else
    let ceiling :=
      if policy.boost_max_ready < policy.base_cap then policy.base_cap else policy.boost_max_ready
    let deficit := core.num.U32.saturating_sub policy.target_mq_depth mqDepth
    let boosted := core.num.U32.saturating_add policy.base_cap deficit
    if boosted < ceiling then boosted else ceiling

private theorem effective_ready_cap_eq_pure
    (policy : admission.pull_boost_policy.PullBoostPolicy) (mqDepth : U32) :
    admission.effective_ready_cap policy mqDepth = ok (effectiveCapPure policy mqDepth) := by
  unfold admission.effective_ready_cap effectiveCapPure
  by_cases h0 : policy.base_cap = 0#u32
  · simp [h0]
  · by_cases hge : mqDepth >= policy.target_mq_depth
    · simp [h0, hge]
    · by_cases hinv : policy.boost_max_ready < policy.base_cap
      · simp only [h0, hge, hinv, ↓reduceIte, lift, bind_tc_ok]
        split <;> simp [*]
      · simp only [h0, hge, hinv, ↓reduceIte, lift, bind_tc_ok]
        split <;> simp [*]

private theorem effective_cap_pure_ge_base
    (policy : admission.pull_boost_policy.PullBoostPolicy) (mqDepth : U32) :
    policy.base_cap ≤ effectiveCapPure policy mqDepth := by
  unfold effectiveCapPure
  by_cases h0 : policy.base_cap = 0#u32
  · simp only [h0, ↓reduceIte]; exact u32_le_refl 0#u32
  · by_cases hge : mqDepth >= policy.target_mq_depth
    · simp only [h0, hge, ↓reduceIte]; exact u32_le_refl policy.base_cap
    · simp only [h0, hge, ↓reduceIte]
      dsimp only
      split
      · exact u32_le_saturating_add_left policy.base_cap _
      · by_cases hinv : policy.boost_max_ready < policy.base_cap
        · simp only [hinv, ↓reduceIte]; exact u32_le_refl policy.base_cap
        · simp only [hinv, ↓reduceIte]; exact u32_le_of_not_lt hinv

private theorem effective_cap_pure_le_boost
    (policy : admission.pull_boost_policy.PullBoostPolicy) (mqDepth : U32)
    (hvalid : policy.base_cap ≤ policy.boost_max_ready) :
    effectiveCapPure policy mqDepth ≤ policy.boost_max_ready := by
  unfold effectiveCapPure
  by_cases h0 : policy.base_cap = 0#u32
  · simp only [h0, ↓reduceIte]; rw [← h0]; exact hvalid
  · by_cases hge : mqDepth >= policy.target_mq_depth
    · simp only [h0, hge, ↓reduceIte]; exact hvalid
    · have hnotinv : ¬ policy.boost_max_ready < policy.base_cap :=
        fun hlt => Nat.not_le.mpr ((UScalar.lt_equiv _ _).mp hlt) ((UScalar.le_equiv _ _).mp hvalid)
      simp only [h0, hge, hnotinv, ↓reduceIte]
      dsimp only
      split
      · rename_i hlt; exact u32_le_of_lt hlt
      · exact u32_le_refl policy.boost_max_ready

private theorem effective_cap_pure_antitone_mq
    (policy : admission.pull_boost_policy.PullBoostPolicy) (mq1 mq2 : U32)
    (hmq : mq1 ≤ mq2) :
    effectiveCapPure policy mq2 ≤ effectiveCapPure policy mq1 := by
  by_cases h0 : policy.base_cap = 0#u32
  · unfold effectiveCapPure
    simp only [h0, ↓reduceIte]
    exact u32_le_refl 0#u32
  · by_cases hge2 : mq2 >= policy.target_mq_depth
    · have h2 : effectiveCapPure policy mq2 = policy.base_cap := by
        unfold effectiveCapPure; simp only [h0, hge2, ↓reduceIte]
      rw [h2]
      exact effective_cap_pure_ge_base policy mq1
    · have hge1 : ¬ mq1 >= policy.target_mq_depth := fun h1 =>
        hge2 (u32_le_trans h1 hmq)
      unfold effectiveCapPure
      simp only [h0, hge1, hge2, ↓reduceIte]
      dsimp only
      set ceiling :=
        if policy.boost_max_ready < policy.base_cap then policy.base_cap else policy.boost_max_ready
      have hsub :
          core.num.U32.saturating_sub policy.target_mq_depth mq2 ≤
          core.num.U32.saturating_sub policy.target_mq_depth mq1 :=
        (UScalar.le_equiv _ _).mpr (by
          rw [u32_saturating_sub_val, u32_saturating_sub_val]
          exact Nat.sub_le_sub_left ((UScalar.le_equiv mq1 mq2).mp hmq) policy.target_mq_depth.val)
      have hboost :
          core.num.U32.saturating_add policy.base_cap
            (core.num.U32.saturating_sub policy.target_mq_depth mq2) ≤
          core.num.U32.saturating_add policy.base_cap
            (core.num.U32.saturating_sub policy.target_mq_depth mq1) :=
        (UScalar.le_equiv _ _).mpr (by
          rw [u32_saturating_add_val, u32_saturating_add_val]
          exact Nat.le_min.mpr ⟨Nat.min_le_left _ _,
            Nat.le_trans (Nat.min_le_right _ _)
              (Nat.add_le_add_left ((UScalar.le_equiv _ _).mp hsub) policy.base_cap.val)⟩)
      by_cases hlt1 :
          core.num.U32.saturating_add policy.base_cap
            (core.num.U32.saturating_sub policy.target_mq_depth mq1) < ceiling
      · have hlt2 :
            core.num.U32.saturating_add policy.base_cap
              (core.num.U32.saturating_sub policy.target_mq_depth mq2) < ceiling :=
          (UScalar.lt_equiv _ _).mpr
            (Nat.lt_of_le_of_lt ((UScalar.le_equiv _ _).mp hboost) ((UScalar.lt_equiv _ _).mp hlt1))
        simp only [hlt1, hlt2, ↓reduceIte]
        exact hboost
      · simp only [hlt1, ↓reduceIte]
        split
        · rename_i hlt2; exact u32_le_of_lt hlt2
        · exact u32_le_refl ceiling

theorem free_pr_runners_eq (online busy : U32) :
    admission.free_pr_runners online busy = ok (core.num.U32.saturating_sub online busy) := rfl

theorem free_pr_runners_mono_online (o1 o2 busy : U32) (h : o1 ≤ o2) :
    core.num.U32.saturating_sub o1 busy ≤ core.num.U32.saturating_sub o2 busy :=
  (UScalar.le_equiv _ _).mpr (by
    rw [u32_saturating_sub_val, u32_saturating_sub_val]
    exact Nat.sub_le_sub_right ((UScalar.le_equiv o1 o2).mp h) busy.val)

theorem free_pr_runners_antitone_busy (online b1 b2 : U32) (h : b1 ≤ b2) :
    core.num.U32.saturating_sub online b2 ≤ core.num.U32.saturating_sub online b1 :=
  (UScalar.le_equiv _ _).mpr (by
    rw [u32_saturating_sub_val, u32_saturating_sub_val]
    exact Nat.sub_le_sub_left ((UScalar.le_equiv b1 b2).mp h) online.val)

theorem effective_ready_cap_zero_base
    (policy : admission.pull_boost_policy.PullBoostPolicy) (mqDepth : U32)
    (h0 : policy.base_cap = 0#u32) :
    admission.effective_ready_cap policy mqDepth = ok 0#u32 := by
  simp [admission.effective_ready_cap, h0]

theorem effective_ready_cap_cruise
    (policy : admission.pull_boost_policy.PullBoostPolicy) (mqDepth : U32)
    (hge : mqDepth >= policy.target_mq_depth) :
    admission.effective_ready_cap policy mqDepth = ok policy.base_cap := by
  by_cases h0 : policy.base_cap = 0#u32 <;> simp [admission.effective_ready_cap, h0, hge]

theorem bounded_pull_boost
    (policy : admission.pull_boost_policy.PullBoostPolicy) (mqDepth : U32)
    (hvalid : policy.base_cap ≤ policy.boost_max_ready) :
    ∃ cap,
      admission.effective_ready_cap policy mqDepth = ok cap ∧
      policy.base_cap ≤ cap ∧
      cap ≤ policy.boost_max_ready :=
  ⟨effectiveCapPure policy mqDepth,
    effective_ready_cap_eq_pure policy mqDepth,
    effective_cap_pure_ge_base policy mqDepth,
    effective_cap_pure_le_boost policy mqDepth hvalid⟩

theorem effective_ready_cap_antitone_mq_depth
    (policy : admission.pull_boost_policy.PullBoostPolicy) (mq1 mq2 : U32)
    (hmq : mq1 ≤ mq2) :
    ∃ c1 c2,
      admission.effective_ready_cap policy mq1 = ok c1 ∧
      admission.effective_ready_cap policy mq2 = ok c2 ∧
      c2 ≤ c1 :=
  ⟨effectiveCapPure policy mq1, effectiveCapPure policy mq2,
    effective_ready_cap_eq_pure policy mq1,
    effective_ready_cap_eq_pure policy mq2,
    effective_cap_pure_antitone_mq policy mq1 mq2 hmq⟩

theorem remaining_budget_antitone_mq_depth
    (policy : admission.pull_boost_policy.PullBoostPolicy) (mq1 mq2 active : U32)
    (hmq : mq1 ≤ mq2) :
    ∃ r1 r2,
      admission.remaining_budget policy mq1 active = ok r1 ∧
      admission.remaining_budget policy mq2 active = ok r2 ∧
      r2 ≤ r1 := by
  refine ⟨core.num.U32.saturating_sub (effectiveCapPure policy mq1) active,
    core.num.U32.saturating_sub (effectiveCapPure policy mq2) active, ?_, ?_, ?_⟩
  · simp only [admission.remaining_budget, effective_ready_cap_eq_pure, bind_tc_ok]
  · simp only [admission.remaining_budget, effective_ready_cap_eq_pure, bind_tc_ok]
  · exact (UScalar.le_equiv _ _).mpr (by
      rw [u32_saturating_sub_val, u32_saturating_sub_val]
      exact Nat.sub_le_sub_right
        ((UScalar.le_equiv _ _).mp (effective_cap_pure_antitone_mq policy mq1 mq2 hmq))
        active.val)

theorem exempt_out_of_quota (configValid : Bool)
    (resources : admission.resource_state.ResourceState) (slotsLeft : U32) :
    admission.admit_verdict true configValid resources slotsLeft = ok admission.Verdict.OutOfQuota :=
  rfl

theorem exempt_detail (configValid : Bool)
    (resources : admission.resource_state.ResourceState) (slotsLeft : U32) :
    admission.needs_detail true configValid resources slotsLeft = ok true := by
  simp [admission.needs_detail, admission.admit_verdict]

theorem invalid_wip_fail_closed
    (resources : admission.resource_state.ResourceState) (slotsLeft : U32) :
    admission.admit_verdict false false resources slotsLeft = ok admission.Verdict.InvalidCap ∧
    admission.needs_detail false false resources slotsLeft = ok false := by
  simp [admission.needs_detail, admission.admit_verdict]

theorem invalid_backpressure_fail_closed (configValid : Bool)
    (headroom : admission.runner_headroom_limit.RunnerHeadroomLimit)
    (queued free slotsLeft : U32) :
    let res : admission.resource_state.ResourceState :=
      ⟨admission.backpressure_limit.BackpressureLimit.Invalid, queued, headroom, free⟩
    admission.admit_verdict false configValid res slotsLeft = ok admission.Verdict.InvalidCap ∧
    admission.needs_detail false configValid res slotsLeft = ok false := by
  cases configValid <;>
    simp [admission.needs_detail, admission.admit_verdict, admission.is_valid_resources,
      admission.is_valid_limit]

theorem invalid_headroom_fail_closed (configValid : Bool)
    (limit : admission.backpressure_limit.BackpressureLimit)
    (queued free slotsLeft : U32) :
    let res : admission.resource_state.ResourceState :=
      ⟨limit, queued, admission.runner_headroom_limit.RunnerHeadroomLimit.Invalid, free⟩
    admission.admit_verdict false configValid res slotsLeft = ok admission.Verdict.InvalidCap ∧
    admission.needs_detail false configValid res slotsLeft = ok false := by
  cases configValid <;> cases limit <;>
    simp [admission.needs_detail, admission.admit_verdict, admission.is_valid_resources,
      admission.is_valid_limit, admission.is_valid_headroom_limit]

theorem unavailable_backpressure_fail_closed
    (headroom : admission.runner_headroom_limit.RunnerHeadroomLimit)
    (hhead : admission.is_valid_headroom_limit headroom = ok true)
    (queued free slotsLeft : U32) :
    let res : admission.resource_state.ResourceState :=
      ⟨admission.backpressure_limit.BackpressureLimit.Unavailable, queued, headroom, free⟩
    admission.admit_verdict false true res slotsLeft = ok admission.Verdict.Backpressure ∧
    admission.needs_detail false true res slotsLeft = ok false := by
  simp [admission.needs_detail, admission.admit_verdict, admission.is_valid_resources,
    admission.is_valid_limit, hhead, admission.is_resource_congested, admission.is_backpressured]

theorem unavailable_headroom_fail_closed
    (limit : admission.backpressure_limit.BackpressureLimit)
    (hbp : admission.is_valid_limit limit = ok true)
    (queued free slotsLeft : U32) :
    let res : admission.resource_state.ResourceState :=
      ⟨limit, queued, admission.runner_headroom_limit.RunnerHeadroomLimit.Unavailable, free⟩
    admission.admit_verdict false true res slotsLeft = ok admission.Verdict.Backpressure ∧
    admission.needs_detail false true res slotsLeft = ok false := by
  cases limit with
  | Invalid => simp [admission.is_valid_limit] at hbp
  | Unlimited | Unavailable =>
    simp [admission.needs_detail, admission.admit_verdict, admission.is_valid_resources,
      admission.is_valid_limit, admission.is_valid_headroom_limit,
      admission.is_resource_congested, admission.is_backpressured, admission.is_runner_congested]
  | Max max =>
    by_cases hgt : queued > max <;>
      simp [admission.needs_detail, admission.admit_verdict, admission.is_valid_resources,
        admission.is_valid_limit, admission.is_valid_headroom_limit,
        admission.is_resource_congested, admission.is_backpressured, admission.is_runner_congested,
        hgt]

theorem unlimited_never_backpressured (queued : U32) :
    admission.is_backpressured admission.backpressure_limit.BackpressureLimit.Unlimited queued =
      ok false := rfl

theorem disabled_headroom_never_congested (free : U32) :
    admission.is_runner_congested
      admission.runner_headroom_limit.RunnerHeadroomLimit.Disabled free = ok false := rfl

theorem backpressure_defers_regular
    (max queued free slotsLeft : U32)
    (headroom : admission.runner_headroom_limit.RunnerHeadroomLimit)
    (hhead : admission.is_valid_headroom_limit headroom = ok true)
    (h : queued > max) :
    let res : admission.resource_state.ResourceState :=
      ⟨admission.backpressure_limit.BackpressureLimit.Max max, queued, headroom, free⟩
    admission.admit_verdict false true res slotsLeft = ok admission.Verdict.Backpressure ∧
    admission.needs_detail false true res slotsLeft = ok false := by
  simp [admission.needs_detail, admission.admit_verdict, admission.is_valid_resources,
    admission.is_valid_limit, hhead, admission.is_resource_congested, admission.is_backpressured, h]

theorem runner_headroom_defers_regular_regardless_of_mq
    (policy : admission.pull_boost_policy.PullBoostPolicy) (mqDepth active : U32)
    (limit : admission.backpressure_limit.BackpressureLimit)
    (hbp : admission.is_valid_limit limit = ok true)
    (queued minFree free : U32) (hlt : free < minFree) :
    let res : admission.resource_state.ResourceState :=
      ⟨limit, queued, admission.runner_headroom_limit.RunnerHeadroomLimit.MinFree minFree, free⟩
    ∃ rem,
      admission.remaining_budget policy mqDepth active = ok rem ∧
      admission.admit_verdict false true res rem = ok admission.Verdict.Backpressure ∧
      admission.needs_detail false true res rem = ok false := by
  refine ⟨core.num.U32.saturating_sub (effectiveCapPure policy mqDepth) active, ?_, ?_, ?_⟩
  · simp only [admission.remaining_budget, effective_ready_cap_eq_pure, bind_tc_ok]
  · cases limit with
    | Invalid => simp [admission.is_valid_limit] at hbp
    | Unlimited | Unavailable =>
      simp [admission.admit_verdict, admission.is_valid_resources, admission.is_valid_limit,
        admission.is_valid_headroom_limit, admission.is_resource_congested,
        admission.is_backpressured, admission.is_runner_congested, hlt]
    | Max max =>
      by_cases hgt : queued > max <;>
        simp [admission.admit_verdict, admission.is_valid_resources, admission.is_valid_limit,
          admission.is_valid_headroom_limit, admission.is_resource_congested,
          admission.is_backpressured, admission.is_runner_congested, hgt, hlt]
  · cases limit with
    | Invalid => simp [admission.is_valid_limit] at hbp
    | Unlimited | Unavailable =>
      simp [admission.needs_detail, admission.admit_verdict, admission.is_valid_resources,
        admission.is_valid_limit, admission.is_valid_headroom_limit,
        admission.is_resource_congested, admission.is_backpressured, admission.is_runner_congested,
        hlt]
    | Max max =>
      by_cases hgt : queued > max <;>
        simp [admission.needs_detail, admission.admit_verdict, admission.is_valid_resources,
          admission.is_valid_limit, admission.is_valid_headroom_limit,
          admission.is_resource_congested, admission.is_backpressured, admission.is_runner_congested,
          hgt, hlt]

theorem at_limit_admits_regular (max queued free slotsLeft : U32) (h : ¬ queued > max)
    (hslot : slotsLeft ≠ 0#u32) :
    let res : admission.resource_state.ResourceState :=
      ⟨admission.backpressure_limit.BackpressureLimit.Max max, queued,
        admission.runner_headroom_limit.RunnerHeadroomLimit.Disabled, free⟩
    admission.admit_verdict false true res slotsLeft = ok admission.Verdict.WithinCap ∧
    admission.needs_detail false true res slotsLeft = ok true := by
  simp [admission.needs_detail, admission.admit_verdict, admission.is_valid_resources,
    admission.is_valid_limit, admission.is_valid_headroom_limit, admission.is_resource_congested,
    admission.is_backpressured, admission.is_runner_congested, h, hslot]

theorem next_queued_increments_on_within_cap (max queued : U32) :
    admission.next_queued_heavy_runs
      (admission.backpressure_limit.BackpressureLimit.Max max) queued
      admission.Verdict.WithinCap =
      ok (core.num.U32.saturating_add queued 1#u32) := rfl

theorem next_queued_unchanged_for_out_of_quota
    (limit : admission.backpressure_limit.BackpressureLimit) (queued : U32) :
    admission.next_queued_heavy_runs limit queued admission.Verdict.OutOfQuota = ok queued := by
  cases limit <;> rfl

theorem next_queued_unchanged_when_unlimited (queued : U32) (verdict : admission.Verdict) :
    admission.next_queued_heavy_runs
      admission.backpressure_limit.BackpressureLimit.Unlimited queued verdict = ok queued := rfl

theorem next_free_decrements_on_within_cap (minFree free : U32) :
    admission.next_free_pr_runners
      (admission.runner_headroom_limit.RunnerHeadroomLimit.MinFree minFree) free
      admission.Verdict.WithinCap =
      ok (core.num.U32.saturating_sub free 1#u32) := rfl

theorem next_free_unchanged_for_out_of_quota
    (limit : admission.runner_headroom_limit.RunnerHeadroomLimit) (free : U32) :
    admission.next_free_pr_runners limit free admission.Verdict.OutOfQuota = ok free := by
  cases limit <;> rfl

theorem next_free_unchanged_when_disabled (free : U32) (verdict : admission.Verdict) :
    admission.next_free_pr_runners
      admission.runner_headroom_limit.RunnerHeadroomLimit.Disabled free verdict = ok free := rfl

theorem at_limit_second_regular_backpressured (max free slotsLeft : U32)
    (headroom : admission.runner_headroom_limit.RunnerHeadroomLimit)
    (hhead : admission.is_valid_headroom_limit headroom = ok true)
    (hmax : max.val < U32.max) :
    let nextQueued := core.num.U32.saturating_add max 1#u32
    let nextRes : admission.resource_state.ResourceState :=
      ⟨admission.backpressure_limit.BackpressureLimit.Max max, nextQueued, headroom, free⟩
    admission.next_queued_heavy_runs
      (admission.backpressure_limit.BackpressureLimit.Max max) max
      admission.Verdict.WithinCap = ok nextQueued ∧
    admission.admit_verdict false true nextRes slotsLeft = ok admission.Verdict.Backpressure ∧
    admission.needs_detail false true nextRes slotsLeft = ok false := by
  have hval : (core.num.U32.saturating_add max 1#u32).val = max.val + 1 :=
    u32_saturating_add_one_val max hmax
  have hgt : core.num.U32.saturating_add max 1#u32 > max :=
    (UScalar.lt_equiv max (core.num.U32.saturating_add max 1#u32)).mpr
      (by rw [hval]; exact Nat.lt_add_one max.val)
  have hbp := backpressure_defers_regular max (core.num.U32.saturating_add max 1#u32) free slotsLeft
    headroom hhead hgt
  exact ⟨rfl, hbp.1, hbp.2⟩

theorem at_min_free_second_regular_backpressured (minFree queued slotsLeft : U32)
    (limit : admission.backpressure_limit.BackpressureLimit)
    (hbp : admission.is_valid_limit limit = ok true)
    (hpos : 0 < minFree.val) :
    let nextFree := core.num.U32.saturating_sub minFree 1#u32
    let nextRes : admission.resource_state.ResourceState :=
      ⟨limit, queued, admission.runner_headroom_limit.RunnerHeadroomLimit.MinFree minFree, nextFree⟩
    admission.next_free_pr_runners
      (admission.runner_headroom_limit.RunnerHeadroomLimit.MinFree minFree) minFree
      admission.Verdict.WithinCap = ok nextFree ∧
    admission.admit_verdict false true nextRes slotsLeft = ok admission.Verdict.Backpressure ∧
    admission.needs_detail false true nextRes slotsLeft = ok false := by
  have hlt : core.num.U32.saturating_sub minFree 1#u32 < minFree :=
    u32_saturating_sub_one_lt minFree hpos
  refine ⟨rfl, ?_, ?_⟩
  · cases limit with
    | Invalid => simp [admission.is_valid_limit] at hbp
    | Unlimited | Unavailable =>
      simp [admission.admit_verdict, admission.is_valid_resources, admission.is_valid_limit,
        admission.is_valid_headroom_limit, admission.is_resource_congested,
        admission.is_backpressured, admission.is_runner_congested, hlt]
    | Max max =>
      by_cases hgt : queued > max <;>
        simp [admission.admit_verdict, admission.is_valid_resources, admission.is_valid_limit,
          admission.is_valid_headroom_limit, admission.is_resource_congested,
          admission.is_backpressured, admission.is_runner_congested, hgt, hlt]
  · cases limit with
    | Invalid => simp [admission.is_valid_limit] at hbp
    | Unlimited | Unavailable =>
      simp [admission.needs_detail, admission.admit_verdict, admission.is_valid_resources,
        admission.is_valid_limit, admission.is_valid_headroom_limit,
        admission.is_resource_congested, admission.is_backpressured, admission.is_runner_congested,
        hlt]
    | Max max =>
      by_cases hgt : queued > max <;>
        simp [admission.needs_detail, admission.admit_verdict, admission.is_valid_resources,
          admission.is_valid_limit, admission.is_valid_headroom_limit,
          admission.is_resource_congested, admission.is_backpressured, admission.is_runner_congested,
          hgt, hlt]

theorem runner_congested_antitone_free
    (limit : admission.runner_headroom_limit.RunnerHeadroomLimit)
    (free1 free2 : U32) (hfree : free1 ≤ free2)
    (hok : admission.is_runner_congested limit free1 = ok false) :
    admission.is_runner_congested limit free2 = ok false := by
  cases limit with
  | Disabled | Invalid => rfl
  | Unavailable => simp [admission.is_runner_congested] at hok
  | MinFree minFree =>
    simp only [admission.is_runner_congested, Result.ok.injEq, decide_eq_false_iff_not] at hok ⊢
    intro hlt2
    exact hok ((UScalar.lt_equiv free1 minFree).mpr
      (Nat.lt_of_le_of_lt ((UScalar.le_equiv free1 free2).mp hfree)
        ((UScalar.lt_equiv free2 minFree).mp hlt2)))

theorem admit_verdict_monotone_free_pr_runners
    (configValid : Bool) (resources : admission.resource_state.ResourceState)
    (free1 free2 slotsLeft : U32) (hfree : free1 ≤ free2)
    (hadmit : admission.admit_verdict false configValid
      { resources with free_pr_runners := free1 } slotsLeft =
      ok admission.Verdict.WithinCap) :
    admission.admit_verdict false configValid
      { resources with free_pr_runners := free2 } slotsLeft =
      ok admission.Verdict.WithinCap := by
  cases configValid
  · simp [admission.admit_verdict] at hadmit
  · cases hbp : resources.backpressure with
    | Invalid =>
      simp [admission.admit_verdict, admission.is_valid_resources, admission.is_valid_limit, hbp] at hadmit
    | Unavailable =>
      cases hhd : resources.headroom <;>
        simp [admission.admit_verdict, admission.is_valid_resources, admission.is_valid_limit,
          admission.is_valid_headroom_limit, admission.is_resource_congested,
          admission.is_backpressured, hbp, hhd] at hadmit
    | Unlimited =>
      cases hhd : resources.headroom with
      | Disabled =>
        simp [admission.admit_verdict, admission.is_valid_resources, admission.is_valid_limit,
          admission.is_valid_headroom_limit, admission.is_resource_congested,
          admission.is_backpressured, admission.is_runner_congested, hbp, hhd] at hadmit ⊢
        exact hadmit
      | Unavailable | Invalid =>
        simp [admission.admit_verdict, admission.is_valid_resources, admission.is_valid_limit,
          admission.is_valid_headroom_limit, admission.is_resource_congested,
          admission.is_backpressured, admission.is_runner_congested, hbp, hhd] at hadmit
      | MinFree minFree =>
        by_cases hlt1 : free1 < minFree
        · simp [admission.admit_verdict, admission.is_valid_resources, admission.is_valid_limit,
            admission.is_valid_headroom_limit, admission.is_resource_congested,
            admission.is_backpressured, admission.is_runner_congested, hbp, hhd, hlt1] at hadmit
        · have hlt2 : ¬ free2 < minFree := fun hlt =>
            hlt1 ((UScalar.lt_equiv free1 minFree).mpr
              (Nat.lt_of_le_of_lt ((UScalar.le_equiv free1 free2).mp hfree)
                ((UScalar.lt_equiv free2 minFree).mp hlt)))
          simp [admission.admit_verdict, admission.is_valid_resources, admission.is_valid_limit,
            admission.is_valid_headroom_limit, admission.is_resource_congested,
            admission.is_backpressured, admission.is_runner_congested, hbp, hhd, hlt1, hlt2] at hadmit ⊢
          exact hadmit
    | Max max =>
      by_cases hgt : resources.queued_heavy_runs > max
      · cases hhd : resources.headroom <;>
          simp [admission.admit_verdict, admission.is_valid_resources, admission.is_valid_limit,
            admission.is_valid_headroom_limit, admission.is_resource_congested,
            admission.is_backpressured, hbp, hhd, hgt] at hadmit
      · cases hhd : resources.headroom with
        | Disabled =>
          simp [admission.admit_verdict, admission.is_valid_resources, admission.is_valid_limit,
            admission.is_valid_headroom_limit, admission.is_resource_congested,
            admission.is_backpressured, admission.is_runner_congested, hbp, hhd, hgt] at hadmit ⊢
          exact hadmit
        | Unavailable | Invalid =>
          simp [admission.admit_verdict, admission.is_valid_resources, admission.is_valid_limit,
            admission.is_valid_headroom_limit, admission.is_resource_congested,
            admission.is_backpressured, admission.is_runner_congested, hbp, hhd, hgt] at hadmit
        | MinFree minFree =>
          by_cases hlt1 : free1 < minFree
          · simp [admission.admit_verdict, admission.is_valid_resources, admission.is_valid_limit,
              admission.is_valid_headroom_limit, admission.is_resource_congested,
              admission.is_backpressured, admission.is_runner_congested, hbp, hhd, hgt, hlt1] at hadmit
          · have hlt2 : ¬ free2 < minFree := fun hlt =>
              hlt1 ((UScalar.lt_equiv free1 minFree).mpr
                (Nat.lt_of_le_of_lt ((UScalar.le_equiv free1 free2).mp hfree)
                  ((UScalar.lt_equiv free2 minFree).mp hlt)))
            simp [admission.admit_verdict, admission.is_valid_resources, admission.is_valid_limit,
              admission.is_valid_headroom_limit, admission.is_resource_congested,
              admission.is_backpressured, admission.is_runner_congested, hbp, hhd, hgt, hlt1, hlt2] at hadmit ⊢
            exact hadmit

private theorem is_valid_resources_total (resources : admission.resource_state.ResourceState) :
    ∃ b, admission.is_valid_resources resources = ok b := by
  cases resources.backpressure <;> cases resources.headroom <;>
    simp [admission.is_valid_resources, admission.is_valid_limit, admission.is_valid_headroom_limit]

private theorem is_resource_congested_total (resources : admission.resource_state.ResourceState) :
    ∃ b, admission.is_resource_congested resources = ok b := by
  cases resources.backpressure with
  | Unlimited | Unavailable | Invalid =>
    cases resources.headroom <;>
      simp [admission.is_resource_congested, admission.is_backpressured,
        admission.is_runner_congested]
  | Max max =>
    by_cases hgt : resources.queued_heavy_runs > max
    · simp [admission.is_resource_congested, admission.is_backpressured, hgt]
    · cases resources.headroom <;>
        simp [admission.is_resource_congested, admission.is_backpressured,
          admission.is_runner_congested, hgt]

theorem admit_verdict_antitone_mq_depth
    (configValid : Bool) (policy : admission.pull_boost_policy.PullBoostPolicy)
    (mq1 mq2 active : U32) (resources : admission.resource_state.ResourceState)
    (hmq : mq1 ≤ mq2) :
    ∃ r1 r2,
      admission.remaining_budget policy mq1 active = ok r1 ∧
      admission.remaining_budget policy mq2 active = ok r2 ∧
      (admission.admit_verdict false configValid resources r2 = ok admission.Verdict.WithinCap →
        admission.admit_verdict false configValid resources r1 = ok admission.Verdict.WithinCap) := by
  obtain ⟨r1, r2, hr1, hr2, hle⟩ := remaining_budget_antitone_mq_depth policy mq1 mq2 active hmq
  refine ⟨r1, r2, hr1, hr2, ?_⟩
  intro hadmit
  obtain ⟨bval, hbval⟩ := is_valid_resources_total resources
  obtain ⟨bcong, hbcong⟩ := is_resource_congested_total resources
  cases configValid
  · simp [admission.admit_verdict] at hadmit
  · cases bval
    · simp [admission.admit_verdict, hbval] at hadmit
    · cases bcong
      · by_cases hzero2 : r2 = 0#u32
        · simp [admission.admit_verdict, hbval, hbcong, hzero2] at hadmit
        · have hzero1 : r1 ≠ 0#u32 := u32_ne_zero_of_le hle hzero2
          simp [admission.admit_verdict, hbval, hbcong, hzero1]
      · simp [admission.admit_verdict, hbval, hbcong] at hadmit

theorem exhausted_regular (resources : admission.resource_state.ResourceState)
    (hvalid : admission.is_valid_resources resources = ok true)
    (hbp : admission.is_resource_congested resources = ok false) :
    admission.admit_verdict false true resources 0#u32 = ok admission.Verdict.AtCapacity ∧
    admission.needs_detail false true resources 0#u32 = ok false := by
  simp [admission.needs_detail, admission.admit_verdict, hvalid, hbp]

theorem partial_denial (hasNode hasPath : Bool) :
    admission.isolate_forbidden true hasNode hasPath = ok (hasNode || hasPath) := by
  cases hasNode <;> rfl

theorem global_denial (hasNode hasPath : Bool) :
    admission.isolate_forbidden false hasNode hasPath = ok false := rfl

end DraftReady
