-- SPDX-License-Identifier: Apache-2.0
import DraftReady.Funs
import DraftReady.QueuedRuns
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
      · simp only [h0, hge, hinv, ↓reduceIte, lift, bind_ok]
        by_cases hlt :
            core.num.U32.saturating_add policy.base_cap
              (core.num.U32.saturating_sub policy.target_mq_depth mqDepth) < policy.base_cap <;>
          simp only [hlt, ↓reduceIte]
      · simp only [h0, hge, hinv, ↓reduceIte, lift, bind_ok]
        by_cases hlt :
            core.num.U32.saturating_add policy.base_cap
              (core.num.U32.saturating_sub policy.target_mq_depth mqDepth) <
              policy.boost_max_ready <;>
          simp only [hlt, ↓reduceIte]

private theorem effective_cap_pure_ge_base
    (policy : admission.pull_boost_policy.PullBoostPolicy) (mqDepth : U32) :
    policy.base_cap ≤ effectiveCapPure policy mqDepth := by
  unfold effectiveCapPure
  by_cases h0 : policy.base_cap = 0#u32
  · simp only [h0, ↓reduceIte]; exact u32_le_refl 0#u32
  · by_cases hge : mqDepth >= policy.target_mq_depth
    · simp only [h0, hge, ↓reduceIte]; exact u32_le_refl policy.base_cap
    · simp only [h0, hge, ↓reduceIte]
      split
      · split
        · exact u32_le_saturating_add_left policy.base_cap _
        · exact u32_le_refl policy.base_cap
      · rename_i hnotinv
        split
        · exact u32_le_saturating_add_left policy.base_cap _
        · exact u32_le_of_not_lt hnotinv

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

theorem classify_ready_slot_exempt_when_queued
    (exempt green conflicting unresolved failed : Bool) :
    admission.classify_ready_slot true exempt green conflicting unresolved failed =
      ok admission.ready_slot.ReadySlot.Exempt := rfl

theorem classify_ready_slot_exempt_when_priority
    (queued green conflicting unresolved failed : Bool) :
    admission.classify_ready_slot queued true green conflicting unresolved failed =
      ok admission.ready_slot.ReadySlot.Exempt := by
  cases queued <;> rfl

theorem classify_ready_slot_blocked_iff
    (green conflicting unresolved failed : Bool) :
    admission.classify_ready_slot false false green conflicting unresolved failed =
      ok admission.ready_slot.ReadySlot.Blocked ↔
      (conflicting = true ∨ unresolved = true ∨ failed = true) := by
  cases conflicting <;> cases unresolved <;> cases failed <;> cases green <;>
    simp [admission.classify_ready_slot]

theorem classify_ready_slot_green_unblocked :
    admission.classify_ready_slot false false true false false false =
      ok admission.ready_slot.ReadySlot.Exempt := rfl

theorem classify_ready_slot_healthy_in_flight :
    admission.classify_ready_slot false false false false false false =
      ok admission.ready_slot.ReadySlot.Healthy := rfl

theorem default_hard_max_ready_ge_boost (boost : U32) :
    ∃ hard,
      admission.default_hard_max_ready boost = ok hard ∧
      boost ≤ hard :=
  ⟨core.num.U32.saturating_add boost admission.DEFAULT_BLOCKED_ALLOWANCE,
    rfl,
    u32_le_saturating_add_left boost admission.DEFAULT_BLOCKED_ALLOWANCE⟩

private def remainingBudgetPure
    (policy : admission.pull_boost_policy.PullBoostPolicy) (mqDepth healthy blocked : U32) : U32 :=
  let effCap := effectiveCapPure policy mqDepth
  let healthyRoom := core.num.U32.saturating_sub effCap healthy
  let totalReady := core.num.U32.saturating_add healthy blocked
  let totalRoom := core.num.U32.saturating_sub policy.hard_max_ready totalReady
  if healthyRoom < totalRoom then healthyRoom else totalRoom

private theorem remaining_budget_eq_pure
    (policy : admission.pull_boost_policy.PullBoostPolicy) (mqDepth healthy blocked : U32) :
    admission.remaining_budget policy mqDepth healthy blocked =
      ok (remainingBudgetPure policy mqDepth healthy blocked) := by
  unfold admission.remaining_budget remainingBudgetPure
  simp only [effective_ready_cap_eq_pure, lift, bind_ok]
  by_cases hlt :
      core.num.U32.saturating_sub (effectiveCapPure policy mqDepth) healthy <
        core.num.U32.saturating_sub policy.hard_max_ready
          (core.num.U32.saturating_add healthy blocked) <;>
    simp only [hlt, ↓reduceIte]

private theorem remaining_budget_pure_val
    (policy : admission.pull_boost_policy.PullBoostPolicy) (mqDepth healthy blocked : U32) :
    (remainingBudgetPure policy mqDepth healthy blocked).val =
      min ((effectiveCapPure policy mqDepth).val - healthy.val)
        (policy.hard_max_ready.val - min (UScalar.max .U32) (healthy.val + blocked.val)) := by
  unfold remainingBudgetPure
  dsimp only
  set hRoom := core.num.U32.saturating_sub (effectiveCapPure policy mqDepth) healthy
  set tReady := core.num.U32.saturating_add healthy blocked
  set tRoom := core.num.U32.saturating_sub policy.hard_max_ready tReady
  have hh : hRoom.val = (effectiveCapPure policy mqDepth).val - healthy.val :=
    u32_saturating_sub_val _ _
  have ht : tReady.val = min (UScalar.max .U32) (healthy.val + blocked.val) :=
    u32_saturating_add_val _ _
  have hr : tRoom.val = policy.hard_max_ready.val - tReady.val :=
    u32_saturating_sub_val _ _
  rw [← hh, ← ht, ← hr]
  by_cases hlt : hRoom < tRoom
  · have hlt' : hRoom.val < tRoom.val := (UScalar.lt_equiv hRoom tRoom).mp hlt
    simp only [hlt, ↓reduceIte, Nat.min_eq_left (Nat.le_of_lt hlt')]
  · have hle' : tRoom.val ≤ hRoom.val := Nat.not_lt.mp fun h => hlt ((UScalar.lt_equiv hRoom tRoom).mpr h)
    simp only [hlt, ↓reduceIte, Nat.min_eq_right hle']

private theorem remaining_budget_pure_antitone_mq
    (policy : admission.pull_boost_policy.PullBoostPolicy) (mq1 mq2 healthy blocked : U32)
    (hmq : mq1 ≤ mq2) :
    remainingBudgetPure policy mq2 healthy blocked ≤
      remainingBudgetPure policy mq1 healthy blocked := by
  refine (UScalar.le_equiv _ _).mpr ?_
  rw [remaining_budget_pure_val, remaining_budget_pure_val]
  exact Nat.le_min.mpr
    ⟨Nat.le_trans (Nat.min_le_left _ _)
      (Nat.sub_le_sub_right
        ((UScalar.le_equiv _ _).mp (effective_cap_pure_antitone_mq policy mq1 mq2 hmq))
        healthy.val),
     Nat.min_le_right _ _⟩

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
    (policy : admission.pull_boost_policy.PullBoostPolicy) (mq1 mq2 healthy blocked : U32)
    (hmq : mq1 ≤ mq2) :
    ∃ r1 r2,
      admission.remaining_budget policy mq1 healthy blocked = ok r1 ∧
      admission.remaining_budget policy mq2 healthy blocked = ok r2 ∧
      r2 ≤ r1 :=
  ⟨remainingBudgetPure policy mq1 healthy blocked,
    remainingBudgetPure policy mq2 healthy blocked,
    remaining_budget_eq_pure policy mq1 healthy blocked,
    remaining_budget_eq_pure policy mq2 healthy blocked,
    remaining_budget_pure_antitone_mq policy mq1 mq2 healthy blocked hmq⟩

theorem remaining_budget_antitone_healthy
    (policy : admission.pull_boost_policy.PullBoostPolicy) (mqDepth h1 h2 blocked : U32)
    (hh : h1 ≤ h2) :
    ∃ r1 r2,
      admission.remaining_budget policy mqDepth h1 blocked = ok r1 ∧
      admission.remaining_budget policy mqDepth h2 blocked = ok r2 ∧
      r2 ≤ r1 := by
  refine ⟨remainingBudgetPure policy mqDepth h1 blocked,
    remainingBudgetPure policy mqDepth h2 blocked,
    remaining_budget_eq_pure policy mqDepth h1 blocked,
    remaining_budget_eq_pure policy mqDepth h2 blocked, ?_⟩
  refine (UScalar.le_equiv _ _).mpr ?_
  rw [remaining_budget_pure_val, remaining_budget_pure_val]
  have hh' : h1.val ≤ h2.val := (UScalar.le_equiv h1 h2).mp hh
  have hsum : min (UScalar.max .U32) (h1.val + blocked.val) ≤
      min (UScalar.max .U32) (h2.val + blocked.val) :=
    Nat.le_min.mpr ⟨Nat.min_le_left _ _,
      Nat.le_trans (Nat.min_le_right _ _) (Nat.add_le_add_right hh' blocked.val)⟩
  exact Nat.le_min.mpr
    ⟨Nat.le_trans (Nat.min_le_left _ _) (Nat.sub_le_sub_left hh' _),
     Nat.le_trans (Nat.min_le_right _ _) (Nat.sub_le_sub_left hsum _)⟩

theorem remaining_budget_antitone_blocked
    (policy : admission.pull_boost_policy.PullBoostPolicy) (mqDepth healthy b1 b2 : U32)
    (hb : b1 ≤ b2) :
    ∃ r1 r2,
      admission.remaining_budget policy mqDepth healthy b1 = ok r1 ∧
      admission.remaining_budget policy mqDepth healthy b2 = ok r2 ∧
      r2 ≤ r1 := by
  refine ⟨remainingBudgetPure policy mqDepth healthy b1,
    remainingBudgetPure policy mqDepth healthy b2,
    remaining_budget_eq_pure policy mqDepth healthy b1,
    remaining_budget_eq_pure policy mqDepth healthy b2, ?_⟩
  refine (UScalar.le_equiv _ _).mpr ?_
  rw [remaining_budget_pure_val, remaining_budget_pure_val]
  have hb' : b1.val ≤ b2.val := (UScalar.le_equiv b1 b2).mp hb
  have hsum : min (UScalar.max .U32) (healthy.val + b1.val) ≤
      min (UScalar.max .U32) (healthy.val + b2.val) :=
    Nat.le_min.mpr ⟨Nat.min_le_left _ _,
      Nat.le_trans (Nat.min_le_right _ _) (Nat.add_le_add_left hb' healthy.val)⟩
  exact Nat.le_min.mpr
    ⟨Nat.min_le_left _ _,
     Nat.le_trans (Nat.min_le_right _ _) (Nat.sub_le_sub_left hsum _)⟩

theorem remaining_budget_respects_hard_max_ready
    (policy : admission.pull_boost_policy.PullBoostPolicy) (mqDepth healthy blocked : U32) :
    ∃ rem,
      admission.remaining_budget policy mqDepth healthy blocked = ok rem ∧
      (healthy.val + blocked.val ≤ policy.hard_max_ready.val →
        healthy.val + blocked.val + rem.val ≤ policy.hard_max_ready.val) ∧
      (policy.hard_max_ready.val ≤ healthy.val + blocked.val → rem = 0#u32) := by
  refine ⟨remainingBudgetPure policy mqDepth healthy blocked,
    remaining_budget_eq_pure policy mqDepth healthy blocked, ?_, ?_⟩
  · intro hle
    have hmax : policy.hard_max_ready.val ≤ UScalar.max .U32 := by scalar_tac
    have hsumLeMax : healthy.val + blocked.val ≤ UScalar.max .U32 := Nat.le_trans hle hmax
    have hrem : (remainingBudgetPure policy mqDepth healthy blocked).val ≤
        policy.hard_max_ready.val - (healthy.val + blocked.val) := by
      rw [remaining_budget_pure_val, Nat.min_eq_right hsumLeMax]
      exact Nat.min_le_right _ _
    exact Nat.le_trans (Nat.add_le_add_left hrem (healthy.val + blocked.val))
      (by rw [Nat.add_sub_of_le hle])
  · intro hge
    have hmax : policy.hard_max_ready.val ≤ UScalar.max .U32 := by scalar_tac
    have hleMin : policy.hard_max_ready.val ≤ min (UScalar.max .U32) (healthy.val + blocked.val) :=
      Nat.le_min.mpr ⟨hmax, hge⟩
    have hsub : policy.hard_max_ready.val - min (UScalar.max .U32) (healthy.val + blocked.val) = 0 :=
      Nat.sub_eq_zero_of_le hleMin
    have hval0 : (remainingBudgetPure policy mqDepth healthy blocked).val = 0 := by
      rw [remaining_budget_pure_val, hsub, Nat.min_eq_right (Nat.zero_le _)]
    have h0 : (0#u32).val = 0 := by scalar_tac
    exact UScalar.eq_of_val_eq (by rw [hval0, h0])

theorem remaining_budget_respects_effective_cap
    (policy : admission.pull_boost_policy.PullBoostPolicy) (mqDepth healthy blocked : U32) :
    ∃ cap rem,
      admission.effective_ready_cap policy mqDepth = ok cap ∧
      admission.remaining_budget policy mqDepth healthy blocked = ok rem ∧
      rem ≤ core.num.U32.saturating_sub cap healthy := by
  refine ⟨effectiveCapPure policy mqDepth,
    remainingBudgetPure policy mqDepth healthy blocked,
    effective_ready_cap_eq_pure policy mqDepth,
    remaining_budget_eq_pure policy mqDepth healthy blocked, ?_⟩
  refine (UScalar.le_equiv _ _).mpr ?_
  rw [remaining_budget_pure_val, u32_saturating_sub_val]
  exact Nat.min_le_left _ _

theorem remaining_budget_zero_base
    (policy : admission.pull_boost_policy.PullBoostPolicy) (mqDepth healthy blocked : U32)
    (h0 : policy.base_cap = 0#u32) :
    admission.remaining_budget policy mqDepth healthy blocked = ok 0#u32 := by
  rw [remaining_budget_eq_pure]
  have hcap0 : (effectiveCapPure policy mqDepth).val = 0 := by
    unfold effectiveCapPure
    simp only [h0, ↓reduceIte]
    scalar_tac
  have hval0 : (remainingBudgetPure policy mqDepth healthy blocked).val = 0 := by
    rw [remaining_budget_pure_val, hcap0, Nat.zero_sub, Nat.min_eq_left (Nat.zero_le _)]
  have hz : (0#u32).val = 0 := by scalar_tac
  exact congrArg ok (UScalar.eq_of_val_eq (by rw [hval0, hz]))

theorem blocked_ready_non_starvation
    (policy : admission.pull_boost_policy.PullBoostPolicy) (mqDepth healthy blocked cap : U32)
    (resources : admission.resource_state.ResourceState)
    (hcap : admission.effective_ready_cap policy mqDepth = ok cap)
    (hvalid : admission.is_valid_resources resources = ok true)
    (hfree : admission.is_resource_congested resources = ok false)
    (hHealthyRoom : healthy.val < cap.val)
    (hTotalRoom : healthy.val + blocked.val < policy.hard_max_ready.val) :
    ∃ rem,
      admission.remaining_budget policy mqDepth healthy blocked = ok rem ∧
      rem ≠ 0#u32 ∧
      admission.admit_verdict false true resources rem = ok admission.Verdict.WithinCap := by
  have hcapEq : cap = effectiveCapPure policy mqDepth := by
    have h := hcap.symm.trans (effective_ready_cap_eq_pure policy mqDepth)
    simp only [Result.ok.injEq] at h
    exact h
  rw [hcapEq] at hHealthyRoom
  have hmax : policy.hard_max_ready.val ≤ UScalar.max .U32 := by scalar_tac
  have hsumLeMax : healthy.val + blocked.val ≤ UScalar.max .U32 :=
    Nat.le_trans (Nat.le_of_lt hTotalRoom) hmax
  have h1 : 0 < (effectiveCapPure policy mqDepth).val - healthy.val := Nat.sub_pos_of_lt hHealthyRoom
  have h2 : 0 < policy.hard_max_ready.val - (healthy.val + blocked.val) := Nat.sub_pos_of_lt hTotalRoom
  have hpos : 0 < (remainingBudgetPure policy mqDepth healthy blocked).val := by
    rw [remaining_budget_pure_val, Nat.min_eq_right hsumLeMax]
    exact Nat.lt_min.mpr ⟨h1, h2⟩
  have hne : remainingBudgetPure policy mqDepth healthy blocked ≠ 0#u32 := by
    intro hz
    have h0 : (0#u32).val = 0 := by scalar_tac
    rw [hz, h0] at hpos
    exact Nat.lt_irrefl 0 hpos
  refine ⟨remainingBudgetPure policy mqDepth healthy blocked,
    remaining_budget_eq_pure policy mqDepth healthy blocked, hne, ?_⟩
  simp [admission.admit_verdict, hvalid, hfree, hne]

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

private theorem runner_headroom_defers_regular
    (limit : admission.backpressure_limit.BackpressureLimit)
    (hbp : admission.is_valid_limit limit = ok true)
    (queued minFree free slotsLeft : U32) (hle : free ≤ minFree) :
    let res : admission.resource_state.ResourceState :=
      ⟨limit, queued, admission.runner_headroom_limit.RunnerHeadroomLimit.MinFree minFree, free⟩
    admission.admit_verdict false true res slotsLeft = ok admission.Verdict.Backpressure ∧
    admission.needs_detail false true res slotsLeft = ok false := by
  cases limit with
  | Invalid => simp [admission.is_valid_limit] at hbp
  | Unavailable =>
    simp [admission.needs_detail, admission.admit_verdict, admission.is_valid_resources,
      admission.is_valid_limit, admission.is_valid_headroom_limit,
      admission.is_resource_congested, admission.is_backpressured]
  | Unlimited =>
    simp [admission.needs_detail, admission.admit_verdict, admission.is_valid_resources,
      admission.is_valid_limit, admission.is_valid_headroom_limit,
      admission.is_resource_congested, admission.is_backpressured,
      admission.is_runner_congested, hle]
  | Max max =>
    by_cases hgt : queued > max
    · simp [admission.needs_detail, admission.admit_verdict, admission.is_valid_resources,
        admission.is_valid_limit, admission.is_valid_headroom_limit,
        admission.is_resource_congested, admission.is_backpressured, hgt]
    · simp [admission.needs_detail, admission.admit_verdict, admission.is_valid_resources,
        admission.is_valid_limit, admission.is_valid_headroom_limit,
        admission.is_resource_congested, admission.is_backpressured,
        admission.is_runner_congested, hgt, hle]

theorem runner_headroom_defers_regular_regardless_of_mq
    (policy : admission.pull_boost_policy.PullBoostPolicy) (mqDepth healthy blocked : U32)
    (limit : admission.backpressure_limit.BackpressureLimit)
    (hbp : admission.is_valid_limit limit = ok true)
    (queued minFree free : U32) (hle : free ≤ minFree) :
    let res : admission.resource_state.ResourceState :=
      ⟨limit, queued, admission.runner_headroom_limit.RunnerHeadroomLimit.MinFree minFree, free⟩
    ∃ rem,
      admission.remaining_budget policy mqDepth healthy blocked = ok rem ∧
      admission.admit_verdict false true res rem = ok admission.Verdict.Backpressure ∧
      admission.needs_detail false true res rem = ok false := by
  have hdef := runner_headroom_defers_regular limit hbp queued minFree free
    (remainingBudgetPure policy mqDepth healthy blocked) hle
  exact ⟨remainingBudgetPure policy mqDepth healthy blocked,
    remaining_budget_eq_pure policy mqDepth healthy blocked, hdef.1, hdef.2⟩

theorem at_min_free_threshold_defers_regular (minFree queued slotsLeft : U32)
    (limit : admission.backpressure_limit.BackpressureLimit)
    (hbp : admission.is_valid_limit limit = ok true) :
    let res : admission.resource_state.ResourceState :=
      ⟨limit, queued, admission.runner_headroom_limit.RunnerHeadroomLimit.MinFree minFree, minFree⟩
    admission.admit_verdict false true res slotsLeft = ok admission.Verdict.Backpressure ∧
    admission.needs_detail false true res slotsLeft = ok false :=
  runner_headroom_defers_regular limit hbp queued minFree minFree slotsLeft (u32_le_refl minFree)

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

theorem next_free_exhausts_on_within_cap (minFree free : U32) :
    admission.next_free_pr_runners
      (admission.runner_headroom_limit.RunnerHeadroomLimit.MinFree minFree) free
      admission.Verdict.WithinCap =
      ok 0#u32 := rfl

theorem next_free_unchanged_for_out_of_quota
    (limit : admission.runner_headroom_limit.RunnerHeadroomLimit) (free : U32) :
    admission.next_free_pr_runners limit free admission.Verdict.OutOfQuota = ok free := by
  cases limit <;> rfl

theorem next_free_unchanged_when_disabled (free : U32) (verdict : admission.Verdict) :
    admission.next_free_pr_runners
      admission.runner_headroom_limit.RunnerHeadroomLimit.Disabled free verdict = ok free := rfl

theorem refresh_queued_heavy_runs_conservative (max localQ obsQ : U32) :
    ∃ q,
      admission.refresh_queued_heavy_runs
        (admission.backpressure_limit.BackpressureLimit.Max max) localQ obsQ = ok q ∧
      localQ ≤ q ∧ obsQ ≤ q := by
  by_cases hgt : obsQ > localQ
  · refine ⟨obsQ, ?_, u32_le_of_lt hgt, u32_le_refl obsQ⟩
    simp only [admission.refresh_queued_heavy_runs, hgt, ↓reduceIte]
  · refine ⟨localQ, ?_, u32_le_refl localQ, u32_le_of_not_lt hgt⟩
    simp only [admission.refresh_queued_heavy_runs, hgt, ↓reduceIte]

theorem refresh_free_pr_runners_conservative (minFree localF obsF : U32) :
    ∃ f,
      admission.refresh_free_pr_runners
        (admission.runner_headroom_limit.RunnerHeadroomLimit.MinFree minFree) localF obsF = ok f ∧
      f ≤ localF ∧ f ≤ obsF := by
  by_cases hlt : obsF < localF
  · refine ⟨obsF, ?_, u32_le_of_lt hlt, u32_le_refl obsF⟩
    simp only [admission.refresh_free_pr_runners, hlt, ↓reduceIte]
  · refine ⟨localF, ?_, u32_le_refl localF, u32_le_of_not_lt hlt⟩
    simp only [admission.refresh_free_pr_runners, hlt, ↓reduceIte]

theorem refresh_free_pr_runners_stays_zero (minFree obsF : U32) :
    admission.refresh_free_pr_runners
      (admission.runner_headroom_limit.RunnerHeadroomLimit.MinFree minFree) 0#u32 obsF =
      ok 0#u32 := by
  have hnot : ¬ obsF < 0#u32 := by
    intro hlt
    have hval := (UScalar.lt_equiv obsF 0#u32).mp hlt
    have h0 : (0#u32).val = 0 := by scalar_tac
    rw [h0] at hval
    exact Nat.not_lt_zero obsF.val hval
  simp only [admission.refresh_free_pr_runners, hnot, ↓reduceIte]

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

theorem headroom_second_regular_backpressured (minFree free queued slotsLeft : U32)
    (limit : admission.backpressure_limit.BackpressureLimit)
    (hbp : admission.is_valid_limit limit = ok true) :
    let nextRes : admission.resource_state.ResourceState :=
      ⟨limit, queued, admission.runner_headroom_limit.RunnerHeadroomLimit.MinFree minFree, 0#u32⟩
    admission.next_free_pr_runners
      (admission.runner_headroom_limit.RunnerHeadroomLimit.MinFree minFree) free
      admission.Verdict.WithinCap = ok 0#u32 ∧
    admission.admit_verdict false true nextRes slotsLeft = ok admission.Verdict.Backpressure ∧
    admission.needs_detail false true nextRes slotsLeft = ok false := by
  have h0 : 0#u32 ≤ minFree := (UScalar.le_equiv 0#u32 minFree).mpr (by scalar_tac)
  have hdef := runner_headroom_defers_regular limit hbp queued minFree 0#u32 slotsLeft h0
  exact ⟨rfl, hdef.1, hdef.2⟩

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
    intro hle2
    exact hok (u32_le_trans hfree hle2)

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
        by_cases hle1 : free1 ≤ minFree
        · simp [admission.admit_verdict, admission.is_valid_resources, admission.is_valid_limit,
            admission.is_valid_headroom_limit, admission.is_resource_congested,
            admission.is_backpressured, admission.is_runner_congested, hbp, hhd, hle1] at hadmit
        · have hle2 : ¬ free2 ≤ minFree := fun hle => hle1 (u32_le_trans hfree hle)
          simp [admission.admit_verdict, admission.is_valid_resources, admission.is_valid_limit,
            admission.is_valid_headroom_limit, admission.is_resource_congested,
            admission.is_backpressured, admission.is_runner_congested, hbp, hhd, hle1, hle2] at hadmit ⊢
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
          by_cases hle1 : free1 ≤ minFree
          · simp [admission.admit_verdict, admission.is_valid_resources, admission.is_valid_limit,
              admission.is_valid_headroom_limit, admission.is_resource_congested,
              admission.is_backpressured, admission.is_runner_congested, hbp, hhd, hgt, hle1] at hadmit
          · have hle2 : ¬ free2 ≤ minFree := fun hle => hle1 (u32_le_trans hfree hle)
            simp [admission.admit_verdict, admission.is_valid_resources, admission.is_valid_limit,
              admission.is_valid_headroom_limit, admission.is_resource_congested,
              admission.is_backpressured, admission.is_runner_congested, hbp, hhd, hgt, hle1, hle2] at hadmit ⊢
            exact hadmit

private theorem is_valid_resources_total (resources : admission.resource_state.ResourceState) :
    ∃ b, admission.is_valid_resources resources = ok b := by
  cases resources with
  | mk bp _ hd _ =>
    cases bp with
    | Invalid =>
      simp [admission.is_valid_resources, admission.is_valid_limit]
    | Unlimited | Max _ | Unavailable =>
      cases hd <;>
        simp [admission.is_valid_resources, admission.is_valid_limit,
          admission.is_valid_headroom_limit]

private theorem is_resource_congested_total (resources : admission.resource_state.ResourceState) :
    ∃ b, admission.is_resource_congested resources = ok b := by
  cases resources with
  | mk bp queued hd free =>
    cases bp with
    | Unavailable =>
      simp [admission.is_resource_congested, admission.is_backpressured]
    | Unlimited | Invalid =>
      cases hd <;>
        simp [admission.is_resource_congested, admission.is_backpressured,
          admission.is_runner_congested]
    | Max max =>
      by_cases hgt : queued > max
      · simp [admission.is_resource_congested, admission.is_backpressured, hgt]
      · cases hd <;>
          simp [admission.is_resource_congested, admission.is_backpressured,
            admission.is_runner_congested, hgt]

theorem admit_verdict_antitone_mq_depth
    (configValid : Bool) (policy : admission.pull_boost_policy.PullBoostPolicy)
    (mq1 mq2 healthy blocked : U32) (resources : admission.resource_state.ResourceState)
    (hmq : mq1 ≤ mq2) :
    ∃ r1 r2,
      admission.remaining_budget policy mq1 healthy blocked = ok r1 ∧
      admission.remaining_budget policy mq2 healthy blocked = ok r2 ∧
      (admission.admit_verdict false configValid resources r2 = ok admission.Verdict.WithinCap →
        admission.admit_verdict false configValid resources r1 = ok admission.Verdict.WithinCap) := by
  obtain ⟨r1, r2, hr1, hr2, hle⟩ := remaining_budget_antitone_mq_depth policy mq1 mq2 healthy blocked hmq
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

theorem veil_spec_skip_iff (counts : skip_policy.workflow_origin_counts.WorkflowOriginCounts) :
    skip_policy.allow_veil_spec_skip counts = ok true ↔
      counts.lean_verify > 0#u32 ∧ counts.pr_readiness_tests = 0#u32 ∧ counts.other = 0#u32 := by
  unfold skip_policy.allow_veil_spec_skip
  by_cases hl : counts.lean_verify > 0#u32
  · by_cases hr : counts.pr_readiness_tests = 0#u32
    · simp [hl, hr]
    · simp [hl, hr]
  · simp [hl]

theorem veil_spec_skip_allows_lean_only (lean : U32) (hl : lean > 0#u32) :
    skip_policy.allow_veil_spec_skip
      { lean_verify := lean, pr_readiness_tests := 0#u32, other := 0#u32 } = ok true := by
  simp [skip_policy.allow_veil_spec_skip, hl]

theorem veil_spec_skip_rejects_empty (readiness other : U32) :
    skip_policy.allow_veil_spec_skip
      { lean_verify := 0#u32, pr_readiness_tests := readiness, other := other } = ok false := by
  simp [skip_policy.allow_veil_spec_skip]

theorem veil_spec_skip_rejects_readiness (lean readiness other : U32) (hr : readiness ≠ 0#u32) :
    skip_policy.allow_veil_spec_skip
      { lean_verify := lean, pr_readiness_tests := readiness, other := other } = ok false := by
  unfold skip_policy.allow_veil_spec_skip
  by_cases hl : lean > 0#u32 <;> simp [hl, hr]

theorem veil_spec_skip_rejects_other (lean readiness other : U32) (ho : other ≠ 0#u32) :
    skip_policy.allow_veil_spec_skip
      { lean_verify := lean, pr_readiness_tests := readiness, other := other } = ok false := by
  unfold skip_policy.allow_veil_spec_skip
  by_cases hl : lean > 0#u32
  · by_cases hr : readiness = 0#u32 <;> simp [hl, hr, ho]
  · simp [hl]

theorem ci_tag_skip_rejects_other
    (kind : skip_policy.ci_success_tag_kind.CiSuccessTagKind) (ready : Bool)
    (lean readiness other : U32) (ho : other ≠ 0#u32) :
    skip_policy.allow_ci_success_tag_skip kind ready
      { lean_verify := lean, pr_readiness_tests := readiness, other := other } = ok false := by
  simp [skip_policy.allow_ci_success_tag_skip, ho]

theorem ci_tag_skip_rejects_empty
    (kind : skip_policy.ci_success_tag_kind.CiSuccessTagKind) (ready : Bool) :
    skip_policy.allow_ci_success_tag_skip kind ready
      { lean_verify := 0#u32, pr_readiness_tests := 0#u32, other := 0#u32 } = ok false := by
  have h0le : 0#u32 ≤ 1#u32 := by decide
  cases kind with
  | Unexpanded => simp [skip_policy.allow_ci_success_tag_skip, h0le]
  | Expanded => cases ready <;> simp [skip_policy.allow_ci_success_tag_skip]

theorem unexpanded_ci_tag_skip_iff (ready : Bool)
    (counts : skip_policy.workflow_origin_counts.WorkflowOriginCounts) :
    skip_policy.allow_ci_success_tag_skip
      skip_policy.ci_success_tag_kind.CiSuccessTagKind.Unexpanded ready counts = ok true ↔
      counts.other = 0#u32 ∧
      (counts.lean_verify > 0#u32 ∨ counts.pr_readiness_tests > 0#u32) ∧
      counts.lean_verify ≤ 1#u32 ∧ counts.pr_readiness_tests ≤ 1#u32 := by
  unfold skip_policy.allow_ci_success_tag_skip
  by_cases ho : counts.other = 0#u32
  · by_cases hl1 : counts.lean_verify ≤ 1#u32
    · by_cases hr1 : counts.pr_readiness_tests ≤ 1#u32
      · by_cases hl0 : counts.lean_verify > 0#u32
        · simp [ho, hl1, hr1, hl0]
        · simp [ho, hl1, hr1, hl0]
      · simp [ho, hl1, hr1]
    · simp [ho, hl1]
  · simp [ho]

theorem unexpanded_ci_tag_allows_single_and_paired (ready : Bool) :
    skip_policy.allow_ci_success_tag_skip
      skip_policy.ci_success_tag_kind.CiSuccessTagKind.Unexpanded ready
      { lean_verify := 1#u32, pr_readiness_tests := 0#u32, other := 0#u32 } = ok true ∧
    skip_policy.allow_ci_success_tag_skip
      skip_policy.ci_success_tag_kind.CiSuccessTagKind.Unexpanded ready
      { lean_verify := 0#u32, pr_readiness_tests := 1#u32, other := 0#u32 } = ok true ∧
    skip_policy.allow_ci_success_tag_skip
      skip_policy.ci_success_tag_kind.CiSuccessTagKind.Unexpanded ready
      { lean_verify := 1#u32, pr_readiness_tests := 1#u32, other := 0#u32 } = ok true := by
  have h1 : 1#u32 > 0#u32 := by decide
  have h0le : 0#u32 ≤ 1#u32 := by decide
  simp [skip_policy.allow_ci_success_tag_skip, h1, h0le]

theorem unexpanded_ci_tag_rejects_duplicate_lean (ready : Bool) (lean readiness other : U32)
    (hl : lean > 1#u32) :
    skip_policy.allow_ci_success_tag_skip
      skip_policy.ci_success_tag_kind.CiSuccessTagKind.Unexpanded ready
      { lean_verify := lean, pr_readiness_tests := readiness, other := other } = ok false := by
  have hnotle : ¬ (lean ≤ 1#u32) := by intro hle; scalar_tac
  unfold skip_policy.allow_ci_success_tag_skip
  by_cases ho : other = 0#u32 <;> simp [ho, hnotle]

theorem unexpanded_ci_tag_rejects_duplicate_readiness (ready : Bool) (lean readiness other : U32)
    (hr : readiness > 1#u32) :
    skip_policy.allow_ci_success_tag_skip
      skip_policy.ci_success_tag_kind.CiSuccessTagKind.Unexpanded ready
      { lean_verify := lean, pr_readiness_tests := readiness, other := other } = ok false := by
  have hnotle : ¬ (readiness ≤ 1#u32) := by intro hle; scalar_tac
  unfold skip_policy.allow_ci_success_tag_skip
  by_cases ho : other = 0#u32
  · by_cases hl : lean ≤ 1#u32 <;> simp [ho, hl, hnotle]
  · simp [ho]

theorem expanded_ci_tag_skip_iff (ready : Bool)
    (counts : skip_policy.workflow_origin_counts.WorkflowOriginCounts) :
    skip_policy.allow_ci_success_tag_skip
      skip_policy.ci_success_tag_kind.CiSuccessTagKind.Expanded ready counts = ok true ↔
      ready = false ∧ counts.other = 0#u32 ∧
      ((counts.lean_verify > 0#u32 ∧ counts.pr_readiness_tests = 0#u32) ∨
       (counts.pr_readiness_tests > 0#u32 ∧ counts.lean_verify = 0#u32)) := by
  unfold skip_policy.allow_ci_success_tag_skip
  by_cases ho : counts.other = 0#u32
  · cases ready with
    | true => simp [ho]
    | false =>
      by_cases hl : counts.lean_verify > 0#u32
      · have hl_ne : counts.lean_verify ≠ 0#u32 := by
          intro h
          rw [h] at hl
          exact (by decide : ¬ (0#u32 > 0#u32)) hl
        simp [ho, hl, hl_ne]
      · have hl_eq : counts.lean_verify = 0#u32 := UScalar.eq_of_val_eq (by scalar_tac)
        simp [ho, hl_eq]
  · simp [ho]

theorem expanded_ci_tag_rejects_ready
    (counts : skip_policy.workflow_origin_counts.WorkflowOriginCounts) :
    skip_policy.allow_ci_success_tag_skip
      skip_policy.ci_success_tag_kind.CiSuccessTagKind.Expanded true counts = ok false := by
  unfold skip_policy.allow_ci_success_tag_skip
  by_cases ho : counts.other = 0#u32 <;> simp [ho]

theorem expanded_ci_tag_allows_homogeneous_draft (n : U32) (hn : n > 0#u32) :
    skip_policy.allow_ci_success_tag_skip
      skip_policy.ci_success_tag_kind.CiSuccessTagKind.Expanded false
      { lean_verify := n, pr_readiness_tests := 0#u32, other := 0#u32 } = ok true ∧
    skip_policy.allow_ci_success_tag_skip
      skip_policy.ci_success_tag_kind.CiSuccessTagKind.Expanded false
      { lean_verify := 0#u32, pr_readiness_tests := n, other := 0#u32 } = ok true := by
  simp [skip_policy.allow_ci_success_tag_skip, hn]

theorem expanded_ci_tag_rejects_mixed_provenance (ready : Bool) (lean readiness other : U32)
    (hl : lean > 0#u32) (hr : readiness > 0#u32) :
    skip_policy.allow_ci_success_tag_skip
      skip_policy.ci_success_tag_kind.CiSuccessTagKind.Expanded ready
      { lean_verify := lean, pr_readiness_tests := readiness, other := other } = ok false := by
  have hr_ne : readiness ≠ 0#u32 := by
    intro h
    rw [h] at hr
    exact (by decide : ¬ (0#u32 > 0#u32)) hr
  unfold skip_policy.allow_ci_success_tag_skip
  by_cases ho : other = 0#u32
  · cases ready <;> simp [ho, hl, hr_ne]
  · simp [ho]

/-! ### Checks of one route

`allowRouteSkip` of `tools/xtask/specs/draft_ready.qnt:42` lets a check of the code route be skipped
only when documentation passed, and the docs check only when code passed. The theorems range over every
kind of check and all four pairs of route results. -/

/-- The route that runs a check of `kind` on its own: code for `true`, documentation for `false`. -/
def RunsForCode : skip_policy.route_job_kind.RouteJobKind → Prop
  | .CodeJob => True
  | .FastGatesAislop => True
  | .DocsCheck => False

/-- `allow_route_skip` gives a verdict on every input. -/
theorem route_skip_total (kind : skip_policy.route_job_kind.RouteJobKind) (docs code : Bool) :
    ∃ b : Bool, skip_policy.allow_route_skip kind docs code = ok b := by
  cases kind <;> exact ⟨_, rfl⟩

/-- A skipped check is allowed iff the route that does not run it passed. -/
theorem route_skip_iff (kind : skip_policy.route_job_kind.RouteJobKind) (docs code : Bool) :
    skip_policy.allow_route_skip kind docs code = ok true ↔
      (RunsForCode kind ∧ docs = true) ∨ (¬ RunsForCode kind ∧ code = true) := by
  cases kind <;> cases docs <;> cases code <;>
    simp [skip_policy.allow_route_skip, RunsForCode]

/-- A skipped `fast-gates-aislop` is allowed iff documentation passed, whatever the code jobs say. -/
theorem fast_gates_aislop_skip_iff_docs (docs code : Bool) :
    skip_policy.allow_route_skip .FastGatesAislop docs code = ok true ↔ docs = true := by
  cases docs <;> simp [skip_policy.allow_route_skip]

/-- Passed code jobs never excuse a skipped half of the fast gates. -/
theorem fast_gates_aislop_skip_rejected_for_code (code : Bool) :
    skip_policy.allow_route_skip .FastGatesAislop false code = ok false := rfl

/-- A head that passed neither route may skip no check of either. -/
theorem route_skip_rejects_without_passed_route (kind : skip_policy.route_job_kind.RouteJobKind) :
    skip_policy.allow_route_skip kind false false = ok false := by
  cases kind <;> rfl

/-! ### A Draft whose heavy workflows skipped it

`workflowEnd` and `answerFor` of `tools/xtask/specs/boundary/draft_ready_skipped_ci_boundary.qnt:89`
let a Draft through when each of the three workflows skipped the Draft or passed as a whole and
`Bug PR MBT` passed. The theorems range over every end of both checks and over every evidence. -/

/-- `draft_workflow_end` gives an end on every input. -/
theorem draft_end_total (gate firstJob : skip_policy.check_end.CheckEnd) :
    ∃ e, skip_policy.draft_workflow_end gate firstJob = ok e := by
  cases gate <;> cases firstJob <;> exact ⟨_, rfl⟩

/-- A workflow passed iff its gate and its first job both passed. -/
theorem draft_end_passed_iff (gate firstJob : skip_policy.check_end.CheckEnd) :
    skip_policy.draft_workflow_end gate firstJob = ok .Passed ↔
      gate = .Passed ∧ firstJob = .Passed := by
  cases gate <;> cases firstJob <;> simp [skip_policy.draft_workflow_end]

/-- A workflow skipped the Draft iff its gate and its first job were both skipped. -/
theorem draft_end_skipped_iff (gate firstJob : skip_policy.check_end.CheckEnd) :
    skip_policy.draft_workflow_end gate firstJob = ok .Skipped ↔
      gate = .Skipped ∧ firstJob = .Skipped := by
  cases gate <;> cases firstJob <;> simp [skip_policy.draft_workflow_end]

/-- `draft_evidence_allows` gives a verdict on every input. -/
theorem draft_evidence_total (evidence : skip_policy.draft_evidence.DraftEvidence) :
    ∃ b : Bool, skip_policy.draft_evidence_allows evidence = ok b := by
  obtain ⟨main, lean, docs, bug, route⟩ := evidence
  cases main <;> cases lean <;> cases docs <;> cases bug <;> cases route <;>
    simp [skip_policy.draft_evidence_allows]

/-- A Draft is let through iff `Bug PR MBT` passed, Lean Verify and Docs CI are settled, and Main PR
CI either skipped the Draft or passed together with the jobs of its route. -/
theorem draft_evidence_iff (evidence : skip_policy.draft_evidence.DraftEvidence) :
    skip_policy.draft_evidence_allows evidence = ok true ↔
      evidence.bug_passed = true ∧ evidence.lean ≠ .Unsettled ∧ evidence.docs ≠ .Unsettled ∧
        (evidence.main = .Skipped ∨ evidence.main = .Passed ∧ evidence.route_passed = true) := by
  obtain ⟨main, lean, docs, bug, route⟩ := evidence
  cases main <;> cases lean <;> cases docs <;> cases bug <;> cases route <;>
    simp [skip_policy.draft_evidence_allows]

/-- A Draft on which the three workflows skipped every job needs `Bug PR MBT` and nothing else. -/
theorem draft_idle_iff_bug_evidence (bug route : Bool) :
    skip_policy.draft_evidence_allows ⟨.Skipped, .Skipped, .Skipped, bug, route⟩ = ok true ↔
      bug = true := by
  cases bug <;> cases route <;> simp [skip_policy.draft_evidence_allows]

/-- A workflow whose gate and first job ended differently holds the Draft, whichever of the three
workflows it is and whatever the others say. -/
theorem draft_half_run_holds (gate firstJob e x y : skip_policy.check_end.CheckEnd) (bug route : Bool)
    (hne : gate ≠ firstJob) (he : skip_policy.draft_workflow_end gate firstJob = ok e) :
    skip_policy.draft_evidence_allows ⟨e, x, y, bug, route⟩ = ok false ∧
      skip_policy.draft_evidence_allows ⟨x, e, y, bug, route⟩ = ok false ∧
        skip_policy.draft_evidence_allows ⟨x, y, e, bug, route⟩ = ok false := by
  have hun : e = .Unsettled := by
    cases gate <;> cases firstJob <;> simp_all [skip_policy.draft_workflow_end]
  subst hun
  cases x <;> cases y <;> cases bug <;> cases route <;>
    simp [skip_policy.draft_evidence_allows]

theorem reviewer_check_terminal_ok_cases :
    review_gate.reviewer_check_is_terminal_ok
      review_gate.reviewer_check_state.ReviewerCheckState.Success = ok true ∧
    review_gate.reviewer_check_is_terminal_ok
      review_gate.reviewer_check_state.ReviewerCheckState.Neutral = ok true ∧
    review_gate.reviewer_check_is_terminal_ok
      review_gate.reviewer_check_state.ReviewerCheckState.Skipped = ok true ∧
    review_gate.reviewer_check_is_terminal_ok
      review_gate.reviewer_check_state.ReviewerCheckState.Absent = ok false ∧
    review_gate.reviewer_check_is_terminal_ok
      review_gate.reviewer_check_state.ReviewerCheckState.Pending = ok false ∧
    review_gate.reviewer_check_is_terminal_ok
      review_gate.reviewer_check_state.ReviewerCheckState.Failed = ok false := by
  exact ⟨rfl, rfl, rfl, rfl, rfl, rfl⟩

theorem review_gate_invalid_config_fail_closed
    (input : review_gate.review_gate_input.ReviewGateInput)
    (hcfg : input.config_valid = false) :
    review_gate.evaluate_review_gate input =
      ok review_gate.review_gate_verdict.ReviewGateVerdict.InvalidConfig ∧
    review_gate.review_gate_allows_promotion input = ok false := by
  simp [review_gate.review_gate_allows_promotion, review_gate.evaluate_review_gate, hcfg]

theorem review_gate_incomplete_threads_fail_closed
    (input : review_gate.review_gate_input.ReviewGateInput)
    (hcfg : input.config_valid = true) (hth : input.threads_complete = false) :
    review_gate.evaluate_review_gate input =
      ok review_gate.review_gate_verdict.ReviewGateVerdict.IncompleteThreads ∧
    review_gate.review_gate_allows_promotion input = ok false := by
  simp [review_gate.review_gate_allows_promotion, review_gate.evaluate_review_gate, hcfg, hth]

theorem review_gate_unresolved_threads_blocks
    (input : review_gate.review_gate_input.ReviewGateInput)
    (hunres : input.unresolved_threads > 0#u32) :
    review_gate.review_gate_allows_promotion input = ok false := by
  cases hcfg : input.config_valid
  · simp [review_gate.review_gate_allows_promotion, review_gate.evaluate_review_gate, hcfg]
  · cases hth : input.threads_complete
    · simp [review_gate.review_gate_allows_promotion, review_gate.evaluate_review_gate, hcfg, hth]
    · simp [review_gate.review_gate_allows_promotion, review_gate.evaluate_review_gate, hcfg, hth, hunres]

theorem review_gate_blocking_reviewer_blocks
    (input : review_gate.review_gate_input.ReviewGateInput)
    (hblk : input.blocking_reviewers > 0#u32) :
    review_gate.review_gate_allows_promotion input = ok false := by
  cases hcfg : input.config_valid
  · simp [review_gate.review_gate_allows_promotion, review_gate.evaluate_review_gate, hcfg]
  · cases hth : input.threads_complete
    · simp [review_gate.review_gate_allows_promotion, review_gate.evaluate_review_gate, hcfg, hth]
    · by_cases hunres : input.unresolved_threads > 0#u32
      · simp [review_gate.review_gate_allows_promotion, review_gate.evaluate_review_gate, hcfg, hth, hunres]
      · simp [review_gate.review_gate_allows_promotion, review_gate.evaluate_review_gate, hcfg, hth, hunres, hblk]

theorem review_gate_waiting_reviewers_blocks
    (input : review_gate.review_gate_input.ReviewGateInput)
    (hwait : input.completed_reviewers < input.required_reviewers) :
    review_gate.review_gate_allows_promotion input = ok false := by
  cases hcfg : input.config_valid
  · simp [review_gate.review_gate_allows_promotion, review_gate.evaluate_review_gate, hcfg]
  · cases hth : input.threads_complete
    · simp [review_gate.review_gate_allows_promotion, review_gate.evaluate_review_gate, hcfg, hth]
    · by_cases hunres : input.unresolved_threads > 0#u32
      · simp [review_gate.review_gate_allows_promotion, review_gate.evaluate_review_gate, hcfg, hth, hunres]
      · by_cases hblk : input.blocking_reviewers > 0#u32
        · simp [review_gate.review_gate_allows_promotion, review_gate.evaluate_review_gate, hcfg, hth, hunres, hblk]
        · simp [review_gate.review_gate_allows_promotion, review_gate.evaluate_review_gate, hcfg, hth, hunres, hblk, hwait]

theorem review_gate_allows_promotion_iff
    (input : review_gate.review_gate_input.ReviewGateInput) :
    review_gate.review_gate_allows_promotion input = ok true ↔
      input.config_valid = true ∧
      input.threads_complete = true ∧
      input.unresolved_threads = 0#u32 ∧
      input.blocking_reviewers = 0#u32 ∧
      input.required_reviewers ≤ input.completed_reviewers := by
  cases hcfg : input.config_valid
  · simp [review_gate.review_gate_allows_promotion, review_gate.evaluate_review_gate, hcfg]
  · cases hth : input.threads_complete
    · simp [review_gate.review_gate_allows_promotion, review_gate.evaluate_review_gate, hcfg, hth]
    · by_cases hunres : input.unresolved_threads > 0#u32
      · have hne : input.unresolved_threads ≠ 0#u32 := by
          intro h; rw [h] at hunres; exact (by decide : ¬ (0#u32 > 0#u32)) hunres
        simp [review_gate.review_gate_allows_promotion, review_gate.evaluate_review_gate, hcfg, hth, hunres, hne]
      · have hunres0 : input.unresolved_threads = 0#u32 := UScalar.eq_of_val_eq (by scalar_tac)
        by_cases hblk : input.blocking_reviewers > 0#u32
        · have hne : input.blocking_reviewers ≠ 0#u32 := by
            intro h; rw [h] at hblk; exact (by decide : ¬ (0#u32 > 0#u32)) hblk
          simp [review_gate.review_gate_allows_promotion, review_gate.evaluate_review_gate, hcfg, hth, hunres, hblk, hne]
        · have hblk0 : input.blocking_reviewers = 0#u32 := UScalar.eq_of_val_eq (by scalar_tac)
          by_cases hwait : input.completed_reviewers < input.required_reviewers
          · have hnotle : ¬ (input.required_reviewers ≤ input.completed_reviewers) := by
              intro hle
              exact Nat.not_le.mpr ((UScalar.lt_equiv _ _).mp hwait) ((UScalar.le_equiv _ _).mp hle)
            simp [review_gate.review_gate_allows_promotion, review_gate.evaluate_review_gate, hcfg, hth, hunres, hblk, hwait, hnotle]
          · have hle : input.required_reviewers ≤ input.completed_reviewers := u32_le_of_not_lt hwait
            simp [review_gate.review_gate_allows_promotion, review_gate.evaluate_review_gate, hcfg, hth, hwait, hunres0, hblk0, hle]

end DraftReady
