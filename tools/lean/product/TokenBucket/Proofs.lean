import TokenBucket.Funs

/-! Properties of `TokenBucket::offer` in
`crates/actor/kernel/src/kernel/timing/token_bucket/token_bucket_value.rs`, for the invariants
of `crates/actor/kernel/specs/interface/token_bucket_contract.qnt` (#1148). -/

namespace TokenBucket.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_kernel
open kernel.timing.token_bucket.token_bucket_value

theorem sat_add_val (x y : I64) :
    (core.num.I64.saturating_add x y).val = max I64.min (min I64.max (x.val + y.val)) := by
  -- The clamped sum already fits in the signed bit vector.
  change (BitVec.ofInt 64 (max (IScalar.min .I64) (min (IScalar.max .I64) (x.val + y.val)))).toInt = _
  rw [IScalar.min_IScalarTy_I64_eq, IScalar.max_IScalarTy_I64_eq]
  apply BitVec.toInt_ofInt_eq_self (by decide) <;> scalar_tac

/-- A negative cost is refused and leaves the bucket as it is, where the original throws
(`TokenBucket.scala:55`) before it reads the clock. -/
theorem offer_negative {C : Type} (inst : fraktor_actor_port.clock.Clock C) (s : TokenBucket C)
    (cost : I64) (h : cost.val < 0) :
    TokenBucket.offer inst s cost = ok (.Err (.NegativeCost cost), s) := by
  unfold TokenBucket.offer
  simp [show cost < 0#i64 by scalar_tac]

/-- For a cost that is not negative, `offer` returns the delay of `charge` and never refuses. -/
theorem offer_of_charge {C : Type} (inst : fraktor_actor_port.clock.Clock C) (s : TokenBucket C)
    (cost : I64) (hcost : 0 ≤ cost.val) (P : I64 × TokenBucket C → Prop)
    (h : TokenBucket.charge inst s cost ⦃ p => P p ⦄) :
    TokenBucket.offer inst s cost ⦃ q => ∃ delay, q.1 = .Ok delay ∧ P (delay, q.2) ⦄ := by
  unfold TokenBucket.offer
  simp only [show ¬ cost < 0#i64 by scalar_tac, ite_false]
  apply WP.spec_bind h
  rintro ⟨delay, b⟩ hp
  exact WP.spec_ok _ |>.mpr ⟨delay, rfl, hp⟩

/-- The post-condition of `charge` for a state `s`. -/
def Kept {C : Type} (s : TokenBucket C) (p : I64 × TokenBucket C) : Prop :=
  0 ≤ p.2.available_tokens.val ∧ p.2.available_tokens.val ≤ p.2.capacity.val ∧
  p.2.capacity = s.capacity ∧ p.2.nanos_between_tokens = s.nanos_between_tokens

theorem bmod_small (v : Int) (h1 : -2 ^ 63 ≤ v) (h2 : v < 2 ^ 63) : v.bmod (2 ^ 64) = v := by
  exact bmod_pow_numBits_eq_of_lt .I64 v h1 h2

/-- The part of `charge` after the arrived tokens are counted, with `x` the new last update and
`ta` the arrived tokens. -/
theorem tail {C : Type} (s : TokenBucket C) (cost now x ta : I64)
    (ha0 : 0 ≤ s.available_tokens.val) (hac : s.available_tokens.val ≤ s.capacity.val)
    (hcost : 0 ≤ cost.val) (hta : 0 ≤ ta.val) :
    (do
      let i1 ← lift (core.num.I64.saturating_add s.available_tokens ta)
      let i2 ← lift (core.cmp.impls.OrdI64.min i1 s.capacity)
      if cost ≤ i2 then do
          let i3 ← i2 - cost
          ok (0#i64, { s with available_tokens := i3, last_update := x })
        else do
          let remaining_cost ← cost - i2
          let time_since_token_arrival ← lift (core.num.I64.wrapping_sub now x)
          let i3 ← lift (core.num.I64.wrapping_mul remaining_cost s.nanos_between_tokens)
          let delay ← lift (core.num.I64.wrapping_sub i3 time_since_token_arrival)
          let i4 ← lift (core.num.I64.wrapping_add now delay)
          ok (delay, { s with available_tokens := 0#i64, last_update := i4 }))
      ⦃ p => Kept s p ⦄ := by
  have hsat := sat_add_val s.available_tokens ta
  have hmin := core.cmp.impls.OrdI64.min_val (core.num.I64.saturating_add s.available_tokens ta) s.capacity
  simp only [lift, bind_ok]
  generalize core.cmp.impls.OrdI64.min (core.num.I64.saturating_add s.available_tokens ta) s.capacity = i2 at hmin ⊢
  rw [hsat] at hmin
  simp only [I64.min_eq, I64.max_eq] at hmin
  have h2lo : 0 ≤ i2.val := by scalar_tac
  have h2hi : i2.val ≤ s.capacity.val := by scalar_tac
  split
  · rename_i hle
    have hle' : cost.val ≤ i2.val := hle
    step*
    refine ⟨?_, ?_, rfl, rfl⟩ <;> dsimp <;> scalar_tac
  · step*
    refine ⟨by simp, ?_, rfl, rfl⟩
    dsimp
    scalar_tac

/-- Without wrap-around, the part of `charge` after the arrived tokens are counted is the step of
`offerWith("none", cost)` in `token_bucket.qnt`, with `A = min (available + ta) capacity` the
tokens after the arrival and `x` the grid point of the last arrival. -/
theorem tail_exact {C : Type} (s : TokenBucket C) (cost now x ta : I64)
    (ha0 : 0 ≤ s.available_tokens.val) (hac : s.available_tokens.val ≤ s.capacity.val)
    (hcost : 0 ≤ cost.val) (hta : 0 ≤ ta.val)
    (hnx0 : x.val ≤ now.val) (hnx1 : now.val - x.val < s.nanos_between_tokens.val)
    (hfit : cost.val * s.nanos_between_tokens.val ≤ I64.max)
    (hfit2 : now.val + cost.val * s.nanos_between_tokens.val ≤ I64.max) :
    (do
      let i1 ← lift (core.num.I64.saturating_add s.available_tokens ta)
      let i2 ← lift (core.cmp.impls.OrdI64.min i1 s.capacity)
      if cost ≤ i2 then do
          let i3 ← i2 - cost
          ok (0#i64, { s with available_tokens := i3, last_update := x })
        else do
          let remaining_cost ← cost - i2
          let time_since_token_arrival ← lift (core.num.I64.wrapping_sub now x)
          let i3 ← lift (core.num.I64.wrapping_mul remaining_cost s.nanos_between_tokens)
          let delay ← lift (core.num.I64.wrapping_sub i3 time_since_token_arrival)
          let i4 ← lift (core.num.I64.wrapping_add now delay)
          ok (delay, { s with available_tokens := 0#i64, last_update := i4 }))
      ⦃ (p : I64 × TokenBucket C) =>
        (cost.val ≤ min (s.available_tokens.val + ta.val) s.capacity.val ∧
          p.1 = 0#i64 ∧
          p.2.available_tokens.val = min (s.available_tokens.val + ta.val) s.capacity.val - cost.val ∧
          p.2.last_update.val = x.val) ∨
        (min (s.available_tokens.val + ta.val) s.capacity.val < cost.val ∧
          p.1.val = (cost.val - min (s.available_tokens.val + ta.val) s.capacity.val) *
            s.nanos_between_tokens.val - (now.val - x.val) ∧
          p.2.available_tokens.val = 0 ∧
          p.2.last_update.val = x.val + (cost.val - min (s.available_tokens.val + ta.val) s.capacity.val) *
            s.nanos_between_tokens.val) ⦄ := by
  have hsat := sat_add_val s.available_tokens ta
  have hmin := core.cmp.impls.OrdI64.min_val (core.num.I64.saturating_add s.available_tokens ta) s.capacity
  have hcapmax := s.capacity.hmax
  have hxmin := x.hmin
  simp only [IScalarTy.numBits] at hcapmax hxmin
  simp only [lift, bind_ok]
  generalize core.cmp.impls.OrdI64.min (core.num.I64.saturating_add s.available_tokens ta) s.capacity = i2 at hmin ⊢
  rw [hsat] at hmin
  simp only [I64.min_eq, I64.max_eq] at hmin
  have hA : i2.val = min (s.available_tokens.val + ta.val) s.capacity.val := by scalar_tac
  rw [← hA]
  have h2lo : 0 ≤ i2.val := by scalar_tac
  have hmax := I64.max_eq
  split
  · rename_i hle
    have hle' : cost.val ≤ i2.val := hle
    step*
  · rename_i hgt
    have hgt' : i2.val < cost.val := by have : ¬ cost.val ≤ i2.val := hgt; scalar_tac
    step*
    have hrc : remaining_cost.val ≤ cost.val := by scalar_tac
    have hn : 0 < s.nanos_between_tokens.val := by scalar_tac
    have hmul : remaining_cost.val * s.nanos_between_tokens.val ≤ cost.val * s.nanos_between_tokens.val :=
      Int.mul_le_mul_of_nonneg_right hrc (by scalar_tac)
    have hpos : s.nanos_between_tokens.val ≤ remaining_cost.val * s.nanos_between_tokens.val := by
      have := Int.mul_le_mul_of_nonneg_right (show 1 ≤ remaining_cost.val by scalar_tac)
        (show 0 ≤ s.nanos_between_tokens.val by scalar_tac)
      simpa using this
    have hd : (core.num.I64.wrapping_sub (core.num.I64.wrapping_mul remaining_cost s.nanos_between_tokens)
        (core.num.I64.wrapping_sub now x)).val =
        remaining_cost.val * s.nanos_between_tokens.val - (now.val - x.val) := by
      rw [core.num.I64.wrapping_sub_val_eq, core.num.I64.wrapping_mul_val_eq, core.num.I64.wrapping_sub_val_eq,
        bmod_small (remaining_cost.val * s.nanos_between_tokens.val) (by scalar_tac) (by scalar_tac),
        bmod_small (now.val - x.val) (by scalar_tac) (by scalar_tac)]
      exact bmod_small _ (by scalar_tac) (by scalar_tac)
    refine Or.inr ⟨hgt', by rw [hd, remaining_cost_post], by simp, ?_⟩
    rw [core.num.I64.wrapping_add_val_eq, hd]
    rw [show now.val + (remaining_cost.val * s.nanos_between_tokens.val - (now.val - x.val)) =
      x.val + remaining_cost.val * s.nanos_between_tokens.val by ring]
    rw [bmod_small _ (by scalar_tac) (by scalar_tac), remaining_cost_post]

/-- `charge` does not panic and keeps `0 ≤ available ≤ capacity` (`availableWithinCapacity`), for
every clock reading, including readings that make the time differences wrap. -/
theorem charge_keeps_state {C : Type} (inst : fraktor_actor_port.clock.Clock C) (s : TokenBucket C)
    (cost : I64) (d : core.time.Duration) (hclk : inst.monotonic s.clock = ok d)
    (hn : 0 < s.nanos_between_tokens.val) (ha0 : 0 ≤ s.available_tokens.val)
    (hac : s.available_tokens.val ≤ s.capacity.val) (hcost : 0 ≤ cost.val) :
    TokenBucket.charge inst s cost ⦃ p =>
      0 ≤ p.2.available_tokens.val ∧ p.2.available_tokens.val ≤ p.2.capacity.val ∧
      p.2.capacity = s.capacity ∧ p.2.nanos_between_tokens = s.nanos_between_tokens ⦄ := by
  unfold TokenBucket.charge TokenBucket.current_time
  rw [hclk]
  simp only [core.time.Duration.as_nanos]
  step*
  split
  · rename_i hge
    have hge' : s.nanos_between_tokens.val ≤ time_elapsed.val := hge
    step*
    split
    · step*
      exact tail s cost _ _ 1#i64 ha0 hac hcost (by simp)
    · step as ⟨ta, hta⟩
      step as ⟨m, hm⟩
      step as ⟨x, hx⟩
      have hta0 : 0 ≤ ta.val := by rw [hta]; exact Int.tdiv_nonneg (by scalar_tac) (by scalar_tac)
      exact tail s cost _ _ ta ha0 hac hcost hta0
  · step*
    exact tail s cost _ _ 0#i64 ha0 hac hcost (by simp)

/-- `offer` does not panic for any cost, negative ones included, and keeps
`0 ≤ available ≤ capacity` (`availableWithinCapacity`) for every clock reading. -/
theorem offer_keeps_state {C : Type} (inst : fraktor_actor_port.clock.Clock C) (s : TokenBucket C)
    (cost : I64) (d : core.time.Duration) (hclk : inst.monotonic s.clock = ok d)
    (hn : 0 < s.nanos_between_tokens.val) (ha0 : 0 ≤ s.available_tokens.val)
    (hac : s.available_tokens.val ≤ s.capacity.val) :
    TokenBucket.offer inst s cost ⦃ p =>
      0 ≤ p.2.available_tokens.val ∧ p.2.available_tokens.val ≤ p.2.capacity.val ∧
      p.2.capacity = s.capacity ∧ p.2.nanos_between_tokens = s.nanos_between_tokens ⦄ := by
  by_cases hcost : 0 ≤ cost.val
  · apply WP.spec_mono (offer_of_charge inst s cost hcost _
      (charge_keeps_state inst s cost d hclk hn ha0 hac hcost))
    rintro q ⟨_, _, h⟩
    exact h
  · rw [offer_negative inst s cost (by scalar_tac)]
    exact WP.spec_ok _ |>.mpr ⟨ha0, hac, rfl, rfl⟩

/-- The tokens available after the arrival, `afterArrival` of `token_bucket.qnt`, for an elapsed
time `e` since the last update. -/
def afterArrival {C : Type} (s : TokenBucket C) (e : Int) : Int :=
  min (s.available_tokens.val + e / s.nanos_between_tokens.val) s.capacity.val

theorem ediv_eq_of_bounds (e n q : Int) (hn : 0 < n) (hlo : q * n ≤ e) (hhi : e < (q + 1) * n) :
    e / n = q := by
  have h1 := Int.ediv_mul_add_emod e n
  have h2 := Int.emod_nonneg e (show n ≠ 0 by scalar_tac)
  have h3 := Int.emod_lt_of_pos e hn
  have hq1 : e / n ≤ q := by
    by_contra h
    have : (q + 1) * n ≤ e / n * n := Int.mul_le_mul_of_nonneg_right (by scalar_tac) (by scalar_tac)
    scalar_tac
  have hq2 : q ≤ e / n := by
    by_contra h
    have : (e / n + 1) * n ≤ q * n := Int.mul_le_mul_of_nonneg_right (by scalar_tac) (by scalar_tac)
    have : (e / n + 1) * n = e / n * n + n := by ring
    scalar_tac
  scalar_tac

/-- Without wrap-around (the caller does not offer before `last_update`, and the elapsed time,
`2 * period`, `cost * period` and `now + cost * period` fit in an `i64`), `charge` takes the step
`offerWith("none", cost)` of `token_bucket.qnt`: with `e = now - last_update` and
`A = afterArrival s e`, it either takes `cost` from `A` and moves `last_update` to the last arrival,
or returns the delay `(cost - A) * period - e % period` and moves `last_update` to the arrival of the
last needed token. -/
theorem charge_step {C : Type} (inst : fraktor_actor_port.clock.Clock C) (s : TokenBucket C)
    (cost now : I64) (hcur : TokenBucket.current_time inst s = ok now)
    (hn : 0 < s.nanos_between_tokens.val) (ha0 : 0 ≤ s.available_tokens.val)
    (hac : s.available_tokens.val ≤ s.capacity.val) (hcost : 0 ≤ cost.val)
    (hE0 : s.last_update.val ≤ now.val) (hE1 : now.val - s.last_update.val ≤ I64.max)
    (h2n : 2 * s.nanos_between_tokens.val ≤ I64.max)
    (hfit : cost.val * s.nanos_between_tokens.val ≤ I64.max)
    (hfit2 : now.val + cost.val * s.nanos_between_tokens.val ≤ I64.max) :
    TokenBucket.charge inst s cost ⦃ p =>
      (cost.val ≤ afterArrival s (now.val - s.last_update.val) ∧
        p.1 = 0#i64 ∧
        p.2.available_tokens.val = afterArrival s (now.val - s.last_update.val) - cost.val ∧
        p.2.last_update.val = s.last_update.val +
          (now.val - s.last_update.val) / s.nanos_between_tokens.val * s.nanos_between_tokens.val) ∨
      (afterArrival s (now.val - s.last_update.val) < cost.val ∧
        p.1.val = (cost.val - afterArrival s (now.val - s.last_update.val)) * s.nanos_between_tokens.val -
          (now.val - s.last_update.val) % s.nanos_between_tokens.val ∧
        p.2.available_tokens.val = 0 ∧
        p.2.last_update.val = s.last_update.val +
          ((now.val - s.last_update.val) / s.nanos_between_tokens.val +
            (cost.val - afterArrival s (now.val - s.last_update.val))) * s.nanos_between_tokens.val) ⦄ := by
  have hmax := I64.max_eq
  have hlo := s.last_update.hmin
  have hhi := now.hmax
  simp only [IScalarTy.numBits] at hlo hhi
  have hq := Int.ediv_mul_add_emod (now.val - s.last_update.val) s.nanos_between_tokens.val
  have hr0 := Int.emod_nonneg (now.val - s.last_update.val) (show s.nanos_between_tokens.val ≠ 0 by scalar_tac)
  have hr1 := Int.emod_lt_of_pos (now.val - s.last_update.val) hn
  have hq0 : 0 ≤ (now.val - s.last_update.val) / s.nanos_between_tokens.val :=
    Int.ediv_nonneg (by scalar_tac) (by scalar_tac)
  unfold afterArrival
  generalize hQ : (now.val - s.last_update.val) / s.nanos_between_tokens.val = Q at hq hq0 ⊢
  generalize hR : (now.val - s.last_update.val) % s.nanos_between_tokens.val = R at hq hr0 hr1 ⊢
  have hQn0 : 0 ≤ Q * s.nanos_between_tokens.val := Int.mul_nonneg hq0 (by scalar_tac)
  have finish : ∀ x ta : I64, ta.val = Q → x.val = s.last_update.val + Q * s.nanos_between_tokens.val →
      (do
        let i1 ← lift (core.num.I64.saturating_add s.available_tokens ta)
        let i2 ← lift (core.cmp.impls.OrdI64.min i1 s.capacity)
        if cost ≤ i2 then do
            let i3 ← i2 - cost
            ok (0#i64, { s with available_tokens := i3, last_update := x })
          else do
            let remaining_cost ← cost - i2
            let time_since_token_arrival ← lift (core.num.I64.wrapping_sub now x)
            let i3 ← lift (core.num.I64.wrapping_mul remaining_cost s.nanos_between_tokens)
            let delay ← lift (core.num.I64.wrapping_sub i3 time_since_token_arrival)
            let i4 ← lift (core.num.I64.wrapping_add now delay)
            ok (delay, { s with available_tokens := 0#i64, last_update := i4 }))
        ⦃ (p : I64 × TokenBucket C) =>
          (cost.val ≤ min (s.available_tokens.val + Q) s.capacity.val ∧
            p.1 = 0#i64 ∧
            p.2.available_tokens.val = min (s.available_tokens.val + Q) s.capacity.val - cost.val ∧
            p.2.last_update.val = s.last_update.val + Q * s.nanos_between_tokens.val) ∨
          (min (s.available_tokens.val + Q) s.capacity.val < cost.val ∧
            p.1.val = (cost.val - min (s.available_tokens.val + Q) s.capacity.val) *
              s.nanos_between_tokens.val - R ∧
            p.2.available_tokens.val = 0 ∧
            p.2.last_update.val = s.last_update.val +
              (Q + (cost.val - min (s.available_tokens.val + Q) s.capacity.val)) *
                s.nanos_between_tokens.val) ⦄ := by
    intro x ta hta hx
    have h := tail_exact s cost now x ta ha0 hac hcost (by scalar_tac) (by scalar_tac) (by scalar_tac) hfit hfit2
    rw [hta, hx] at h
    apply WP.spec_mono h
    rintro p (⟨h1, h2, h3, h4⟩ | ⟨h1, h3, h4, h5⟩)
    · exact Or.inl ⟨h1, h2, h3, h4⟩
    · refine Or.inr ⟨h1, by rw [h3]; scalar_tac, h4, ?_⟩
      rw [h5]; ring
  unfold TokenBucket.charge
  rw [hcur, bind_ok]
  step as ⟨E, hE⟩
  have hEv : E.val = now.val - s.last_update.val := by
    rw [hE, core.num.I64.wrapping_sub_val_eq]; exact bmod_small _ (by scalar_tac) (by scalar_tac)
  split
  · rename_i hge
    have hge' : s.nanos_between_tokens.val ≤ E.val := hge
    step as ⟨t2, ht2⟩
    have ht2v : t2.val = 2 * s.nanos_between_tokens.val := by
      rw [ht2, core.num.I64.wrapping_mul_val_eq]
      have h2 : (2#i64 : I64).val = 2 := by decide
      rw [h2, Int.mul_comm]; exact bmod_small _ (by scalar_tac) (by scalar_tac)
    split
    · rename_i hlt
      have hlt' : E.val < t2.val := hlt
      step as ⟨x, hx⟩
      have hQ1 : Q = 1 := by
        rw [← hQ]; exact ediv_eq_of_bounds _ _ 1 hn (by scalar_tac) (by scalar_tac)
      apply finish x 1#i64 (by rw [hQ1]; rfl)
      rw [hx, core.num.I64.wrapping_add_val_eq, hQ1, bmod_small _ (by scalar_tac) (by scalar_tac)]; ring
    · step as ⟨ta, hta⟩
      step as ⟨m, hm⟩
      step as ⟨x, hx⟩
      have htav : ta.val = Q := by
        rw [hta, Int.tdiv_eq_ediv_of_nonneg (by scalar_tac), hEv, hQ]
      have hmv : m.val = Q * s.nanos_between_tokens.val := by
        rw [hm, core.num.I64.wrapping_mul_val_eq, htav]; exact bmod_small _ (by scalar_tac) (by scalar_tac)
      apply finish x ta htav
      rw [hx, core.num.I64.wrapping_add_val_eq, hmv]; exact bmod_small _ (by scalar_tac) (by scalar_tac)
  · rename_i hlt
    have hlt' : ¬ s.nanos_between_tokens.val ≤ E.val := hlt
    have hQ0 : Q = 0 := by
      rw [← hQ]; exact ediv_eq_of_bounds _ _ 0 hn (by scalar_tac) (by scalar_tac)
    step*

/-- `charge_step` for `offer`: it accepts every cost that is not negative, and its delay and new
state are those of `offerWith("none", cost)`. -/
theorem offer_step {C : Type} (inst : fraktor_actor_port.clock.Clock C) (s : TokenBucket C)
    (cost now : I64) (hcur : TokenBucket.current_time inst s = ok now)
    (hn : 0 < s.nanos_between_tokens.val) (ha0 : 0 ≤ s.available_tokens.val)
    (hac : s.available_tokens.val ≤ s.capacity.val) (hcost : 0 ≤ cost.val)
    (hE0 : s.last_update.val ≤ now.val) (hE1 : now.val - s.last_update.val ≤ I64.max)
    (h2n : 2 * s.nanos_between_tokens.val ≤ I64.max)
    (hfit : cost.val * s.nanos_between_tokens.val ≤ I64.max)
    (hfit2 : now.val + cost.val * s.nanos_between_tokens.val ≤ I64.max) :
    TokenBucket.offer inst s cost ⦃ q => ∃ delay, q.1 = .Ok delay ∧ (
      (cost.val ≤ afterArrival s (now.val - s.last_update.val) ∧
        delay = 0#i64 ∧
        q.2.available_tokens.val = afterArrival s (now.val - s.last_update.val) - cost.val ∧
        q.2.last_update.val = s.last_update.val +
          (now.val - s.last_update.val) / s.nanos_between_tokens.val * s.nanos_between_tokens.val) ∨
      (afterArrival s (now.val - s.last_update.val) < cost.val ∧
        delay.val = (cost.val - afterArrival s (now.val - s.last_update.val)) * s.nanos_between_tokens.val -
          (now.val - s.last_update.val) % s.nanos_between_tokens.val ∧
        q.2.available_tokens.val = 0 ∧
        q.2.last_update.val = s.last_update.val +
          ((now.val - s.last_update.val) / s.nanos_between_tokens.val +
            (cost.val - afterArrival s (now.val - s.last_update.val))) * s.nanos_between_tokens.val)) ⦄ :=
  offer_of_charge inst s cost hcost _
    (charge_step inst s cost now hcur hn ha0 hac hcost hE0 hE1 h2n hfit hfit2)

/-- The invariants `availableWithinCapacity`, `lastUpdateOnGrid`, `delayNonNegative` and
`delayIsEarliest` of `token_bucket.qnt` after one offer without wrap-around, with
`lastRemaining = cost - afterArrival` the cost the arrived tokens do not cover. -/
theorem offer_qnt_invariants {C : Type} (inst : fraktor_actor_port.clock.Clock C) (s : TokenBucket C)
    (cost now : I64) (hcur : TokenBucket.current_time inst s = ok now)
    (hn : 0 < s.nanos_between_tokens.val) (ha0 : 0 ≤ s.available_tokens.val)
    (hac : s.available_tokens.val ≤ s.capacity.val) (hcost : 0 ≤ cost.val)
    (hE0 : s.last_update.val ≤ now.val) (hE1 : now.val - s.last_update.val ≤ I64.max)
    (h2n : 2 * s.nanos_between_tokens.val ≤ I64.max)
    (hfit : cost.val * s.nanos_between_tokens.val ≤ I64.max)
    (hfit2 : now.val + cost.val * s.nanos_between_tokens.val ≤ I64.max) :
    TokenBucket.offer inst s cost ⦃ q => ∃ delay, q.1 = .Ok delay ∧ (
      0 ≤ q.2.available_tokens.val ∧ q.2.available_tokens.val ≤ s.capacity.val ∧
      (∃ k : Int, 0 ≤ k ∧ q.2.last_update.val = s.last_update.val + k * s.nanos_between_tokens.val) ∧
      0 ≤ delay.val ∧
      (delay.val = 0 ∨
        let lastRemaining := cost.val - afterArrival s (now.val - s.last_update.val)
        (lastRemaining - 1) * s.nanos_between_tokens.val < delay.val ∧
          delay.val ≤ lastRemaining * s.nanos_between_tokens.val)) ⦄ := by
  have h := offer_step inst s cost now hcur hn ha0 hac hcost hE0 hE1 h2n hfit hfit2
  apply WP.spec_mono h
  have hr0 := Int.emod_nonneg (now.val - s.last_update.val) (show s.nanos_between_tokens.val ≠ 0 by scalar_tac)
  have hr1 := Int.emod_lt_of_pos (now.val - s.last_update.val) hn
  have hq0 : 0 ≤ (now.val - s.last_update.val) / s.nanos_between_tokens.val :=
    Int.ediv_nonneg (by scalar_tac) (by scalar_tac)
  have hA0 : 0 ≤ afterArrival s (now.val - s.last_update.val) := by
    unfold afterArrival; scalar_tac
  have hA1 : afterArrival s (now.val - s.last_update.val) ≤ s.capacity.val := by
    unfold afterArrival; scalar_tac
  rintro q ⟨delay, hok, (⟨h1, h2, h3, h4⟩ | ⟨h1, h3, h4, h5⟩)⟩
  · exact ⟨delay, hok, by scalar_tac, by scalar_tac, ⟨_, hq0, h4⟩, by simp [h2], Or.inl (by simp [h2])⟩
  · have hk : 0 ≤ (now.val - s.last_update.val) / s.nanos_between_tokens.val +
        (cost.val - afterArrival s (now.val - s.last_update.val)) := by scalar_tac
    have hsub : (cost.val - afterArrival s (now.val - s.last_update.val) - 1) * s.nanos_between_tokens.val =
        (cost.val - afterArrival s (now.val - s.last_update.val)) * s.nanos_between_tokens.val -
          s.nanos_between_tokens.val := by ring
    have hpos : s.nanos_between_tokens.val ≤
        (cost.val - afterArrival s (now.val - s.last_update.val)) * s.nanos_between_tokens.val := by
      have := Int.mul_le_mul_of_nonneg_right
        (show 1 ≤ cost.val - afterArrival s (now.val - s.last_update.val) by scalar_tac)
        (show 0 ≤ s.nanos_between_tokens.val by scalar_tac)
      simpa using this
    refine ⟨delay, hok, by scalar_tac, by scalar_tac, ⟨_, hk, h5⟩, by scalar_tac, Or.inr ⟨?_, by scalar_tac⟩⟩
    show _ < _
    rw [hsub]; scalar_tac
