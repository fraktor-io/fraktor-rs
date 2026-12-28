/- The relative limit of a round (`LeastShardAllocationStrategy.scala:63-64`), for every `Double` and every number of
shards, and the whole round of `LeastShardAllocationStrategy`. -/
import ClusterShardingDomain.AllocationProofs

namespace ClusterShardingDomain.Proofs

open Aeneas Aeneas.Std Result fraktor_cluster_sharding_kernel_domain ClusterShardingDomain.Spec
open allocation.rebalance_member allocation.region_entry allocation.version_order allocation.rebalance_round
open allocation.relative_limit allocation.least_shard_allocation_strategy

/-- `lower` is the significand of `exact` for the spacing `2 ^ e`, and `rounded` its nearer neighbour on this grid. -/
def OnGrid (exact rounded lower e : Nat) : Prop :=
  lower < 2 ^ 53 ∧ (e = 0 ∨ 2 ^ 52 ≤ lower) ∧ ∃ rest, exact = lower * 2 ^ e + rest ∧ rest < 2 ^ e ∧
    ((rounded = lower * 2 ^ e ∧ (2 * rest < 2 ^ e ∨ (2 * rest = 2 ^ e ∧ lower % 2 = 0))) ∨
      (rounded = (lower + 1) * 2 ^ e ∧ (2 ^ e < 2 * rest ∨ (2 * rest = 2 ^ e ∧ lower % 2 = 1))))

/-- No number of the format lies between two neighbours of the grid. -/
theorem no_number_between (lower e other : Nat) (hl : 2 ^ 52 ≤ lower) (ho : Representable other) :
    other ≤ lower * 2 ^ e ∨ (lower + 1) * 2 ^ e ≤ other := by
  obtain ⟨m, t, hm, rfl⟩ := ho
  by_cases h : e ≤ t
  · obtain ⟨d, rfl⟩ := Nat.exists_eq_add_of_le h
    rw [show m * 2 ^ (e + d) = m * 2 ^ d * 2 ^ e by rw [Nat.pow_add]; ring]
    by_cases hw : m * 2 ^ d ≤ lower
    · exact .inl (Nat.mul_le_mul_right _ hw)
    · exact .inr (Nat.mul_le_mul_right _ (Nat.lt_of_not_le hw))
  · obtain ⟨d, rfl⟩ := Nat.exists_eq_add_of_lt (Nat.lt_of_not_le h)
    left
    calc m * 2 ^ t ≤ 2 ^ 53 * 2 ^ t := Nat.mul_le_mul_right _ (Nat.le_of_lt hm)
      _ = 2 ^ 52 * 2 ^ (t + 1) := by rw [Nat.pow_succ 2 t]; ring
      _ ≤ 2 ^ 52 * 2 ^ (t + d + 1) := Nat.mul_le_mul_left _ (Nat.pow_le_pow_right (by decide) (by scalar_tac))
      _ ≤ lower * 2 ^ (t + d + 1) := Nat.mul_le_mul_right _ hl

theorem next_representable (lower e : Nat) (h : lower < 2 ^ 53) : Representable ((lower + 1) * 2 ^ e) := by
  by_cases hs : lower + 1 < 2 ^ 53
  · exact ⟨lower + 1, e, hs, rfl⟩
  · have : lower + 1 = 2 ^ 53 := Nat.le_antisymm h (Nat.le_of_not_lt hs)
    exact ⟨2 ^ 52, e + 1, by decide, by rw [this, Nat.pow_succ 2 e]; ring⟩

theorem next_even (lower e : Nat) (hl : 2 ^ 52 ≤ lower) (h : lower < 2 ^ 53) (odd : lower % 2 = 1) :
    EvenSignificand ((lower + 1) * 2 ^ e) := by
  by_cases hs : lower + 1 < 2 ^ 53
  · exact ⟨lower + 1, e, Nat.le_succ_of_le hl, hs, by rw [Nat.add_mod, odd], rfl⟩
  · have : lower + 1 = 2 ^ 53 := Nat.le_antisymm h (Nat.le_of_not_lt hs)
    exact ⟨2 ^ 52, e + 1, Nat.le_refl _, by decide, by decide, by rw [this, Nat.pow_succ 2 e]; ring⟩

/-- The nearer neighbour on the grid is the product of IEEE 754. -/
theorem grid_rounds (exact rounded lower e : Nat) (h : OnGrid exact rounded lower e) : RoundsTo exact rounded := by
  obtain ⟨hl, hg, rest, rfl, hr, hc⟩ := h
  rcases hg with rfl | hg
  · have h0 : rest = 0 := by simpa using hr
    subst h0
    have he : rounded = lower * 2 ^ 0 := by
      rcases hc with ⟨h, -⟩ | ⟨-, h⟩
      · exact h
      · simp at h
    subst he
    refine ⟨⟨lower, 0, hl, rfl⟩, fun other _ => by simp [distance], fun other _ hd => .inl ?_⟩
    simp only [distance] at hd
    scalar_tac
  have step : (lower + 1) * 2 ^ e = lower * 2 ^ e + 2 ^ e := by ring
  have between := fun other ho => no_number_between lower e other hg ho
  simp only [step] at between hc
  rcases hc with ⟨rfl, hc⟩ | ⟨rfl, hc⟩
  · refine ⟨⟨lower, e, hl, rfl⟩, fun other ho => ?_, fun other ho hd => ?_⟩
    · have := between other ho
      simp only [distance]
      generalize lower * 2 ^ e = low at *
      generalize 2 ^ e = unit at *
      scalar_tac
    · rcases hc with hc | ⟨-, even⟩
      · left
        have := between other ho
        simp only [distance] at hd
        generalize lower * 2 ^ e = low at *
        generalize 2 ^ e = unit at *
        scalar_tac
      · exact .inr ⟨lower, e, hg, hl, even, rfl⟩
  · refine ⟨step ▸ next_representable lower e hl, fun other ho => ?_, fun other ho hd => ?_⟩
    · have := between other ho
      simp only [distance]
      generalize lower * 2 ^ e = low at *
      generalize 2 ^ e = unit at *
      scalar_tac
    · rcases hc with hc | ⟨-, odd⟩
      · left
        have := between other ho
        simp only [distance] at hd
        generalize lower * 2 ^ e = low at *
        generalize 2 ^ e = unit at *
        scalar_tac
      · exact .inr (step ▸ next_even lower e hg hl odd)

/-- The grid of a number that is `2 ^ k` times as large. -/
theorem grid_scales (exact rounded lower e k : Nat) (h : OnGrid exact rounded lower e) :
    OnGrid (exact * 2 ^ k) (rounded * 2 ^ k) lower (e + k) ∨
      (exact < 2 ^ 53 ∧ rounded = exact) := by
  obtain ⟨hl, hg, rest, rfl, hr, hc⟩ := h
  rcases hg with rfl | hg
  · right
    have h0 : rest = 0 := by simpa using hr
    subst h0
    refine ⟨by simpa using hl, ?_⟩
    rcases hc with ⟨h, -⟩ | ⟨-, h⟩
    · simpa using h
    · simp at h
  left
  have hk : 0 < 2 ^ k := Nat.two_pow_pos k
  refine ⟨hl, .inr hg, rest * 2 ^ k, by rw [Nat.pow_add]; ring, by
    rw [Nat.pow_add]; exact (Nat.mul_lt_mul_right hk).mpr hr, ?_⟩
  have scale : 2 * (rest * 2 ^ k) = 2 * rest * 2 ^ k := by ring
  rw [Nat.pow_add, scale]
  rcases hc with ⟨rfl, hc⟩ | ⟨rfl, hc⟩
  · refine .inl ⟨by ring, hc.imp (Nat.mul_lt_mul_right hk).mpr fun ⟨h, p⟩ => ⟨by rw [h], p⟩⟩
  · refine .inr ⟨by ring, hc.imp (Nat.mul_lt_mul_right hk).mpr fun ⟨h, p⟩ => ⟨by rw [h], p⟩⟩

theorem scaled_rounds (exact rounded lower e k : Nat) (h : OnGrid exact rounded lower e) :
    RoundsTo (exact * 2 ^ k) (rounded * 2 ^ k) := by
  rcases grid_scales exact rounded lower e k h with h | ⟨h, rfl⟩
  · exact grid_rounds _ _ _ _ h
  · refine ⟨⟨rounded, k, h, rfl⟩, fun other _ => by simp [distance], fun other _ hd => .inl ?_⟩
    simp only [distance] at hd
    generalize rounded * 2 ^ k = r at *
    scalar_tac

theorem round_loop_refines (product spacing : U128) (e : Nat) (hs : spacing.val = 2 ^ e)
    (hlow : e = 0 ∨ 2 ^ 52 * 2 ^ e ≤ product.val) :
    ∃ r e', round_loop product spacing = ok r ∧ r.val = 2 ^ e' ∧ product.val < 2 ^ 53 * 2 ^ e' ∧
      (e' = 0 ∨ 2 ^ 52 * 2 ^ e' ≤ product.val) := by
  have hpos : 0 < 2 ^ e := Nat.two_pow_pos e
  rw [round_loop]
  obtain ⟨q, hq, hqv⟩ := of_spec (U128.div_spec product (y := spacing) (by rw [hs]; exact hpos.ne'))
  simp only [hq, bind_ok]
  have hP : PRECISION.val = 2 ^ 53 := by simp [PRECISION]
  by_cases hc : q ≥ PRECISION
  · have hge : 2 ^ 53 * 2 ^ e ≤ product.val := by
      have : 2 ^ 53 ≤ product.val / 2 ^ e := by rw [← hs, ← hqv, ← hP]; scalar_tac
      exact (Nat.le_div_iff_mul_le hpos).mp this
    have hb : product.val < 2 ^ 128 := by scalar_tac
    have he : e < 75 := by
      by_contra hn
      have := Nat.pow_le_pow_right (n := 2) (by decide) (Nat.le_of_not_lt hn)
      have := Nat.le_trans (Nat.mul_le_mul_left (2 ^ 53) this) hge
      exact absurd (Nat.lt_of_le_of_lt this hb) (by decide)
    have hfit : 2 ^ e ≤ 2 ^ 75 := Nat.pow_le_pow_right (by decide) (Nat.le_of_lt he)
    obtain ⟨s, hsm, hsv⟩ := of_spec (U128.mul_spec (x := spacing) (y := 2#u128) (by
      rw [hs]; exact Nat.le_trans (Nat.mul_le_mul_right 2 hfit) (by simp [U128.max, U128.numBits])))
    obtain ⟨r, e', hr, h⟩ := round_loop_refines product s (e + 1) (by simp [hsv, hs, Nat.pow_succ]) (.inr (by
      rw [Nat.pow_succ]; exact Nat.le_trans (Nat.le_of_eq (by ring)) hge))
    exact ⟨r, e', by simp only [hc, ↓reduceIte, hsm, bind_ok, hr], h⟩
  · refine ⟨spacing, e, by simp only [hc, ↓reduceIte], hs, ?_, hlow⟩
    have : product.val / 2 ^ e < 2 ^ 53 := by rw [← hs, ← hqv, ← hP]; scalar_tac
    exact (Nat.div_lt_iff_lt_mul hpos).mp this
termination_by 128 - e
decreasing_by scalar_tac

/-- The product of a significand and a number of shards lands on the nearer neighbour of the grid. -/
theorem round_refines (product : U128) (hb : product.val < 2 ^ 117) :
    ∃ r lower e, round product = ok r ∧ OnGrid product.val r.val lower e := by
  obtain ⟨spacing, e, hl, hs, hlt, hge⟩ := round_loop_refines product 1#u128 0 (by simp) (.inl rfl)
  have hpos : 0 < 2 ^ e := Nat.two_pow_pos e
  have hz : spacing.val ≠ 0 := by rw [hs]; exact hpos.ne'
  obtain ⟨lower, hq, hqv⟩ := of_spec (U128.div_spec product (y := spacing) hz)
  obtain ⟨rest, hr, hrv⟩ := of_spec (U128.rem_spec product (y := spacing) hz)
  rw [hs] at hqv hrv
  have hrl : rest.val < 2 ^ e := hrv ▸ Nat.mod_lt _ hpos
  obtain ⟨other, ho, hov, -⟩ := of_spec (U128.sub_spec (x := spacing) (y := rest) (by rw [hs]; exact Nat.le_of_lt hrl))
  obtain ⟨bit, hbit, hbv⟩ := of_spec (U128.rem_spec lower (y := 2#u128) (by simp))
  have hsplit : product.val = lower.val * 2 ^ e + rest.val := by
    rw [hqv, hrv, Nat.mul_comm]; exact (Nat.div_add_mod _ _).symm
  have hlo : lower.val < 2 ^ 53 := by rw [hqv]; exact (Nat.div_lt_iff_lt_mul hpos).mpr hlt
  have hlow : e = 0 ∨ 2 ^ 52 ≤ lower.val := hge.imp_right fun h => by
    rw [hqv]; exact (Nat.le_div_iff_mul_le hpos).mpr h
  have hle : 2 ^ e ≤ 2 ^ 117 := by
    rcases hge with rfl | h
    · decide
    · exact Nat.le_trans (Nat.le_mul_of_pos_left _ (by decide)) (Nat.le_trans h (Nat.le_of_lt hb))
  have hup : (lower.val + 1) * 2 ^ e ≤ 2 ^ 118 := by
    have : lower.val * 2 ^ e ≤ 2 ^ 117 := Nat.le_trans (Nat.le.intro hsplit.symm) (Nat.le_of_lt hb)
    rw [Nat.add_mul, Nat.one_mul]
    exact Nat.le_trans (Nat.add_le_add this hle) (by decide)
  have hmax : 2 ^ 118 ≤ U128.max := by simp [U128.max, U128.numBits]
  obtain ⟨down, hd, hdv⟩ := of_spec (U128.mul_spec (x := lower) (y := spacing) (by
    rw [hs]; exact Nat.le_trans (Nat.mul_le_mul_right _ (Nat.le_succ _)) (Nat.le_trans hup hmax)))
  obtain ⟨next, hn, hnv⟩ := of_spec (U128.add_spec (x := lower) (y := 1#u128) (by
    exact Nat.le_trans hlo (by simp [U128.max, U128.numBits])))
  have hnv' : next.val = lower.val + 1 := by simpa using hnv
  obtain ⟨up, hu, huv⟩ := of_spec (U128.mul_spec (x := next) (y := spacing) (by
    rw [hs, hnv']; exact Nat.le_trans hup hmax))
  rw [hs] at hdv huv
  rw [hnv'] at huv
  have hbv' : bit.val = lower.val % 2 := by simpa using hbv
  unfold round
  simp only [hl, hq, hr, ho, bind_ok]
  have hsum : rest.val + other.val = 2 ^ e := by rw [hov, hs]; exact Nat.add_sub_of_le (Nat.le_of_lt hrl)
  have hlt' : rest > other ↔ other.val < rest.val := Iff.rfl
  have heq : rest = other ↔ rest.val = other.val := UScalar.eq_equiv _ _
  have hodd : bit = 1#u128 ↔ lower.val % 2 = 1 := by rw [UScalar.eq_equiv, hbv']; simp
  by_cases h1 : rest > other
  · refine ⟨up, lower.val, e, by rw [ite_eq_left h1, hn, bind_ok, hu], hlo, hlow, rest.val, hsplit, hrl,
      .inr ⟨huv, .inl ?_⟩⟩
    rw [← hsum, Nat.two_mul]
    exact Nat.add_lt_add_left (hlt'.mp h1) _
  by_cases h2 : rest = other
  · have half : 2 * rest.val = 2 ^ e := by rw [← hsum, ← heq.mp h2, Nat.two_mul]
    by_cases h3 : bit = 1#u128
    · exact ⟨up, lower.val, e, by rw [ite_eq_right h1, ite_eq_left h2, hbit, bind_ok, ite_eq_left h3, hn, bind_ok, hu], hlo, hlow,
        rest.val, hsplit, hrl, .inr ⟨huv, .inr ⟨half, hodd.mp h3⟩⟩⟩
    · exact ⟨down, lower.val, e, by rw [ite_eq_right h1, ite_eq_left h2, hbit, bind_ok, ite_eq_right h3, hd], hlo, hlow,
        rest.val, hsplit, hrl, .inl ⟨hdv, .inr ⟨half, (Nat.mod_two_eq_zero_or_one _).resolve_right (h3 ∘ hodd.mpr)⟩⟩⟩
  · refine ⟨down, lower.val, e, by rw [ite_eq_right h1, ite_eq_right h2, hd], hlo, hlow, rest.val, hsplit, hrl,
      .inl ⟨hdv, .inl ?_⟩⟩
    rw [← hsum, Nat.two_mul]
    exact Nat.add_lt_add_left (Nat.lt_of_le_of_ne (Nat.le_of_not_lt (h1 ∘ hlt'.mpr)) (h2 ∘ heq.mpr)) _

theorem usize_max_lt : Usize.max < 2 ^ 64 := by
  rcases Usize.bounds_eq with h | h <;> rw [h] <;> simp [U32.max, U64.max, U32.numBits, U64.numBits]

/-- The whole part of a number of units, up to the largest `usize`. -/
theorem whole_part_refines (number : U128) (exponent : U64) (h1 : 1 ≤ exponent.val) :
    ∃ n, whole_part number exponent = ok n ∧
      n.val = min (number.val * 2 ^ (exponent.val - 1) / 2 ^ 1074) Usize.max := by
  have hU : UNIT.val = 1075 := by simp [UNIT]
  have hmax := usize_max_lt
  have hlargest : (UScalar.cast .U128 core.num.Usize.MAX).val = Usize.max := by
    rw [UScalar.cast_val_mod_pow_of_inBounds_eq]
    · simp
    · exact Nat.lt_trans (by simpa using hmax) (by simp)
  have hsize : Usize.max < 2 ^ UScalarTy.Usize.numBits := by scalar_tac
  have hMAX : core.num.Usize.MAX.val = Usize.max := by simp
  have cast_small : ∀ x : U128, x.val ≤ Usize.max → (UScalar.cast .Usize x).val = x.val := fun x hx =>
    UScalar.cast_val_mod_pow_of_inBounds_eq _ _ (Nat.lt_of_le_of_lt hx hsize)
  unfold whole_part
  simp only [lift, bind_ok]
  generalize hL : UScalar.cast .U128 core.num.Usize.MAX = largest at hlargest ⊢
  by_cases hc : exponent < UNIT
  · obtain ⟨down, hd, hdv, -⟩ := of_spec (U64.sub_spec (x := UNIT) (y := exponent) (by scalar_tac))
    have hsum : 1074 = exponent.val - 1 + down.val := by scalar_tac
    have hval : number.val * 2 ^ (exponent.val - 1) / 2 ^ 1074 = number.val / 2 ^ down.val := by
      rw [show (2 : Nat) ^ 1074 = 2 ^ down.val * 2 ^ (exponent.val - 1) by rw [← Nat.pow_add, Nat.add_comm, ← hsum]]
      exact Nat.mul_div_mul_right _ _ (Nat.two_pow_pos _)
    rw [hval]
    clear hval
    simp only [hc, ↓reduceIte, hd, bind_ok]
    by_cases h128 : down ≥ 128#u64
    · refine ⟨0#usize, by simp only [h128, ↓reduceIte], ?_⟩
      have hn : number.val < 2 ^ 128 := by simpa using number.hBounds
      have : 2 ^ 128 ≤ 2 ^ down.val := Nat.pow_le_pow_right (by decide) h128
      rw [Nat.div_eq_of_lt (Nat.lt_of_lt_of_le hn this)]
      simp
    · obtain ⟨whole, hw, hwv, -⟩ := of_spec (U128.ShiftRight_spec number down (Nat.lt_of_not_le h128))
      rw [Nat.shiftRight_eq_div_pow] at hwv
      rw [← hwv]
      by_cases hl : whole > largest
      · refine ⟨core.num.Usize.MAX, by simp only [h128, ↓reduceIte, hw, bind_ok, hl], ?_⟩
        rw [hMAX, Nat.min_eq_right]
        rw [← hlargest]; scalar_tac
      · have hle : whole.val ≤ Usize.max := by rw [← hlargest]; scalar_tac
        exact ⟨UScalar.cast .Usize whole, by simp only [h128, ↓reduceIte, hw, bind_ok, hl], by
          rw [cast_small _ hle, Nat.min_eq_left hle]⟩
  · obtain ⟨up, hu, huv, -⟩ := of_spec (U64.sub_spec (x := exponent) (y := UNIT) (by scalar_tac))
    have hsum : exponent.val - 1 = up.val + 1074 := by scalar_tac
    have hval : number.val * 2 ^ (exponent.val - 1) / 2 ^ 1074 = number.val * 2 ^ up.val := by
      obtain ⟨units, hunits⟩ : ∃ units, units = 1074 := ⟨_, rfl⟩
      rw [hsum, ← hunits, Nat.pow_add, ← Nat.mul_assoc]
      exact Nat.mul_div_cancel _ (Nat.two_pow_pos units)
    rw [hval]
    clear hval
    simp only [hc, ↓reduceIte, hu, bind_ok]
    by_cases h64 : up ≥ 64#u64
    · by_cases h0 : number > 0#u128
      · refine ⟨core.num.Usize.MAX, by simp only [h64, ↓reduceIte, h0], ?_⟩
        have hp : 2 ^ 64 ≤ 2 ^ up.val := Nat.pow_le_pow_right (by decide) (by scalar_tac)
        have hn : 0 < number.val := by scalar_tac
        rw [hMAX, Nat.min_eq_right]
        exact Nat.le_trans (Nat.le_of_lt hmax) (Nat.le_trans hp (Nat.le_mul_of_pos_left _ hn))
      · have hn : number.val = 0 := by scalar_tac
        exact ⟨0#usize, by simp only [h64, ↓reduceIte, h0], by simp [hn]⟩
    · obtain ⟨room, hr, hrv, -⟩ := of_spec (U128.ShiftRight_spec largest up (by scalar_tac))
      rw [Nat.shiftRight_eq_div_pow, hlargest] at hrv
      have hpos : 0 < 2 ^ up.val := Nat.two_pow_pos _
      by_cases hl : number > room
      · refine ⟨core.num.Usize.MAX, by simp only [h64, ↓reduceIte, hr, bind_ok, hl], ?_⟩
        have : Usize.max / 2 ^ up.val < number.val := by rw [← hrv]; scalar_tac
        rw [hMAX, Nat.min_eq_right (Nat.le_of_lt ((Nat.div_lt_iff_lt_mul hpos).mp this))]
      · have hle : number.val * 2 ^ up.val ≤ Usize.max :=
          (Nat.le_div_iff_mul_le hpos).mp (by rw [← hrv]; scalar_tac)
        obtain ⟨w, hw, hwv, -⟩ := of_spec (U128.ShiftLeft_spec number up (by scalar_tac))
        have hwv' : w.val = number.val * 2 ^ up.val := by
          rw [hwv, Nat.shiftLeft_eq, Nat.mod_eq_of_lt]
          exact Nat.lt_of_le_of_lt hle (Nat.lt_trans hmax (by simp [U128.size, U128.numBits]))
        exact ⟨UScalar.cast .Usize w, by simp only [h64, ↓reduceIte, hr, bind_ok, hl, hw], by
          rw [cast_small _ (hwv' ▸ hle), hwv', Nat.min_eq_left hle]⟩

/-- A finite product, from its significand and its exponent to the whole part. -/
theorem finite_share (significand : U128) (shards : Usize) (exponent : U64) (h1 : 1 ≤ exponent.val)
    (hs : significand.val < 2 ^ 53) :
    ∃ product rounded n units, significand * UScalar.cast .U128 shards = ok product ∧ round product = ok rounded ∧
      whole_part rounded exponent = ok n ∧
      RoundsTo (significand.val * 2 ^ (exponent.val - 1) * shards.val) units ∧
      n.val = min (units / 2 ^ 1074) Usize.max := by
  have hn : shards.val < 2 ^ 64 := Nat.lt_of_le_of_lt (by scalar_tac) usize_max_lt
  have hcast : (UScalar.cast .U128 shards).val = shards.val :=
    UScalar.cast_val_mod_pow_of_inBounds_eq _ _ (Nat.lt_trans hn (by simp))
  have hprod : significand.val * shards.val < 2 ^ 117 :=
    Nat.lt_of_lt_of_eq (Nat.mul_lt_mul'' hs hn) (by decide)
  obtain ⟨product, hp, hpv⟩ := of_spec (U128.mul_spec (x := significand) (y := UScalar.cast .U128 shards) (by
    rw [hcast]; exact Nat.le_trans (Nat.le_of_lt hprod) (by simp [U128.max, U128.numBits])))
  rw [hcast] at hpv
  obtain ⟨rounded, lower, e, hr, hg⟩ := round_refines product (hpv ▸ hprod)
  obtain ⟨n, hw, hnv⟩ := whole_part_refines rounded exponent h1
  refine ⟨product, rounded, n, _, hp, hr, hw, ?_, hnv⟩
  have := scaled_rounds _ _ _ _ (exponent.val - 1) hg
  rwa [hpv, Nat.mul_right_comm] at this

/-- The share of a relative limit is `(relativeLimit * numberOfShards).toInt` with 0 for a negative number, for all
64 bits of the limit and every number of shards. `product` does not depend on the largest number of the type, so the
statement holds for the `Int` of Pekko as well, up to that number (`LeastShardAllocationStrategy.scala:64`). -/
theorem share_refines (relative : RelativeLimit) (shards : Usize) :
    ∃ n, RelativeLimit.share_of relative shards = ok n ∧ ∀ largest ≤ Usize.max, ∃ share,
      Share largest (Double.ofBits relative.bits.val) shards.val share ∧ min n.val largest = share.toNat := by
  have hS : SIGN.val = 2 ^ 63 := by simp [SIGN]
  have hH : HIDDEN.val = 2 ^ 52 := by simp [HIDDEN]
  have hbits : relative.bits.val < 2 ^ 64 := by scalar_tac
  obtain ⟨magnitude, hm, hmv⟩ := of_spec (U64.rem_spec relative.bits (y := SIGN) (by rw [hS]; decide))
  obtain ⟨exponent, he, hev⟩ := of_spec (U64.div_spec magnitude (y := HIDDEN) (by rw [hH]; decide))
  obtain ⟨fraction, hf, hfv⟩ := of_spec (U64.rem_spec magnitude (y := HIDDEN) (by rw [hH]; decide))
  rw [hS] at hmv
  rw [hH, hmv] at hev hfv
  have hexp : relative.bits.val / 2 ^ 52 % 2 ^ 11 = exponent.val := by
    rw [hev, show (2 : Nat) ^ 63 = 2 ^ 52 * 2 ^ 11 by decide, Nat.mod_mul_right_div_self]
  have hfrac : relative.bits.val % 2 ^ 52 = fraction.val := by
    rw [hfv, show (2 : Nat) ^ 63 = 2 ^ 52 * 2 ^ 11 by decide, Nat.mod_mul_right_mod]
  have hfl : fraction.val < 2 ^ 52 := hfrac ▸ Nat.mod_lt _ (by decide)
  have hneg : (relative.bits.val / 2 ^ 63 % 2 = 1) ↔ relative.bits ≥ SIGN := by
    have : relative.bits ≥ SIGN ↔ 2 ^ 63 ≤ relative.bits.val := by rw [← hS]; exact Iff.rfl
    rw [this]
    generalize relative.bits.val = b at hbits ⊢
    constructor <;> intro h <;> scalar_tac
  unfold RelativeLimit.share_of Double.ofBits
  simp only [hm, he, hf, bind_ok, lift, hexp, hfrac]
  by_cases hsp : exponent = SPECIAL
  · have hsv : exponent.val = 2047 := by rw [hsp]; simp [SPECIAL]
    simp only [hsp, ↓reduceIte]
    rw [← hsp]
    simp only [hsv, ↓reduceIte]
    have hinf : relative.bits = INFINITY ↔ fraction.val = 0 ∧ ¬ relative.bits ≥ SIGN := by
      have hI : INFINITY.val = 2047 * 2 ^ 52 := by simp [INFINITY]
      have : relative.bits = INFINITY ↔ relative.bits.val = 2047 * 2 ^ 52 := by
        rw [← hI]; constructor
        · intro h; rw [h]
        · intro h; scalar_tac
      rw [this, ← hneg]
      rw [hsv] at hexp
      rw [← hfrac]
      generalize relative.bits.val = b at hbits hexp ⊢
      constructor
      · intro h; subst h; decide
      · intro h; scalar_tac
    by_cases hi : relative.bits = INFINITY
    · obtain ⟨h0, hp⟩ := hinf.mp hi
      have hnn : decide (relative.bits.val / 2 ^ 63 % 2 = 1) = false := decide_eq_false (fun h => hp (hneg.mp h))
      simp only [h0, ↓reduceIte, hnn]
      by_cases hz : shards > 0#usize
      · refine ⟨core.num.Usize.MAX, by simp only [hi, ↓reduceIte, hz], fun largest hl => ⟨largest, ?_, ?_⟩⟩
        · have : shards.val ≠ 0 := by scalar_tac
          simp [Share, this]
        · simp only [Int.toNat_natCast]
          rw [show core.num.Usize.MAX.val = Usize.max by simp]
          exact Nat.min_eq_right hl
      · refine ⟨0#usize, by simp only [hi, ↓reduceIte, hz], fun largest _ => ⟨0, ?_, by simp⟩⟩
        have : shards.val = 0 := by scalar_tac
        simp [Share, this]
    · refine ⟨0#usize, by simp only [hi, ↓reduceIte], fun largest _ => ?_⟩
      by_cases h0 : fraction.val = 0
      · have hn : relative.bits ≥ SIGN := by by_contra h; exact hi (hinf.mpr ⟨h0, h⟩)
        simp only [h0, ↓reduceIte, decide_eq_true (hneg.mpr hn)]
        refine ⟨_, rfl, ?_⟩
        split
        · simp
        · simp
      · simp only [h0, ↓reduceIte]
        exact ⟨0, rfl, by simp⟩
  have hsv : exponent.val ≠ 2047 := fun h => hsp (by
    have : SPECIAL.val = 2047 := by simp [SPECIAL]
    scalar_tac)
  simp only [hsp, hsv, ↓reduceIte]
  have finish : ∀ (n : Usize) (units exact : Nat), RoundsTo (exact * shards.val) units →
      n.val = min (units / 2 ^ 1074) Usize.max →
      ∀ largest ≤ Usize.max, ∃ share,
        Share largest (.finite (decide (relative.bits.val / 2 ^ 63 % 2 = 1)) exact) shards.val share ∧
          min (if relative.bits ≥ SIGN then 0 else n.val) largest = share.toNat := by
    intro n units exact hr hn largest hl
    refine ⟨_, ⟨units, hr, rfl⟩, ?_⟩
    by_cases hs : relative.bits ≥ SIGN
    · simp only [hs, ↓reduceIte, decide_eq_true (hneg.mpr hs), Nat.zero_min]
      exact (Int.toNat_of_nonpos (Int.neg_nonpos_of_nonneg (Int.natCast_nonneg _))).symm
    · have hnn : decide (relative.bits.val / 2 ^ 63 % 2 = 1) = false := decide_eq_false (fun h => hs (hneg.mp h))
      simp only [hs, ↓reduceIte, hnn, Bool.false_eq_true, Int.toNat_natCast]
      rw [hn, Nat.min_assoc, Nat.min_eq_right hl]
  have hz0 : (0#usize).val = 0 := by simp
  by_cases h0 : exponent = 0#u64
  · have h0v : exponent.val = 0 := by rw [h0]; rfl
    obtain ⟨product, rounded, n, units, hp, hr, hw, hu, hn⟩ := finite_share (UScalar.cast .U128 fraction) shards 1#u64
      (by simp) (by rw [U64.cast_U128_val_eq]; exact Nat.lt_trans hfl (by decide))
    have := finish n units _ (by simpa using hu) hn
    simp only [h0v, ↓reduceIte]
    by_cases hs : relative.bits ≥ SIGN
    · exact ⟨0#usize, by simp only [hs, ↓reduceIte], by simpa only [hs, ↓reduceIte, hz0] using this⟩
    · exact ⟨n, by simp only [hs, h0, ↓reduceIte, hp, hr, bind_ok, hw], by simpa only [hs, ↓reduceIte] using this⟩
  · have h0v : exponent.val ≠ 0 := fun h => h0 ((UScalar.eq_equiv _ _).mpr h)
    obtain ⟨sig, hsg, hsgv⟩ := of_spec (U64.add_spec (x := HIDDEN) (y := fraction) (by
      rw [hH]; exact Nat.le_trans (Nat.le_of_lt (Nat.add_lt_add_left hfl _)) (by simp [U64.max, U64.numBits])))
    rw [hH] at hsgv
    obtain ⟨product, rounded, n, units, hp, hr, hw, hu, hn⟩ := finite_share (UScalar.cast .U128 sig) shards exponent
      (Nat.pos_of_ne_zero h0v) (by
        rw [U64.cast_U128_val_eq, hsgv]
        exact Nat.lt_of_lt_of_eq (Nat.add_lt_add_left hfl _) (by decide))
    rw [U64.cast_U128_val_eq, hsgv] at hu
    have := finish n units _ hu hn
    simp only [h0v, ↓reduceIte]
    by_cases hs : relative.bits ≥ SIGN
    · exact ⟨0#usize, by simp only [hs, ↓reduceIte], by simpa only [hs, ↓reduceIte, hz0] using this⟩
    · exact ⟨n, by simp only [hs, h0, ↓reduceIte, hsg, hp, hr, bind_ok, hw], by
        simpa only [hs, ↓reduceIte] using this⟩

section round

variable {R V L S : Type} {versions : VersionOrder V} {slices : core.convert.AsRef L (Slice S)}
  {order : V → V → Ordering} {view : L → Slice S} {clone : core.clone.Clone S}

theorem min_of_sums (a b c m : Nat) : min (min (a + b) m + c) m = min (a + (b + c)) m := by scalar_tac

/-- `numberOfShards` (`LeastShardAllocationStrategy.scala:113`), up to the largest `usize`. -/
theorem count_shards_loop_refines (hs : ∀ l, slices.as_ref l = ok (view l)) (entries : Slice (RegionEntry R V L))
    (count i : Usize) : ∃ r, RegionEntry.count_shards_loop slices entries count i = ok r ∧
      r.val = min (count.val + ((entries.val.drop i.val).map fun e => (view e.shards).val.length).sum) Usize.max := by
  rw [RegionEntry.count_shards_loop]
  by_cases hc : i < Slice.len entries
  · have hi : i.val < entries.val.length := by scalar_tac
    obtain ⟨j, hj, hjv⟩ := add_one (i := i) (by scalar_tac)
    obtain ⟨r, hr, hrv⟩ := count_shards_loop_refines hs entries
      (core.num.Usize.saturating_add count (Slice.len (view entries.val[i.val].shards))) j
    refine ⟨r, by simp [hc, index_at entries i hi, RegionEntry.impl.shards, hs, lift, hj, hr], ?_⟩
    have hsat : (core.num.Usize.saturating_add count (Slice.len (view entries.val[i.val].shards))).val =
        min (count.val + (view entries.val[i.val].shards).val.length) Usize.max := saturating_add_val _ _
    rw [hrv, hsat, hjv, drop_cons _ _ hi, List.map_cons, List.sum_cons]
    exact min_of_sums _ _ _ _
  · have hi : ¬ i.val < entries.val.length := by scalar_tac
    refine ⟨count, by simp [hc], ?_⟩
    rw [List.drop_eq_nil_of_le (Nat.le_of_not_lt hi)]
    simp only [List.map_nil, List.sum_nil, Nat.add_zero]
    scalar_tac
termination_by entries.val.length - i.val
decreasing_by scalar_tac

/-- A round of `LeastShardAllocationStrategy` is a `RebalanceRound` whose limit is
`max(1, min((relativeLimit * numberOfShards).toInt, absoluteLimit))` for every relative limit, in every number type
that holds `absoluteLimit`, as the `Int` of Pekko does. It selects no more shards than that, only shards of the
regions, and none while a rebalance runs or while it is no good time (`LeastShardAllocationStrategy.scala:57-132`). -/
theorem least_shard_rebalance_refines (hv : ∀ a b, versions.compare_version a b = ok (order a b))
    (hs : ∀ l, slices.as_ref l = ok (view l)) (hcl : ∀ s, clone.clone s = ok s)
    (strategy : LeastShardAllocationStrategy) (entries : Slice (RegionEntry R V L)) (members : Slice RebalanceMember)
    (inProgress : Slice S) :
    ∃ round out limit, LeastShardAllocationStrategy.rebalance versions slices clone strategy entries members
        inProgress = RebalanceRound.select versions slices clone round entries members inProgress ∧
      RebalanceRound.select versions slices clone round entries members inProgress = ok out ∧
      RebalanceRound.limit round = ok limit ∧
      (∀ largest, strategy.absolute_limit.val ≤ largest → largest ≤ Usize.max → ∃ share,
        Share largest (Double.ofBits strategy.relative_limit.bits.val)
          (shardCount (entries.val.map fun e => (view e.shards).val.length)) share ∧
        (limit.val : Int) = max 1 (min share strategy.absolute_limit.val)) ∧
      out.val.length ≤ limit.val ∧ FromRegions view entries.val out.val ∧
      (out.val ≠ [] → inProgress.val = [] ∧ goodTime (entries.val.map (·.app_version)) order members.val) := by
  obtain ⟨count, hc, hcv⟩ := count_shards_loop_refines hs entries 0#usize 0#usize
  obtain ⟨n, hn, hshare⟩ := share_refines strategy.relative_limit count
  obtain ⟨out, ho, hlen, hrest⟩ := select_bounded hv hs hcl
    { absolute_limit := strategy.absolute_limit, relative_share := n } entries members inProgress
  obtain ⟨limit, hl, hlv⟩ := limit_refines { absolute_limit := strategy.absolute_limit, relative_share := n }
  refine ⟨_, out, limit, ?_, ho, hl, fun largest ha hu => ?_, hlv ▸ hlen, hrest⟩
  · unfold LeastShardAllocationStrategy.rebalance
    simp only [RegionEntry.count_shards, hc, bind_ok, hn]
  · obtain ⟨share, hsh, hnv⟩ := hshare largest hu
    have hcount : count.val = shardCount (entries.val.map fun e => (view e.shards).val.length) := by
      rw [hcv]; simp [shardCount]
    refine ⟨share, hcount ▸ hsh, ?_⟩
    rw [hlv]
    unfold Spec.limit
    simp only
    scalar_tac

end round

end ClusterShardingDomain.Proofs
