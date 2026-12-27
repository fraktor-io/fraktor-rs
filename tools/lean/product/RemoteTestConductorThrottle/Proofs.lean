import RemoteTestConductorThrottle.Funs

/-! The rules of the failure injector, from Apache Pekko v2.0.0
`remote/src/main/scala/org/apache/pekko/remote/transport/ThrottlerTransportAdapter.scala` and
`multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Player.scala`.

The arithmetic of Pekko is stated here on whole numbers without a limit. The rate is in bits per
second, of which 8 are a token, where Pekko has a `Double` in tokens per second. -/

open Aeneas Aeneas.Std Result
open fraktor_remote_testkit.testconductor.throttle_domain
open direction throttle_mode token_bucket consumption

namespace RemoteTestConductorThrottle.Proofs

/-- What is proven of a run that ends holds for the value it ends with. -/
theorem ends {α : Type} {run : Result α} {holds : α → Prop} (proven : WP.spec run holds) :
    ∃ value, run = .ok value ∧ holds value := by
  cases run with
  | ret value => exact ⟨value, rfl, (WP.spec_ok value).mp proven⟩
  | vis effect next => exact ((WP.spec_vis effect next).mp proven).elim
  | div => exact (WP.spec_div.mp proven).elim

/-- A signed number of 32 bits keeps its value in 64 bits. -/
theorem wide_signed (x : I32) : (IScalar.cast .I64 x).val = x.val := by
  simp [IScalar.cast_val_eq]

/-- An unsigned number of 32 bits keeps its value in 64 signed bits. -/
theorem wide_unsigned (x : U32) : (UScalar.hcast .I64 x).val = x.val := by
  have same := UScalar.hcast_inBounds_spec .I64 x (by simp; scalar_tac)
  simpa only [lift, WP.spec_ok] using same

/-- Numbers keep their value in 128 bits. -/
theorem wide_nanos (x : U64) : (UScalar.cast .U128 x).val = x.val :=
  UScalar.cast_val_mod_pow_greater_numBits_eq .U128 x (by decide)

/-- Numbers keep their value in 128 bits. -/
theorem wide_count (x : U32) : (UScalar.cast .U128 x).val = x.val :=
  UScalar.cast_val_mod_pow_greater_numBits_eq .U128 x (by decide)

/-- The difference of two times is 0 when the clock is behind. -/
theorem elapsed (x y : U64) : (core.num.U64.saturating_sub x y).val = x.val - y.val := by
  simp only [core.num.U64.saturating_sub, UScalar.saturating_sub, UScalar.val, BitVec.toNat_ofNat]
  have known : Max.max 0 (x.bv.toNat - y.bv.toNat) = x.bv.toNat - y.bv.toNat := Nat.max_eq_right (Nat.zero_le _)
  rw [known]
  exact Nat.mod_eq_of_lt (Nat.lt_of_le_of_lt (Nat.sub_le _ _) x.bv.isLt)

/-- The tokens that lack are 0 when there are enough. -/
theorem lack (x y : U32) : (core.num.U32.saturating_sub x y).val = x.val - y.val := by
  simp only [core.num.U32.saturating_sub, UScalar.saturating_sub, UScalar.val, BitVec.toNat_ofNat]
  have known : Max.max 0 (x.bv.toNat - y.bv.toNat) = x.bv.toNat - y.bv.toNat := Nat.max_eq_right (Nat.zero_le _)
  rw [known]
  exact Nat.mod_eq_of_lt (Nat.lt_of_le_of_lt (Nat.sub_le _ _) x.bv.isLt)

/-- The tokens since the last payload (`ThrottlerTransportAdapter.scala:147-148`): whole milliseconds
times the rate, cut to a whole number that is at most the largest `Int`. -/
def generatedTokens (last rate now : Nat) : Nat :=
  min ((now - last) / 1000000 * rate / 8000) 2147483647

/-- The largest and the smallest `Int` bound a number of tokens. -/
def asInt (tokens : Int) : Int := max (-2147483648) (min tokens 2147483647)

/-- `generated` never fails, and has the value of Pekko. -/
theorem generated_tokens (b : TokenBucket) (now : U64) :
    ∃ g, b.generated now = .ok g ∧
      g.val = generatedTokens b.last_send_nanos.val b.bits_per_second.val now.val := by
  have product : (now.val - b.last_send_nanos.val) / 1000000 * b.bits_per_second.val ≤ U128.max := by
    have left : (now.val - b.last_send_nanos.val) / 1000000 ≤ U64.max := by scalar_tac
    have right : b.bits_per_second.val ≤ U64.max := by scalar_tac
    exact Nat.le_trans (Nat.mul_le_mul left right) (by simp [U64.max, U128.max, U64.numBits, U128.numBits])
  apply ends
  unfold TokenBucket.generated
  simp only [NANOS_PER_MILLI, RATE_PER_TOKEN, lift, bind_ok]
  step as ⟨millis, inMillis⟩
  have fits : (UScalar.cast .U128 millis).val * (UScalar.cast .U128 b.bits_per_second).val ≤ U128.max := by
    rw [wide_nanos, wide_nanos, inMillis, elapsed]
    exact product
  step as ⟨all, inAll⟩
  step as ⟨tokens, inTokens⟩
  have total : tokens.val = (now.val - b.last_send_nanos.val) / 1000000 * b.bits_per_second.val / 8000 := by
    rw [inTokens, inAll, wide_nanos, wide_nanos, inMillis, elapsed]
  unfold generatedTokens
  rw [← total]
  split
  · simp only [WP.spec_ok]
    scalar_tac
  · have small : tokens.val ≤ U32.max := by scalar_tac
    have same := UScalar.cast_inBounds_spec .U32 tokens (by simpa [UScalar.max] using small)
    simp only [lift, WP.spec_ok] at same
    simp only [WP.spec_ok, same]
    scalar_tac

-- ThrottlerTransportAdapter.scala:63-104.
theorem direction_includes (d other : Direction) :
    ∃ included, d.includes other = .ok included ∧ (included = true ↔ d = .Both ∨ d = other) := by
  cases d <;> cases other <;> simp [Direction.includes]

-- Player.scala:263-273.
theorem rate_chooses_the_mode (rate : I64) :
    ∃ mode, ThrottleMode.from_bits_per_second rate = .ok mode ∧
      (mode = .Unthrottled ↔ rate.val < 0) ∧ (mode = .Blackhole ↔ rate.val = 0) ∧
      (0 < rate.val → ∃ b, mode = .TokenBucket b ∧ b.capacity.val = 1000 ∧
        (b.bits_per_second.val : Int) = rate.val ∧ b.last_send_nanos.val = 0 ∧ b.available.val = 0) := by
  unfold ThrottleMode.from_bits_per_second TokenBucket.with_rate
  by_cases negative : rate < 0#i64
  · simp [negative]; scalar_tac
  · by_cases zero : rate = 0#i64
    · simp [zero]
    · simp [negative, zero, lift]; scalar_tac

-- ThrottlerTransportAdapter.scala:156,168.
theorem fixed_modes (now : U64) (tokens : U32) :
    ThrottleMode.Unthrottled.try_consume now tokens = .ok { next := .Unthrottled, admitted := true } ∧
      ThrottleMode.Blackhole.try_consume now tokens = .ok { next := .Blackhole, admitted := false } ∧
      ThrottleMode.Unthrottled.nanos_to_available now tokens = .ok 0#u64 ∧
      ThrottleMode.Blackhole.nanos_to_available now tokens = .ok 0#u64 := by
  simp [ThrottleMode.try_consume, ThrottleMode.nanos_to_available]

-- ThrottlerTransportAdapter.scala:127-130.
theorem availability (b : TokenBucket) (now : U64) (tokens : U32) :
    ∃ free, b.is_available now tokens = .ok free ∧
      (free = true ↔
        (b.capacity.val < tokens.val ∧ 0 < b.available.val) ∨
          (tokens.val : Int) ≤ min (b.available.val +
            generatedTokens b.last_send_nanos.val b.bits_per_second.val now.val) b.capacity.val) := by
  obtain ⟨g, generated, value⟩ := generated_tokens b now
  rw [← value]
  apply ends
  unfold TokenBucket.is_available
  simp only [generated, lift, bind_ok]
  split
  · simp only [WP.spec_ok, decide_eq_true_eq]
    scalar_tac
  · step as ⟨sum, inSum⟩ <;> simp only [wide_signed, wide_unsigned] at * <;> try scalar_tac
    simp only [decide_eq_true_eq, ge_iff_le, IScalar.le_equiv, wide_unsigned, inSum]
    scalar_tac

/-- `narrow` cuts a number to the largest and the smallest `Int`. -/
theorem narrowed (tokens : I64) : ∃ cut, TokenBucket.narrow tokens = .ok cut ∧ cut.val = asInt tokens.val := by
  apply ends
  unfold TokenBucket.narrow asInt
  split
  · simp only [WP.spec_ok]
    scalar_tac
  · split
    · simp only [WP.spec_ok]
      scalar_tac
    · have same := IScalar.cast_inBounds_spec .I32 tokens
        (by simp; constructor <;> scalar_tac)
      simp only [lift, WP.spec_ok] at same
      simp only [WP.spec_ok, same]
      scalar_tac

-- ThrottlerTransportAdapter.scala:135-137.
theorem consumption (b : TokenBucket) (now : U64) (tokens : U32) :
    ∃ next, b.consume now tokens = .ok next ∧
      next.capacity = b.capacity ∧ next.bits_per_second = b.bits_per_second ∧ next.last_send_nanos = now ∧
      next.available.val = asInt (min (b.available.val - tokens.val +
        generatedTokens b.last_send_nanos.val b.bits_per_second.val now.val) b.capacity.val) := by
  obtain ⟨g, generated, value⟩ := generated_tokens b now
  rw [← value]
  apply ends
  unfold TokenBucket.consume
  simp only [generated, lift, bind_ok]
  have low := wide_signed b.available
  have paid := wide_unsigned tokens
  have gained := wide_unsigned g
  have limit := wide_unsigned b.capacity
  step as ⟨rest, inRest⟩
  step as ⟨left, inLeft⟩
  split
  · obtain ⟨cut, same, value⟩ := narrowed (UScalar.hcast .I64 b.capacity)
    simp only [bind_ok, same, WP.spec_ok, value, limit, true_and]
    congr 1
    scalar_tac
  · obtain ⟨cut, same, value⟩ := narrowed left
    simp only [bind_ok, same, WP.spec_ok, value, true_and]
    congr 1
    scalar_tac

-- ThrottlerTransportAdapter.scala:127-140. A payload goes on exactly when the bucket has tokens for it,
-- or lends them, and a refused payload changes nothing.
theorem bucket_admits_and_pays (b : TokenBucket) (now : U64) (tokens : U32) :
    let generated : Int := generatedTokens b.last_send_nanos.val b.bits_per_second.val now.val
    ∃ result, (ThrottleMode.TokenBucket b).try_consume now tokens = .ok result ∧
      (result.admitted = true ↔ (b.capacity.val < tokens.val ∧ 0 < b.available.val) ∨
        (tokens.val : Int) ≤ min (b.available.val + generated) b.capacity.val) ∧
      (result.admitted = false → result.next = .TokenBucket b) ∧
      (result.admitted = true → ∃ next, result.next = .TokenBucket next ∧
        next.capacity = b.capacity ∧ next.bits_per_second = b.bits_per_second ∧ next.last_send_nanos = now ∧
        next.available.val = asInt (min (b.available.val - tokens.val + generated) b.capacity.val)) := by
  obtain ⟨free, asked, answer⟩ := availability b now tokens
  obtain ⟨next, paid, same⟩ := consumption b now tokens
  cases free <;> simp_all [ThrottleMode.try_consume]

-- ThrottlerTransportAdapter.scala:137. No payload leaves more tokens than the capacity.
theorem capacity_is_the_limit (b next : TokenBucket) (now : U64) (tokens : U32)
    (paid : b.consume now tokens = .ok next) : next.available.val ≤ next.capacity.val := by
  obtain ⟨other, same, capacity, _, _, available⟩ := consumption b now tokens
  rw [paid] at same
  have one : next = other := by simpa using same
  subst one
  rw [available, capacity, asInt]
  scalar_tac

/-- The longest wait is the largest number of 64 bits. -/
theorem longest : core.num.U64.MAX.val = U64.max := by
  simp [core.num.U64.MAX, U64.rMax, U64.max, U64.numBits, UScalarTy.numBits]

-- ThrottlerTransportAdapter.scala:142-145. A payload above the capacity waits for one token, and the
-- tokens that are left do not count.
theorem wait_for_tokens (b : TokenBucket) (now : U64) (tokens : U32) :
    let wanted := if b.capacity.val < tokens.val then 1 else tokens.val
    let needed := wanted - generatedTokens b.last_send_nanos.val b.bits_per_second.val now.val
    ∃ nanos, (ThrottleMode.TokenBucket b).nanos_to_available now tokens = .ok nanos ∧
      (needed = 0 → nanos.val = 0) ∧
      (0 < needed → 0 < b.bits_per_second.val →
        nanos.val = min (needed * 8000000000 / b.bits_per_second.val) U64.max) ∧
      (0 < needed → b.bits_per_second.val = 0 → nanos.val = U64.max) := by
  obtain ⟨g, generated, value⟩ := generated_tokens b now
  simp only [ThrottleMode.nanos_to_available]
  rw [← value]
  apply ends
  unfold TokenBucket.nanos_to_available
  have wants : (if tokens > b.capacity then (.ok 1#u32 : Result U32) else .ok tokens) =
      .ok (if tokens > b.capacity then 1#u32 else tokens) := by split <;> rfl
  rw [wants]
  have wanted : (if tokens > b.capacity then 1#u32 else tokens).val =
      if b.capacity.val < tokens.val then 1 else tokens.val := by
    split <;> split <;> scalar_tac
  simp only [generated, lift, bind_ok]
  rw [← wanted]
  generalize (if tokens > b.capacity then 1#u32 else tokens) = asked
  have needs := lack asked g
  rw [← needs]
  generalize core.num.U32.saturating_sub asked g = needed
  split
  · simp only [WP.spec_ok]
    refine ⟨fun _ => rfl, ?_, ?_⟩ <;> intros <;> scalar_tac
  · split
    · simp only [WP.spec_ok, longest]
      refine ⟨?_, ?_, ?_⟩ <;> intros <;> scalar_tac
    · rename_i lacks flows
      have some : needed.val ≠ 0 := fun none => lacks (UScalar.eq_of_val_eq none)
      have moves : b.bits_per_second.val ≠ 0 := fun none => flows (UScalar.eq_of_val_eq none)
      have fits : (UScalar.cast .U128 needed).val * (8000000000#u128).val ≤ U128.max := by
        rw [wide_count]
        clear moves
        scalar_tac
      have divides : (UScalar.cast .U128 b.bits_per_second).val ≠ 0 := by rwa [wide_nanos]
      step as ⟨scaled, inScaled⟩
      step as ⟨nanos, inNanos⟩
      have quotient : needed.val * 8000000000 / b.bits_per_second.val = nanos.val := by
        rw [inNanos, inScaled, wide_count, wide_nanos]
      rw [quotient]
      clear quotient inNanos inScaled fits divides scaled needs wanted wants value generated
      split
      · rename_i large
        simp only [WP.spec_ok, longest]
        refine ⟨fun none => absurd none some, fun _ _ => ?_, fun _ none => absurd none moves⟩
        scalar_tac
      · rename_i small
        have most : nanos.val ≤ UScalar.max .U64 := by simp only [UScalar.max]; scalar_tac
        have same := UScalar.cast_inBounds_spec .U64 nanos most
        simp only [lift, WP.spec_ok] at same
        simp only [WP.spec_ok, same]
        refine ⟨fun none => absurd none some, fun _ _ => ?_, fun _ none => absurd none moves⟩
        scalar_tac

end RemoteTestConductorThrottle.Proofs
