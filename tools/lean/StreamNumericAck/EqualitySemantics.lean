import HeavyQueueGuard
import StreamNumericAck.Specification
import StreamNumericAck.Layout
import StreamNumericAck.Equality

namespace StreamNumericAck.EqualitySemantics

open StreamNumericAck.Specification StreamNumericAck.Equality

/-- Two normal values `c * 2 ^ t` with significands in one binade are equal only field by field. -/
theorem normalInjective (fw c1 c2 t1 t2 : Nat) (low1 : 2 ^ fw ≤ c1) (high1 : c1 < 2 ^ (fw + 1))
    (low2 : 2 ^ fw ≤ c2) (high2 : c2 < 2 ^ (fw + 1)) (same : c1 * 2 ^ t1 = c2 * 2 ^ t2) :
    c1 = c2 ∧ t1 = t2 := by
  have double : 2 ^ (fw + 1) = 2 ^ fw * 2 := Nat.pow_succ 2 fw
  rcases Nat.lt_trichotomy t1 t2 with less | equal | greater
  · exfalso
    have split : 2 ^ t2 = 2 ^ (t2 - t1) * 2 ^ t1 := by
      rw [← Nat.pow_add, show t2 - t1 + t1 = t2 by agrind]
    rw [split, ← Nat.mul_assoc] at same
    have cancel := Nat.eq_of_mul_eq_mul_right (Nat.two_pow_pos t1) same
    have grow : 2 ≤ 2 ^ (t2 - t1) := by
      calc 2 = 2 ^ 1 := rfl
        _ ≤ 2 ^ (t2 - t1) := Nat.pow_le_pow_right (by decide) (by agrind)
    have := Nat.mul_le_mul low2 grow
    rw [← cancel] at this
    agrind
  · subst equal
    exact ⟨Nat.eq_of_mul_eq_mul_right (Nat.two_pow_pos t1) same, rfl⟩
  · exfalso
    have split : 2 ^ t1 = 2 ^ (t1 - t2) * 2 ^ t2 := by
      rw [← Nat.pow_add, show t1 - t2 + t2 = t1 by agrind]
    rw [split, ← Nat.mul_assoc] at same
    have cancel := Nat.eq_of_mul_eq_mul_right (Nat.two_pow_pos t2) same
    have grow : 2 ≤ 2 ^ (t1 - t2) := by
      calc 2 = 2 ^ 1 := rfl
        _ ≤ 2 ^ (t1 - t2) := Nat.pow_le_pow_right (by decide) (by agrind)
    have := Nat.mul_le_mul low1 grow
    rw [cancel] at this
    agrind

/-- A subnormal value lies below every normal one. -/
theorem subnormalBelow (fw c1 c2 t t2 : Nat) (small : c1 < 2 ^ fw) (low2 : 2 ^ fw ≤ c2) (floor : t ≤ t2) :
    c1 * 2 ^ t < c2 * 2 ^ t2 :=
  calc c1 * 2 ^ t < 2 ^ fw * 2 ^ t := Nat.mul_lt_mul_of_pos_right small (Nat.two_pow_pos t)
    _ ≤ c2 * 2 ^ t2 := Nat.mul_le_mul low2 (Nat.pow_le_pow_right (by decide) floor)

theorem binary32SubnormalUnits (fa fb : Nat) : units fa (-149) = units fb (-149) ↔ fa = fb := by
  unfold units
  exact ⟨fun h => Nat.eq_of_mul_eq_mul_right (Nat.two_pow_pos _) h, fun h => by rw [h]⟩

theorem binary32NormalPower (e : Nat) (normal : 1 ≤ e) :
    (((e : Int) - 150) + 1074).toNat = e + 1074 - 150 := by
  rw [show ((e : Int) - 150) + 1074 = ((e + 1074 - 150 : Nat) : Int) by agrind, Int.toNat_natCast]

theorem binary32MixedUnits (fa fb eb : Nat) (small : fa < 8388608) (normal : 1 ≤ eb) :
    units fa (-149) = units (8388608 + fb) ((eb : Int) - 150) ↔ False := by
  unfold units
  rw [binary32NormalPower eb normal, show (((-149 : Int)) + 1074).toNat = 925 by decide]
  have below := subnormalBelow 23 fa (8388608 + fb) 925 (eb + 1074 - 150)
    (by rw [show (2 : Nat) ^ 23 = 8388608 from rfl]; exact small)
    (by rw [show (2 : Nat) ^ 23 = 8388608 from rfl]; agrind) (by agrind)
  exact ⟨fun h => by agrind, False.elim⟩

theorem binary32NormalUnits (fa fb ea eb : Nat) (smallA : fa < 8388608) (smallB : fb < 8388608)
    (normalA : 1 ≤ ea) (normalB : 1 ≤ eb) :
    units (8388608 + fa) ((ea : Int) - 150) = units (8388608 + fb) ((eb : Int) - 150) ↔ ea = eb ∧ fa = fb := by
  unfold units
  rw [binary32NormalPower ea normalA, binary32NormalPower eb normalB]
  constructor
  · intro same
    obtain ⟨c, e⟩ := normalInjective 23 (8388608 + fa) (8388608 + fb) (ea + 1074 - 150) (eb + 1074 - 150)
      (by rw [show (2 : Nat) ^ 23 = 8388608 from rfl]; agrind)
      (by rw [show (2 : Nat) ^ (23 + 1) = 16777216 from rfl]; agrind)
      (by rw [show (2 : Nat) ^ 23 = 8388608 from rfl]; agrind)
      (by rw [show (2 : Nat) ^ (23 + 1) = 16777216 from rfl]; agrind) same
    agrind
  · rintro ⟨rfl, rfl⟩
    rfl

/-- The extracted field comparison holds exactly when both encodings denote the same value. -/
theorem binary32FieldEqual (a b : Nat) (validA : a < 4294967296) (validB : b < 4294967296) :
    fieldEqual 8388608 255 a b = true ↔ sameValue (decode binary32 a) (decode binary32 b) := by
  have splitA : a = a / 2147483648 * 2147483648 + a / 8388608 % 256 * 8388608 + a % 8388608 := by
    have h := unpackFields a 256 8388608
    rwa [show (256 : Nat) * 8388608 = 2147483648 from rfl] at h
  have splitB : b = b / 2147483648 * 2147483648 + b / 8388608 % 256 * 8388608 + b % 8388608 := by
    have h := unpackFields b 256 8388608
    rwa [show (256 : Nat) * 8388608 = 2147483648 from rfl] at h
  have sA : a / 2147483648 < 2 := (Nat.div_lt_iff_lt_mul (by decide)).2 (by rw [show 2 * 2147483648 = 4294967296 from rfl]; exact validA)
  have sB : b / 2147483648 < 2 := (Nat.div_lt_iff_lt_mul (by decide)).2 (by rw [show 2 * 2147483648 = 4294967296 from rfl]; exact validB)
  have eA : a / 8388608 % 256 < 256 := Nat.mod_lt _ (by decide)
  have eB : b / 8388608 % 256 < 256 := Nat.mod_lt _ (by decide)
  have fA : a % 8388608 < 8388608 := Nat.mod_lt _ (by decide)
  have fB : b % 8388608 < 8388608 := Nat.mod_lt _ (by decide)
  unfold fieldEqual
  simp only []
  rw [splitA, splitB]
  generalize a / 2147483648 = sa at sA ⊢
  generalize b / 2147483648 = sb at sB ⊢
  generalize a / 8388608 % 256 = ea at eA ⊢
  generalize b / 8388608 % 256 = eb at eB ⊢
  generalize a % 8388608 = fa at fA ⊢
  generalize b % 8388608 = fb at fB ⊢
  rw [Layout.decodeBinary32Fields sa ea fa eA fA, Layout.decodeBinary32Fields sb eb fb eB fB]
  have fields (x e f : Nat) (hx : x < 2) (he : e < 256) (hf : f < 8388608) :
      (x * 2147483648 + e * 8388608 + f) / (8388608 * (255 + 1)) = x ∧
        (x * 2147483648 + e * 8388608 + f) / 8388608 % (255 + 1) = e ∧
        (x * 2147483648 + e * 8388608 + f) % 8388608 = f := by
    have product : 8388608 * (255 + 1) = 2147483648 := rfl
    have next : 255 + 1 = 256 := rfl
    rw [product, next]
    have h := packedFields x e f 256 8388608 he hf
    rwa [show (256 : Nat) * 8388608 = 2147483648 from rfl] at h
  obtain ⟨sa1, ea1, fa1⟩ := fields sa ea fa sA eA fA
  obtain ⟨sb1, eb1, fb1⟩ := fields sb eb fb sB eB fB
  simp only [sa1, ea1, fa1, sb1, eb1, fb1, decide_eq_true_iff]
  have signs : (decide (sa = 1) = decide (sb = 1)) ↔ sa = sb := by
    rcases (show sa = 0 ∨ sa = 1 by agrind) with rfl | rfl <;>
      rcases (show sb = 0 ∨ sb = 1 by agrind) with rfl | rfl <;> decide
  by_cases topA : ea = 255 <;> by_cases topB : eb = 255
  · subst topA topB
    by_cases zA : fa = 0 <;> by_cases zB : fb = 0 <;> simp only [true_and, and_true, and_false, false_and, or_false, false_or, iff_false, false_iff, zA, zB, ↓reduceIte, sameValue, signs] <;> (first | agrind | (constructor <;> intro h <;> agrind))
  · subst topA
    rw [ite_eq_right topB]
    by_cases zA : fa = 0 <;> by_cases zB : eb = 0 <;> simp only [true_and, and_true, and_false, false_and, or_false, false_or, iff_false, false_iff, zA, zB, ↓reduceIte, sameValue] <;> (first | agrind | (constructor <;> intro h <;> agrind))
  · subst topB
    rw [ite_eq_right topA]
    by_cases zA : ea = 0 <;> by_cases zB : fb = 0 <;> simp only [true_and, and_true, and_false, false_and, or_false, false_or, iff_false, false_iff, zA, zB, ↓reduceIte, sameValue] <;> (first | agrind | (constructor <;> intro h <;> agrind))
  · rw [ite_eq_right topA, ite_eq_right topB]
    by_cases zA : ea = 0 <;> by_cases zB : eb = 0
    · subst zA zB
      simp only [true_and, and_true, and_false, false_and, or_false, false_or, iff_false, false_iff, ↓reduceIte, sameValue, binary32SubnormalUnits, signs]
      first | agrind | (constructor <;> intro h <;> agrind)
    · subst zA
      simp only [true_and, and_true, and_false, false_and, or_false, false_or, iff_false, false_iff, ↓reduceIte, zB, sameValue, binary32MixedUnits fa fb eb fA (by agrind), signs]
      first | agrind | (constructor <;> intro h <;> agrind)
    · subst zB
      simp only [true_and, and_true, and_false, false_and, or_false, false_or, iff_false, false_iff, ↓reduceIte, zA, sameValue, eq_comm (a := units (8388608 + fa) _),
        binary32MixedUnits fb fa ea fB (by agrind), signs]
      first | agrind | (constructor <;> intro h <;> agrind)
    · simp only [true_and, and_true, and_false, false_and, or_false, false_or, iff_false, false_iff, zA, zB, ↓reduceIte, sameValue, binary32NormalUnits fa fb ea eb fA fB (by agrind) (by agrind), signs]
      first | agrind | (constructor <;> intro h <;> agrind)

theorem binary64SubnormalUnits (fa fb : Nat) : units fa (-1074) = units fb (-1074) ↔ fa = fb := by
  unfold units
  exact ⟨fun h => Nat.eq_of_mul_eq_mul_right (Nat.two_pow_pos _) h, fun h => by rw [h]⟩

theorem binary64NormalPower (e : Nat) (normal : 1 ≤ e) :
    (((e : Int) - 1075) + 1074).toNat = e + 1074 - 1075 := by
  rw [show ((e : Int) - 1075) + 1074 = ((e + 1074 - 1075 : Nat) : Int) by agrind, Int.toNat_natCast]

theorem binary64MixedUnits (fa fb eb : Nat) (small : fa < 4503599627370496) (normal : 1 ≤ eb) :
    units fa (-1074) = units (4503599627370496 + fb) ((eb : Int) - 1075) ↔ False := by
  unfold units
  rw [binary64NormalPower eb normal, show (((-1074 : Int)) + 1074).toNat = 0 by decide]
  have below := subnormalBelow 52 fa (4503599627370496 + fb) 0 (eb + 1074 - 1075)
    (by rw [show (2 : Nat) ^ 52 = 4503599627370496 from rfl]; exact small)
    (by rw [show (2 : Nat) ^ 52 = 4503599627370496 from rfl]; agrind) (by agrind)
  exact ⟨fun h => by agrind, False.elim⟩

theorem binary64NormalUnits (fa fb ea eb : Nat) (smallA : fa < 4503599627370496) (smallB : fb < 4503599627370496)
    (normalA : 1 ≤ ea) (normalB : 1 ≤ eb) :
    units (4503599627370496 + fa) ((ea : Int) - 1075) = units (4503599627370496 + fb) ((eb : Int) - 1075) ↔ ea = eb ∧ fa = fb := by
  unfold units
  rw [binary64NormalPower ea normalA, binary64NormalPower eb normalB]
  constructor
  · intro same
    obtain ⟨c, e⟩ := normalInjective 52 (4503599627370496 + fa) (4503599627370496 + fb) (ea + 1074 - 1075) (eb + 1074 - 1075)
      (by rw [show (2 : Nat) ^ 52 = 4503599627370496 from rfl]; agrind)
      (by rw [show (2 : Nat) ^ (52 + 1) = 9007199254740992 from rfl]; agrind)
      (by rw [show (2 : Nat) ^ 52 = 4503599627370496 from rfl]; agrind)
      (by rw [show (2 : Nat) ^ (52 + 1) = 9007199254740992 from rfl]; agrind) same
    agrind
  · rintro ⟨rfl, rfl⟩
    rfl

/-- The extracted field comparison holds exactly when both encodings denote the same value. -/
theorem binary64FieldEqual (a b : Nat) (validA : a < 18446744073709551616) (validB : b < 18446744073709551616) :
    fieldEqual 4503599627370496 2047 a b = true ↔ sameValue (decode binary64 a) (decode binary64 b) := by
  have splitA : a = a / 9223372036854775808 * 9223372036854775808 + a / 4503599627370496 % 2048 * 4503599627370496 + a % 4503599627370496 := by
    have h := unpackFields a 2048 4503599627370496
    rwa [show (2048 : Nat) * 4503599627370496 = 9223372036854775808 from rfl] at h
  have splitB : b = b / 9223372036854775808 * 9223372036854775808 + b / 4503599627370496 % 2048 * 4503599627370496 + b % 4503599627370496 := by
    have h := unpackFields b 2048 4503599627370496
    rwa [show (2048 : Nat) * 4503599627370496 = 9223372036854775808 from rfl] at h
  have sA : a / 9223372036854775808 < 2 := (Nat.div_lt_iff_lt_mul (by decide)).2 (by rw [show 2 * 9223372036854775808 = 18446744073709551616 from rfl]; exact validA)
  have sB : b / 9223372036854775808 < 2 := (Nat.div_lt_iff_lt_mul (by decide)).2 (by rw [show 2 * 9223372036854775808 = 18446744073709551616 from rfl]; exact validB)
  have eA : a / 4503599627370496 % 2048 < 2048 := Nat.mod_lt _ (by decide)
  have eB : b / 4503599627370496 % 2048 < 2048 := Nat.mod_lt _ (by decide)
  have fA : a % 4503599627370496 < 4503599627370496 := Nat.mod_lt _ (by decide)
  have fB : b % 4503599627370496 < 4503599627370496 := Nat.mod_lt _ (by decide)
  unfold fieldEqual
  simp only []
  rw [splitA, splitB]
  generalize a / 9223372036854775808 = sa at sA ⊢
  generalize b / 9223372036854775808 = sb at sB ⊢
  generalize a / 4503599627370496 % 2048 = ea at eA ⊢
  generalize b / 4503599627370496 % 2048 = eb at eB ⊢
  generalize a % 4503599627370496 = fa at fA ⊢
  generalize b % 4503599627370496 = fb at fB ⊢
  rw [Layout.decodeBinary64Fields sa ea fa eA fA, Layout.decodeBinary64Fields sb eb fb eB fB]
  have fields (x e f : Nat) (hx : x < 2) (he : e < 2048) (hf : f < 4503599627370496) :
      (x * 9223372036854775808 + e * 4503599627370496 + f) / (4503599627370496 * (2047 + 1)) = x ∧
        (x * 9223372036854775808 + e * 4503599627370496 + f) / 4503599627370496 % (2047 + 1) = e ∧
        (x * 9223372036854775808 + e * 4503599627370496 + f) % 4503599627370496 = f := by
    have product : 4503599627370496 * (2047 + 1) = 9223372036854775808 := rfl
    have next : 2047 + 1 = 2048 := rfl
    rw [product, next]
    have h := packedFields x e f 2048 4503599627370496 he hf
    rwa [show (2048 : Nat) * 4503599627370496 = 9223372036854775808 from rfl] at h
  obtain ⟨sa1, ea1, fa1⟩ := fields sa ea fa sA eA fA
  obtain ⟨sb1, eb1, fb1⟩ := fields sb eb fb sB eB fB
  simp only [sa1, ea1, fa1, sb1, eb1, fb1, decide_eq_true_iff]
  have signs : (decide (sa = 1) = decide (sb = 1)) ↔ sa = sb := by
    rcases (show sa = 0 ∨ sa = 1 by agrind) with rfl | rfl <;>
      rcases (show sb = 0 ∨ sb = 1 by agrind) with rfl | rfl <;> decide
  by_cases topA : ea = 2047 <;> by_cases topB : eb = 2047
  · subst topA topB
    by_cases zA : fa = 0 <;> by_cases zB : fb = 0 <;> simp only [true_and, and_true, and_false, false_and, or_false, false_or, iff_false, false_iff, zA, zB, ↓reduceIte, sameValue, signs] <;> (first | agrind | (constructor <;> intro h <;> agrind))
  · subst topA
    rw [ite_eq_right topB]
    by_cases zA : fa = 0 <;> by_cases zB : eb = 0 <;> simp only [true_and, and_true, and_false, false_and, or_false, false_or, iff_false, false_iff, zA, zB, ↓reduceIte, sameValue] <;> (first | agrind | (constructor <;> intro h <;> agrind))
  · subst topB
    rw [ite_eq_right topA]
    by_cases zA : ea = 0 <;> by_cases zB : fb = 0 <;> simp only [true_and, and_true, and_false, false_and, or_false, false_or, iff_false, false_iff, zA, zB, ↓reduceIte, sameValue] <;> (first | agrind | (constructor <;> intro h <;> agrind))
  · rw [ite_eq_right topA, ite_eq_right topB]
    by_cases zA : ea = 0 <;> by_cases zB : eb = 0
    · subst zA zB
      simp only [true_and, and_true, and_false, false_and, or_false, false_or, iff_false, false_iff, ↓reduceIte, sameValue, binary64SubnormalUnits, signs]
      first | agrind | (constructor <;> intro h <;> agrind)
    · subst zA
      simp only [true_and, and_true, and_false, false_and, or_false, false_or, iff_false, false_iff, ↓reduceIte, zB, sameValue, binary64MixedUnits fa fb eb fA (by agrind), signs]
      first | agrind | (constructor <;> intro h <;> agrind)
    · subst zB
      simp only [true_and, and_true, and_false, false_and, or_false, false_or, iff_false, false_iff, ↓reduceIte, zA, sameValue, eq_comm (a := units (4503599627370496 + fa) _),
        binary64MixedUnits fb fa ea fB (by agrind), signs]
      first | agrind | (constructor <;> intro h <;> agrind)
    · simp only [true_and, and_true, and_false, false_and, or_false, false_or, iff_false, false_iff, zA, zB, ↓reduceIte, sameValue, binary64NormalUnits fa fb ea eb fA fB (by agrind) (by agrind), signs]
      first | agrind | (constructor <;> intro h <;> agrind)

end StreamNumericAck.EqualitySemantics
