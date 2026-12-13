import HeavyQueueGuard

namespace StreamNumericAck.Specification

structure Format where
  fractionWidth : Nat
  exponentWidth : Nat
  bias : Nat

def binary32 : Format := ⟨23, 8, 127⟩
def binary64 : Format := ⟨52, 11, 1023⟩

inductive Value where
  | finite (negative : Bool) (coefficient : Nat) (power : Int)
  | infinity (negative : Bool)
  | nan

def exponentField (format : Format) (bits : Nat) : Nat :=
  bits / 2 ^ format.fractionWidth % 2 ^ format.exponentWidth

def fractionField (format : Format) (bits : Nat) : Nat :=
  bits % 2 ^ format.fractionWidth

def decode (format : Format) (bits : Nat) : Value :=
  let negative := bits / 2 ^ (format.fractionWidth + format.exponentWidth) = 1
  let exponent := exponentField format bits
  let fraction := fractionField format bits
  if exponent + 1 = 2 ^ format.exponentWidth then
    if fraction = 0 then .infinity (decide negative) else .nan
  else
    let power := (if exponent = 0 then 1 else (exponent : Int)) - format.bias - format.fractionWidth
    let coefficient := if exponent = 0 then fraction else 2 ^ format.fractionWidth + fraction
    .finite (decide negative) coefficient power

-- Both IEEE formats use integral multiples of the least positive binary64 subnormal.
def units (coefficient : Nat) (power : Int) : Nat :=
  coefficient * 2 ^ (power + 1074).toNat

def sameValue : Value → Value → Prop
  | .nan, _ | _, .nan => False
  | .infinity a, .infinity b => a = b
  | .finite a ac ap, .finite b bc bp =>
      (ac = 0 ∧ bc = 0) ∨ (a = b ∧ units ac ap = units bc bp)
  | _, _ => False

def preservesWidening (smaller larger : Value) : Prop :=
  match smaller, larger with
  | .nan, .nan => True
  | .finite a ac ap, .finite b bc bp => a = b ∧ units ac ap = units bc bp
  | _, _ => sameValue smaller larger

def validBits (format : Format) (bits : Nat) : Prop :=
  bits < 2 ^ (format.fractionWidth + format.exponentWidth + 1)

def absoluteDifference (a b : Nat) : Nat :=
  (a - b) + (b - a)

def roundsIntegerDirectly (format : Format) (n : Int) (bits : Nat) : Prop :=
  validBits format bits ∧
  match decode format bits with
  | .finite negative coefficient power =>
      (negative = decide (n < 0)) ∧
      ∀ other, validBits format other →
        match decode format other with
        | .finite negative' coefficient' power' =>
            negative' = negative →
            let target := n.natAbs * 2 ^ 1074
            let actualDistance := absoluteDifference target (units coefficient power)
            let otherDistance := absoluteDifference target (units coefficient' power')
            actualDistance < otherDistance ∨
              (actualDistance = otherDistance ∧
                (units coefficient' power' = units coefficient power ∨ coefficient % 2 = 0))
        | _ => True
  | _ => False


/-- A sign, an exponent field and a fraction field packed as `s * (E * F) + e * F + f`. -/
theorem packedFields (s e f E F : Nat) (eFits : e < E) (fFits : f < F) :
    (s * (E * F) + e * F + f) / (E * F) = s ∧
    (s * (E * F) + e * F + f) / F % E = e ∧
    (s * (E * F) + e * F + f) % F = f := by
  have fPos : 0 < F := Nat.lt_of_le_of_lt (Nat.zero_le f) fFits
  have ePos : 0 < E := Nat.lt_of_le_of_lt (Nat.zero_le e) eFits
  have low : e * F + f < E * F :=
    calc e * F + f < e * F + F := Nat.add_lt_add_left fFits _
      _ = (e + 1) * F := by rw [Nat.add_mul, Nat.one_mul]
      _ ≤ E * F := Nat.mul_le_mul_right _ eFits
  have bySign : s * (E * F) + e * F + f = (e * F + f) + (E * F) * s := by
    rw [Nat.mul_comm (E * F) s, Nat.add_comm (e * F + f), Nat.add_assoc]
  have byUnit : s * (E * F) + e * F + f = f + F * (s * E + e) := by
    rw [Nat.mul_add, Nat.mul_comm F (s * E), Nat.mul_assoc, Nat.mul_comm F e, Nat.add_comm f,
      Nat.add_assoc]
  refine ⟨?_, ?_, ?_⟩
  · rw [bySign, Nat.add_mul_div_left _ _ (Nat.mul_pos ePos fPos), Nat.div_eq_of_lt low, Nat.zero_add]
  · rw [byUnit, Nat.add_mul_div_left _ _ fPos, Nat.div_eq_of_lt fFits, Nat.zero_add, Nat.mul_comm s E,
      Nat.mul_add_mod, Nat.mod_eq_of_lt eFits]
  · rw [byUnit, Nat.add_mul_mod_self_left, Nat.mod_eq_of_lt fFits]

/-- Any number splits into its sign, exponent and fraction fields of widths `E` and `F`. -/
theorem unpackFields (a E F : Nat) : a = a / (E * F) * (E * F) + a / F % E * F + a % F := by
  have whole := Nat.div_add_mod a (F * E)
  have part := Nat.div_add_mod (a % (F * E)) F
  rw [Nat.mod_mul_right_div_self, Nat.mod_mul_right_mod] at part
  rw [Nat.mul_comm E F, Nat.mul_comm (a / F % E) F, Nat.add_assoc, part,
    Nat.mul_comm (a / (F * E)) (F * E), whole]

theorem unitsShift (coefficient offset : Nat) (power : Int)
    (inRange : (offset : Int) ≤ power + 1074) :
    units (coefficient * 2 ^ offset) (power - offset) = units coefficient power := by
  have shifts : offset + (power - (offset : Int) + 1074).toNat = (power + 1074).toNat := by
    grind
  unfold units
  rw [Nat.mul_assoc, ← Nat.pow_add, shifts]

theorem widenNormalFields (negative : Bool) (fraction exponent : Nat) :
    preservesWidening
      (.finite negative (2 ^ 23 + fraction) ((exponent : Int) - 150))
      (.finite negative (2 ^ 52 + fraction * 2 ^ 29) ((exponent : Int) - 179)) := by
  change negative = negative ∧ units (2 ^ 23 + fraction) ((exponent : Int) - 150) =
    units (2 ^ 52 + fraction * 2 ^ 29) ((exponent : Int) - 179)
  refine ⟨rfl, ?_⟩
  have coefficient : 2 ^ 52 + fraction * 2 ^ 29 = (2 ^ 23 + fraction) * 2 ^ 29 := by
    rw [Nat.add_mul]
  rw [coefficient]
  have power : (exponent : Int) - 179 = ((exponent : Int) - 150) - (29 : Nat) := by grind
  rw [power, unitsShift]
  grind

theorem widenSubnormalFields (negative : Bool) (fraction top : Nat)
    (topFits : top ≤ 22) (hasLeadingBit : 2 ^ top ≤ fraction) :
    preservesWidening
      (.finite negative fraction (-149))
      (.finite negative (2 ^ 52 + (fraction * 2 ^ (52 - top) - 2 ^ 52)) ((top : Int) - 201)) := by
  change negative = negative ∧ units fraction (-149) =
    units (2 ^ 52 + (fraction * 2 ^ (52 - top) - 2 ^ 52)) ((top : Int) - 201)
  refine ⟨rfl, ?_⟩
  have hl : 2 ^ top * 2 ^ (52 - top) ≤ fraction * 2 ^ (52 - top) :=
    Nat.mul_le_mul_right _ hasLeadingBit
  rw [← Nat.pow_add, show top + (52 - top) = 52 by grind] at hl
  rw [Nat.add_sub_of_le hl]
  have power : (top : Int) - 201 = -149 - ((52 - top : Nat) : Int) := by grind
  rw [power, unitsShift]
  grind

end StreamNumericAck.Specification
