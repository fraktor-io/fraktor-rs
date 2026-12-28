/-
Proofs about `fraktor_remote_kernel_domain::wire_codec`: the numbers that the remote serializers put on
the wire. The codecs have no state, so no Quint specification models them; the tables and the bounds
below come from Apache Pekko v2.0.0 (paths under `remote/src/main/`).

| Theorem | Pekko source |
|---|---|
| `system_message_tag_to_wire_spec`, `system_message_tag_from_wire_spec`, `system_message_tag_round_trip`, `system_message_tag_rejects_iff` | `protobuf/SystemMessageFormats.proto:26-37` |
| `selection_pattern_tag_to_wire_spec`, `selection_pattern_tag_from_wire_spec`, `selection_pattern_tag_round_trip`, `selection_pattern_tag_rejects_iff` | `protobuf/ContainerFormats.proto:31-35` |
| `wire_duration_unit_to_wire_spec`, `wire_duration_unit_from_wire_spec`, `wire_duration_unit_round_trip`, `wire_duration_unit_rejects_iff`, `wire_duration_unit_nanos_spec`, `wire_duration_unit_largest_exact_spec` | `protobuf/WireFormats.proto:154-162`, `MiscMessageSerializer.scala:293-301,657-665` |
| `wire_duration_decode_spec`, `wire_duration_decode_rejects_negative`, `wire_duration_decode_rejects_overflow`, `wire_duration_encode_spec`, `wire_duration_encode_decode_round_trip`, `wire_duration_long_length_is_refused` | `protobuf/WireFormats.proto:164-167`, `MiscMessageSerializer.scala:303-305,667-668` |
| `compression_table_version_to_wire_spec`, `compression_table_version_from_wire_spec`, `compression_table_version_round_trip`, `compression_table_version_rejects_iff` | `ArteryMessageSerializer.scala:233-244`, `protobuf/ArteryControlFormats.proto:43,56` |
-/
import RemoteDomain.Types
import RemoteDomain.Funs

open Aeneas Aeneas.Std Result
open fraktor_remote_kernel_domain

namespace RemoteDomain.WireCodecProofs

abbrev SystemMessageTag := wire_codec.system_message_tag.SystemMessageTag
abbrev SelectionPatternTag := wire_codec.selection_pattern_tag.SelectionPatternTag
abbrev WireDurationUnit := wire_codec.wire_duration_unit.WireDurationUnit
abbrev WireDuration := wire_codec.wire_duration.WireDuration
abbrev CompressionTableVersion := wire_codec.compression_table_version.CompressionTableVersion

/-- `SystemMessage.Type` (`SystemMessageFormats.proto:27-36`). -/
def systemMessageNumber : SystemMessageTag → Nat
  | .Create => 0
  | .Recreate => 1
  | .Suspend => 2
  | .Resume => 3
  | .Terminate => 4
  | .Supervise => 5
  | .Watch => 6
  | .Unwatch => 7
  | .Failed => 8
  | .DeathWatchNotification => 9

/-- `PatternType` (`ContainerFormats.proto:32-34`). -/
def selectionPatternNumber : SelectionPatternTag → Nat
  | .Parent => 0
  | .ChildName => 1
  | .ChildPattern => 2

/-- `TimeUnit` (`WireFormats.proto:155-161`). -/
def timeUnitNumber : WireDurationUnit → Nat
  | .Nanoseconds => 1
  | .Microseconds => 2
  | .Milliseconds => 3
  | .Seconds => 4
  | .Minutes => 5
  | .Hours => 6
  | .Days => 7

/-- The length of a `java.util.concurrent.TimeUnit` in nanoseconds, each from the next smaller one. -/
def unitNanos : WireDurationUnit → Nat
  | .Nanoseconds => 1
  | .Microseconds => 1000 * 1
  | .Milliseconds => 1000 * (1000 * 1)
  | .Seconds => 1000 * (1000 * (1000 * 1))
  | .Minutes => 60 * (1000 * (1000 * (1000 * 1)))
  | .Hours => 60 * (60 * (1000 * (1000 * (1000 * 1))))
  | .Days => 24 * (60 * (60 * (1000 * (1000 * (1000 * 1)))))

/-- `Long.MaxValue`: the most units an `int64` holds, and the most nanoseconds a Scala `FiniteDuration` holds. -/
def longMax : Nat := 2 ^ 63 - 1

theorem long_max_eq : longMax = 9223372036854775807 := by decide

theorem wire_number_eq (raw : U64) (bits : BitVec 64) : raw = ⟨ bits ⟩ ↔ raw.val = bits.toNat :=
  ⟨fun h => by rw [h]; rfl, fun h => UScalar.eq_of_val_eq (by rw [h]; rfl)⟩

theorem wire_literal_val (bits : BitVec 64) : (⟨ bits ⟩ : U64).val = bits.toNat := rfl

/-! ### Tags -/

/- Informal: each kind of system message is written with its number in the enum. -/
theorem system_message_tag_to_wire_spec (t : SystemMessageTag) :
    wire_codec.system_message_tag.SystemMessageTag.to_wire t ⦃ n => n.val = systemMessageNumber t ⦄ := by
  cases t <;> simp [wire_codec.system_message_tag.SystemMessageTag.to_wire, systemMessageNumber]

/- Informal: a number is read as exactly the kind that has it in the enum. -/
theorem system_message_tag_from_wire_spec (raw : U64) :
    wire_codec.system_message_tag.SystemMessageTag.from_wire raw ⦃ o =>
      ∀ t, o = some t ↔ raw.val = systemMessageNumber t ⦄ := by
  unfold wire_codec.system_message_tag.SystemMessageTag.from_wire
  split <;> simp only [WP.spec_ok] <;> intro t <;> cases t <;>
    simp_all [systemMessageNumber, wire_number_eq, wire_literal_val]

/- Informal: reading what was written gives the kind back. -/
theorem system_message_tag_round_trip (t : SystemMessageTag) :
    wire_codec.system_message_tag.SystemMessageTag.to_wire t ⦃ n =>
      wire_codec.system_message_tag.SystemMessageTag.from_wire n = ok (some t) ⦄ := by
  cases t <;> exact WP.spec_ok _ |>.mpr rfl

/- Informal: exactly the numbers above 9 are no kind. -/
theorem system_message_tag_rejects_iff (raw : U64) :
    wire_codec.system_message_tag.SystemMessageTag.from_wire raw = ok none ↔ 10 ≤ raw.val := by
  unfold wire_codec.system_message_tag.SystemMessageTag.from_wire
  split <;> simp_all [wire_number_eq, wire_literal_val]
  scalar_tac

/- Informal: each kind of path element is written with its number in the enum. -/
theorem selection_pattern_tag_to_wire_spec (t : SelectionPatternTag) :
    wire_codec.selection_pattern_tag.SelectionPatternTag.to_wire t ⦃ n => n.val = selectionPatternNumber t ⦄ := by
  cases t <;> simp [wire_codec.selection_pattern_tag.SelectionPatternTag.to_wire, selectionPatternNumber]

/- Informal: a number is read as exactly the kind that has it in the enum. -/
theorem selection_pattern_tag_from_wire_spec (raw : U64) :
    wire_codec.selection_pattern_tag.SelectionPatternTag.from_wire raw ⦃ o =>
      ∀ t, o = some t ↔ raw.val = selectionPatternNumber t ⦄ := by
  unfold wire_codec.selection_pattern_tag.SelectionPatternTag.from_wire
  split <;> simp only [WP.spec_ok] <;> intro t <;> cases t <;>
    simp_all [selectionPatternNumber, wire_number_eq, wire_literal_val]

/- Informal: reading what was written gives the kind back. -/
theorem selection_pattern_tag_round_trip (t : SelectionPatternTag) :
    wire_codec.selection_pattern_tag.SelectionPatternTag.to_wire t ⦃ n =>
      wire_codec.selection_pattern_tag.SelectionPatternTag.from_wire n = ok (some t) ⦄ := by
  cases t <;> exact WP.spec_ok _ |>.mpr rfl

/- Informal: exactly the numbers above 2 are no kind. -/
theorem selection_pattern_tag_rejects_iff (raw : U64) :
    wire_codec.selection_pattern_tag.SelectionPatternTag.from_wire raw = ok none ↔ 3 ≤ raw.val := by
  unfold wire_codec.selection_pattern_tag.SelectionPatternTag.from_wire
  split <;> simp_all [wire_number_eq, wire_literal_val]
  scalar_tac

/-! ### Lengths of time -/

/- Informal: each unit is written with its number in the enum. -/
theorem wire_duration_unit_to_wire_spec (u : WireDurationUnit) :
    wire_codec.wire_duration_unit.WireDurationUnit.to_wire u ⦃ n => n.val = timeUnitNumber u ⦄ := by
  cases u <;> simp [wire_codec.wire_duration_unit.WireDurationUnit.to_wire, timeUnitNumber]

/- Informal: a number is read as exactly the unit that has it in the enum. -/
theorem wire_duration_unit_from_wire_spec (raw : U64) :
    wire_codec.wire_duration_unit.WireDurationUnit.from_wire raw ⦃ o =>
      ∀ u, o = some u ↔ raw.val = timeUnitNumber u ⦄ := by
  unfold wire_codec.wire_duration_unit.WireDurationUnit.from_wire
  split <;> simp only [WP.spec_ok] <;> intro t <;> cases t <;>
    simp_all [timeUnitNumber, wire_number_eq, wire_literal_val]

/- Informal: reading what was written gives the unit back. -/
theorem wire_duration_unit_round_trip (u : WireDurationUnit) :
    wire_codec.wire_duration_unit.WireDurationUnit.to_wire u ⦃ n =>
      wire_codec.wire_duration_unit.WireDurationUnit.from_wire n = ok (some u) ⦄ := by
  cases u <;> exact WP.spec_ok _ |>.mpr rfl

/- Informal: exactly 0 and the numbers above 7 are no unit. -/
theorem wire_duration_unit_rejects_iff (raw : U64) :
    wire_codec.wire_duration_unit.WireDurationUnit.from_wire raw = ok none ↔ raw.val = 0 ∨ 8 ≤ raw.val := by
  unfold wire_codec.wire_duration_unit.WireDurationUnit.from_wire
  split <;> simp_all [wire_number_eq, wire_literal_val]
  scalar_tac

/- Informal: a unit has the length that the calendar gives it. -/
@[step]
theorem wire_duration_unit_nanos_spec (u : WireDurationUnit) :
    wire_codec.wire_duration_unit.WireDurationUnit.nanos u ⦃ n => n.val = unitNanos u ⦄ := by
  cases u <;> simp [wire_codec.wire_duration_unit.WireDurationUnit.nanos, unitNanos]

theorem unit_nanos_bounds (u : WireDurationUnit) : 1 ≤ unitNanos u ∧ unitNanos u ≤ 86400000000000 := by
  cases u <;> simp [unitNanos]

/- Informal: the chosen unit divides the length, and no longer unit does. -/
@[step]
theorem wire_duration_unit_largest_exact_spec (nanos : U128) :
    wire_codec.wire_duration_unit.WireDurationUnit.largest_exact nanos ⦃ u =>
      nanos.val % unitNanos u = 0 ∧ ∀ v, nanos.val % unitNanos v = 0 → unitNanos v ≤ unitNanos u ⦄ := by
  unfold wire_codec.wire_duration_unit.WireDurationUnit.largest_exact
  simp only [wire_codec.wire_duration_unit.WireDurationUnit.nanos, bind_ok]
  repeat' first
    | step
    | split
  all_goals
    simp only [WP.spec_ok]
    refine ⟨?_, ?_⟩
    · simp only [unitNanos]; scalar_tac
    · intro v hv
      cases v <;> simp only [unitNanos] at * <;> scalar_tac

/- Informal: a length is read exactly when it is not negative and no longer than Scala's
`FiniteDuration` can be, and then it is the number of units times the length of one. -/
theorem wire_duration_decode_spec (d : WireDuration) :
    wire_codec.wire_duration.WireDuration.decode_to_nanos d ⦃ o =>
      ∀ ns : U64, o = some ns ↔
        (ns.val : Int) = d.value.val * (unitNanos d.unit : Int) ∧ ns.val ≤ longMax ⦄ := by
  have hu := unit_nanos_bounds d.unit
  have hmax : wire_codec.wire_duration.WireDuration.INT64_MAX.val = longMax := by
    rw [long_max_eq]
    simp [wire_codec.wire_duration.WireDuration.INT64_MAX]
  unfold wire_codec.wire_duration.WireDuration.decode_to_nanos
  split
  · rename_i hneg
    simp only [WP.spec_ok]
    intro ns
    have hv : d.value.val < 0 := by scalar_tac
    have : d.value.val * (unitNanos d.unit : Int) < 0 := mul_neg_of_neg_of_pos hv (by exact_mod_cast hu.1)
    simp
    intro h
    scalar_tac
  · rename_i hneg
    have hv : 0 ≤ d.value.val := by scalar_tac
    obtain ⟨ n, hn ⟩ : ∃ n : Nat, (n : Int) = d.value.val := ⟨ _, Int.toNat_of_nonneg hv ⟩
    have hnmax : n ≤ longMax := by rw [long_max_eq]; scalar_tac
    have hprod : n * unitNanos d.unit ≤ U128.max :=
      Nat.le_trans (Nat.mul_le_mul hnmax hu.2) (by rw [long_max_eq]; scalar_tac)
    have hcast : (IScalar.hcast .U128 d.value : U128).val = n := by
      have h := IScalar.hcast_inBounds_spec .U128 d.value (by constructor <;> scalar_tac)
      simp only [lift, WP.spec_ok, ← hn] at h
      exact_mod_cast h
    simp only [lift, bind_ok]
    step as ⟨ len, hlen ⟩
    step as ⟨ nanos, hnanos ⟩
    rw [hcast, hlen] at hnanos
    clear hcast
    rw [← hn]
    split
    · simp only [WP.spec_ok]
      intro ns
      simp
      intro h
      have : ns.val = n * unitNanos d.unit := by exact_mod_cast h
      scalar_tac
    · simp only [WP.spec_ok]
      intro ns
      have hle : nanos.val ≤ longMax := by scalar_tac
      have hc : (UScalar.cast .U64 nanos : U64).val = nanos.val := by
        rw [UScalar.cast_val_eq]
        exact Nat.mod_eq_of_lt (by rw [long_max_eq] at hle; simp; scalar_tac)
      constructor
      · intro h
        simp only [Option.some.injEq] at h
        subst h
        rw [hc, hnanos]
        exact ⟨by push_cast; rfl, hnanos ▸ hle⟩
      · rintro ⟨ h, _ ⟩
        have : ns.val = n * unitNanos d.unit := by exact_mod_cast h
        congr 1
        exact UScalar.eq_of_val_eq (by rw [hc, hnanos, this])

/- Informal: a negative number of units is refused. -/
theorem wire_duration_decode_rejects_negative (d : WireDuration) (h : d.value.val < 0) :
    wire_codec.wire_duration.WireDuration.decode_to_nanos d = ok none := by
  have hlt : d.value < 0#i64 := by scalar_tac
  simp [wire_codec.wire_duration.WireDuration.decode_to_nanos, hlt]

/- Informal: more nanoseconds than `Long.MaxValue` are refused. -/
theorem wire_duration_decode_rejects_overflow (d : WireDuration)
    (h : (longMax : Int) < d.value.val * (unitNanos d.unit : Int)) :
    wire_codec.wire_duration.WireDuration.decode_to_nanos d ⦃ o => o = none ⦄ := by
  apply WP.spec_mono (wire_duration_decode_spec d)
  intro o ho
  cases o with
  | none => rfl
  | some ns =>
    obtain ⟨ h1, h2 ⟩ := (ho ns).mp rfl
    rw [← h1] at h
    exact absurd h2 (Nat.not_le.mpr (by exact_mod_cast h))

/- Informal: a length is written in the longest unit that keeps it exact, and refused exactly when
the number of those units does not fit an `int64`. -/
theorem wire_duration_encode_spec (nanos : U128) :
    wire_codec.wire_duration.WireDuration.encode_nanos nanos ⦃ o =>
      (∀ d, o = some d → d.value.val * (unitNanos d.unit : Int) = nanos.val ∧
        ∀ v, nanos.val % unitNanos v = 0 → unitNanos v ≤ unitNanos d.unit) ∧
      (o = none ↔ ∀ u, nanos.val % unitNanos u = 0 → longMax < nanos.val / unitNanos u) ⦄ := by
  have hmax : wire_codec.wire_duration.WireDuration.INT64_MAX.val = longMax := by
    rw [long_max_eq]
    simp [wire_codec.wire_duration.WireDuration.INT64_MAX]
  unfold wire_codec.wire_duration.WireDuration.encode_nanos
  step as ⟨ unit, hdiv, hlongest ⟩
  have hu := unit_nanos_bounds unit
  step as ⟨ len, hlen ⟩
  step as ⟨ value, hvalue ⟩
  rw [hlen] at hvalue
  split
  · simp only [WP.spec_ok]
    refine ⟨by simp, ?_⟩
    simp only [true_iff]
    intro u hdu
    have hle := Nat.div_le_div_left (a := nanos.val) (hlongest u hdu) (unit_nanos_bounds u).1
    scalar_tac
  · have hfit : value.val ≤ longMax := by scalar_tac
    have hc : (UScalar.hcast .I64 value : I64).val = value.val := by
      have h := UScalar.hcast_inBounds_spec .I64 value (by rw [long_max_eq] at hfit; scalar_tac)
      simpa [lift] using h
    simp only [lift, bind_ok, WP.spec_ok]
    refine ⟨?_, ?_⟩
    · intro d hd
      simp only [Option.some.injEq] at hd
      subst hd
      refine ⟨?_, hlongest⟩
      simp only [hc, hvalue]
      exact_mod_cast Nat.div_mul_cancel (Nat.dvd_of_mod_eq_zero hdiv)
    · simp only [reduceCtorEq, false_iff, not_forall]
      exact ⟨ unit, hdiv, by rw [← hvalue]; exact Nat.not_lt.mpr hfit ⟩

/- Informal: every length that a Scala `FiniteDuration` can have is written, and read back unchanged. -/
theorem wire_duration_encode_decode_round_trip (nanos : U128) (h : nanos.val ≤ longMax) :
    wire_codec.wire_duration.WireDuration.encode_nanos nanos ⦃ o => ∃ d, o = some d ∧
      wire_codec.wire_duration.WireDuration.decode_to_nanos d ⦃ back =>
        ∃ ns, back = some ns ∧ ns.val = nanos.val ⦄ ⦄ := by
  apply WP.spec_mono (wire_duration_encode_spec nanos)
  rintro o ⟨ hsome, hnone ⟩
  cases o with
  | none =>
    have := hnone.mp rfl .Nanoseconds (by simp [unitNanos, Nat.mod_one])
    simp [unitNanos] at this
    exact absurd h (Nat.not_le.mpr this)
  | some d =>
    refine ⟨ d, rfl, ?_ ⟩
    obtain ⟨ hd, _ ⟩ := hsome d rfl
    apply WP.spec_mono (wire_duration_decode_spec d)
    intro back hback
    have hb : nanos.val < 2 ^ 64 := by rw [long_max_eq] at h; scalar_tac
    refine ⟨ UScalar.ofNatCore nanos.val hb, (hback _).mpr ?_, by simp ⟩
    simp [hd, h]

/- Informal: a longer length may still be written, in a large unit, but it is never read back. -/
theorem wire_duration_long_length_is_refused (nanos : U128) (h : longMax < nanos.val) :
    wire_codec.wire_duration.WireDuration.encode_nanos nanos ⦃ o => ∀ d, o = some d →
      wire_codec.wire_duration.WireDuration.decode_to_nanos d ⦃ back => back = none ⦄ ⦄ := by
  apply WP.spec_mono (wire_duration_encode_spec nanos)
  rintro o ⟨ hsome, _ ⟩ d hd
  apply wire_duration_decode_rejects_overflow
  rw [(hsome d hd).1]
  exact_mod_cast h

/-! ### Table versions -/

/-- The JVM's `int` in a varint: its low 32 bits in two's complement. -/
def jvmInt (raw : Nat) : Int :=
  if raw % 2 ^ 32 < 2 ^ 31 then (raw % 2 ^ 32 : Nat) else (raw % 2 ^ 32 : Nat) - 2 ^ 32

/- Informal: a version is written as the `uint32` that has the bits of the JVM's `int`: the number
itself, or `2^32` more when it is negative. -/
theorem compression_table_version_to_wire_spec (v : CompressionTableVersion) :
    wire_codec.compression_table_version.CompressionTableVersion.to_wire v ⦃ raw =>
      (raw.val : Int) = if 0 ≤ v.value.val then v.value.val else v.value.val + 2 ^ 32 ⦄ := by
  have hlo : -128 ≤ v.value.val := by scalar_tac
  have hhi : v.value.val ≤ 127 := by scalar_tac
  simp only [wire_codec.compression_table_version.CompressionTableVersion.to_wire, lift, bind_ok, WP.spec_ok]
  simp [IScalar.hcast_val_eq, UScalar.cast_val_eq]
  split <;> scalar_tac

theorem jvm_int_cast (raw : U64) :
    (UScalar.hcast .I32 (UScalar.cast .U32 raw : U32) : I32).val = jvmInt raw.val := by
  have hlt := Nat.mod_lt raw.val (by decide : 0 < 2 ^ 32)
  simp only [UScalar.hcast_val_eq, UScalar.cast_val_eq, jvmInt, Int.bmod]
  simp
  split <;> split <;> scalar_tac

/- Informal: a varint is read as a version exactly when the `int` in it is a `Byte` with that value. -/
theorem compression_table_version_from_wire_spec (raw : U64) :
    wire_codec.compression_table_version.CompressionTableVersion.from_wire raw ⦃ o =>
      ∀ v, o = some v ↔ v.value.val = jvmInt raw.val ⦄ := by
  have hint := jvm_int_cast raw
  have hmin : (IScalar.cast .I32 core.num.I8.MIN : I32).val = -128 := by decide
  have hmax : (IScalar.cast .I32 core.num.I8.MAX : I32).val = 127 := by decide
  simp only [wire_codec.compression_table_version.CompressionTableVersion.from_wire, lift, bind_ok]
  generalize (UScalar.hcast .I32 (UScalar.cast .U32 raw : U32) : I32) = version at *
  split
  · simp only [WP.spec_ok]
    intro v
    simp
    scalar_tac
  · split
    · simp only [WP.spec_ok]
      intro v
      simp
      scalar_tac
    · have hc : (IScalar.cast .I8 version : I8).val = version.val := by
        have h := IScalar.cast_inBounds_spec .I8 version (by constructor <;> scalar_tac)
        simpa [lift] using h
      simp only [WP.spec_ok]
      intro v
      constructor
      · intro h
        simp only [Option.some.injEq] at h
        subst h
        rw [hc, hint]
      · intro h
        cases v
        simp only [Option.some.injEq, wire_codec.compression_table_version.CompressionTableVersion.mk.injEq]
        exact IScalar.eq_of_val_eq (by rw [hc, hint, h])

/- Informal: every version is read back as itself. -/
theorem compression_table_version_round_trip (v : CompressionTableVersion) :
    wire_codec.compression_table_version.CompressionTableVersion.to_wire v ⦃ raw =>
      wire_codec.compression_table_version.CompressionTableVersion.from_wire raw ⦃ o => o = some v ⦄ ⦄ := by
  apply WP.spec_mono (compression_table_version_to_wire_spec v)
  intro raw hraw
  apply WP.spec_mono (compression_table_version_from_wire_spec raw)
  intro o ho
  refine (ho v).mpr ?_
  have hlo : -128 ≤ v.value.val := by scalar_tac
  have hhi : v.value.val ≤ 127 := by scalar_tac
  simp only [jvmInt]
  split at hraw <;> split <;> scalar_tac

/- Informal: a varint is refused exactly when the `int` in it is not a `Byte`. -/
theorem compression_table_version_rejects_iff (raw : U64) :
    wire_codec.compression_table_version.CompressionTableVersion.from_wire raw ⦃ o =>
      o = none ↔ jvmInt raw.val < -128 ∨ 127 < jvmInt raw.val ⦄ := by
  apply WP.spec_mono (compression_table_version_from_wire_spec raw)
  intro o ho
  cases o with
  | none =>
    simp only [true_iff]
    by_contra hin
    have hb : -128 ≤ jvmInt raw.val ∧ jvmInt raw.val ≤ 127 := by constructor <;> scalar_tac
    have hv := (ho ⟨ IScalar.ofIntCore (jvmInt raw.val) (by simpa using by constructor <;> scalar_tac) ⟩).mpr (by simp)
    exact absurd hv (by simp)
  | some v =>
    have hv := (ho v).mp rfl
    simp only [reduceCtorEq, false_iff]
    scalar_tac

end RemoteDomain.WireCodecProofs
