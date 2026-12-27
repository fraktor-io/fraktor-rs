/-
Proofs about `PayloadSizeReport::of`
(`crates/remote/kernel-domain/src/logging_remote_instrument/payload_size_report.rs`, #3248) against
the Spec translated from
`crates/remote/kernel/specs/interface/logging_remote_instrument_contract.qnt`.
Every theorem covers all `i32` thresholds, maxima and sizes, the negative ones and both ends included.

| `logging_remote_instrument_contract.qnt` | theorem |
|---|---|
| `entryFor`, `maximumAfter`, `told` | `report_refines` |
| `smallMessagesAreSilent` | `silent_below_the_threshold` |
| `firstLargeMessageIsLogged` | `first_iff_no_maximum_and_threshold_reached` |
| `onlyAGrowthIsLoggedAgain` | `new_maximum_iff_above_the_known_one`, `silent_within_ten_percent` |
-/
import LoggingRemoteInstrument.Funs
import LoggingRemoteInstrument.Spec

namespace LoggingRemoteInstrument.Proofs

open Aeneas Aeneas.Std Result fraktor_remote_kernel_domain

abbrev Report := logging_remote_instrument.payload_size_report.PayloadSizeReport

/-- `of` ends without a panic and with `report`. -/
def Reports (threshold : I32) (known : Option I32) (size : I32) (report : Report) : Prop :=
  logging_remote_instrument.payload_size_report.PayloadSizeReport.of threshold known size = ok report

/-- Abstraction from the extracted report to `Spec.Entry`. -/
def absEntry : Report → Spec.Entry
  | .Silent => .silent
  | .First _ => .payloadSize
  | .NewMaximum _ => .newMaximumPayloadSize

/-- The maximum of the class after the report: a silent one leaves `known` as it is. -/
def maximumOf (known : Option I32) : Report → Option I32
  | .Silent => known
  | .First maximum => some maximum
  | .NewMaximum maximum => some maximum

private theorem saturating_add_val (x y : I32) :
    (core.num.I32.saturating_add x y).val = max I32.min (min I32.max (x.val + y.val)) := by
  simp only [core.num.I32.saturating_add, IScalar.saturating_add, IScalar.val, BitVec.toInt_ofInt]
  simp only [IScalar.min, IScalar.max, IScalarTy.numBits, I32.min, I32.max, I32.numBits]
  apply Int.bmod_eq_of_le <;> grind

/- Informal: a tenth of the size has the sign of the size, so that cutting off the fraction of the tenth
or of the sum is the same. -/
private theorem maximum_after_spec (size : I32) :
    ∃ maximum : I32,
      logging_remote_instrument.payload_size_report.PayloadSizeReport.maximum_after size =
        ok maximum ∧ maximum.val = Spec.maximumAfter size.val := by
  unfold logging_remote_instrument.payload_size_report.PayloadSizeReport.maximum_after
  obtain ⟨tenth, htenth, hval⟩ :=
    IScalar.div_spec (x := size) (y := 10#i32) (by simp) (by simp)
  refine ⟨core.num.I32.saturating_add size tenth, by simp [htenth], ?_⟩
  rw [saturating_add_val, hval]
  have hsum : size.val + size.val.tdiv 10 = (size.val * 11).tdiv 10 := by
    rcases Int.le_total 0 size.val with h | h
    · rw [Int.tdiv_eq_ediv_of_nonneg h, Int.tdiv_eq_ediv_of_nonneg (by grind)]
      grind
    · obtain ⟨n, hn⟩ : ∃ n : Int, size.val = -n := ⟨-size.val, by grind⟩
      have hpos : 0 ≤ n := by grind
      rw [hn, Int.neg_mul, Int.neg_tdiv, Int.neg_tdiv, Int.tdiv_eq_ediv_of_nonneg hpos,
        Int.tdiv_eq_ediv_of_nonneg (by grind)]
      grind
  simp only [Spec.maximumAfter, Spec.intMin, Spec.intMax]
  have hten : (10#i32 : I32).val = 10 := by simp
  rw [hten, hsum]
  simp [I32.min, I32.max, I32.numBits]

/- Informal: both sides ask the same two questions, and `maximum_after_spec` gives the new maximum. -/
theorem report_refines (threshold : I32) (known : Option I32) (size : I32) :
    ∃ report, Reports threshold known size report ∧
      absEntry report = Spec.entryFor threshold.val (known.map (·.val)) size.val ∧
      (maximumOf known report).map (·.val) =
        Spec.maximumThen (known.map (·.val)) size.val (absEntry report) := by
  obtain ⟨maximum, hmax, hval⟩ := maximum_after_spec size
  unfold Reports logging_remote_instrument.payload_size_report.PayloadSizeReport.of
  by_cases hsmall : size.val < threshold.val
  · refine ⟨.Silent, ?_, ?_, ?_⟩ <;>
      simp [absEntry, maximumOf, Spec.entryFor, Spec.maximumThen, hsmall]
  · cases known with
    | none =>
      refine ⟨.First maximum, ?_, ?_, ?_⟩ <;>
        simp [absEntry, maximumOf, Spec.entryFor, Spec.maximumThen, hsmall, hmax, hval]
    | some before =>
      by_cases hgrows : size.val > before.val
      · refine ⟨.NewMaximum maximum, ?_, ?_, ?_⟩ <;>
          simp [absEntry, maximumOf, Spec.entryFor, Spec.maximumThen, hsmall, hgrows, hmax, hval]
      · refine ⟨.Silent, ?_, ?_, ?_⟩ <;>
          simp [absEntry, maximumOf, Spec.entryFor, Spec.maximumThen, hsmall, hgrows]

/-- What is known of the one report that `of` gives. -/
private theorem entry_of_report {threshold : I32} {known : Option I32} {size : I32} {report : Report}
    (h : Reports threshold known size report) :
    absEntry report = Spec.entryFor threshold.val (known.map (·.val)) size.val ∧
      (maximumOf known report).map (·.val) =
        Spec.maximumThen (known.map (·.val)) size.val (absEntry report) := by
  obtain ⟨other, hother, hentry⟩ := report_refines threshold known size
  have heq : other = report := by
    unfold Reports at h hother
    rw [h] at hother
    simpa using hother.symm
  exact heq ▸ hentry

/- Informal: `size >= logFrameSizeExceeding` guards everything (`RemoteInstrument.scala:135`). -/
theorem silent_below_the_threshold (threshold : I32) (known : Option I32) (size : I32)
    (hsmall : size.val < threshold.val) : Reports threshold known size .Silent := by
  obtain ⟨report, hreport, hentry, _⟩ := report_refines threshold known size
  simp only [Spec.entryFor, hsmall, ↓reduceIte] at hentry
  cases report <;> simp_all [absEntry]

/- Informal: `Payload size` is logged when the class has no maximum yet
(`RemoteInstrument.scala:146-148`), and the threshold itself is large enough. -/
theorem first_iff_no_maximum_and_threshold_reached (threshold : I32) (known : Option I32)
    (size : I32) :
    (∃ maximum, Reports threshold known size (.First maximum)) ↔
      known = none ∧ threshold.val ≤ size.val := by
  obtain ⟨report, hreport, hentry, _⟩ := report_refines threshold known size
  constructor
  · rintro ⟨maximum, h⟩
    have hfirst := (entry_of_report h).1
    cases known <;> simp only [absEntry, Spec.entryFor, Option.map] at hfirst <;> grind
  · rintro ⟨rfl, hlarge⟩
    have hnot : ¬ size.val < threshold.val := by grind
    simp only [Spec.entryFor, Option.map, hnot, ↓reduceIte] at hentry
    cases report with
    | First maximum => exact ⟨maximum, hreport⟩
    | Silent => simp [absEntry] at hentry
    | NewMaximum _ => simp [absEntry] at hentry

/- Informal: `New maximum payload size` needs a size strictly above the maximum of the class
(`RemoteInstrument.scala:150-152`). -/
theorem new_maximum_iff_above_the_known_one (threshold : I32) (known : Option I32) (size : I32) :
    (∃ maximum, Reports threshold known size (.NewMaximum maximum)) ↔
      ∃ before, known = some before ∧ before.val < size.val ∧ threshold.val ≤ size.val := by
  obtain ⟨report, hreport, hentry, _⟩ := report_refines threshold known size
  constructor
  · rintro ⟨maximum, h⟩
    have hnew := (entry_of_report h).1
    cases known <;> simp only [absEntry, Spec.entryFor, Option.map] at hnew <;> grind
  · rintro ⟨before, rfl, hgrows, hlarge⟩
    have hnot : ¬ size.val < threshold.val := by grind
    simp only [Spec.entryFor, Option.map, hnot, gt_iff_lt, hgrows, ↓reduceIte] at hentry
    cases report with
    | NewMaximum maximum => exact ⟨maximum, hreport⟩
    | Silent => simp [absEntry] at hentry
    | First _ => simp [absEntry] at hentry

/- Informal: "Maximum detected size per message type is logged once, with an increase threshold of 10%"
(`remote/src/main/resources/reference.conf:871-876`). The kept maximum is the largest integer that is at
most 10% above the logged size, or the largest `Int`. -/
theorem silent_within_ten_percent (threshold : I32) (known : Option I32) (logged next : I32)
    (report : Report) (h : Reports threshold known logged report) (htold : report ≠ .Silent)
    (hnext : 10 * next.val ≤ 11 * logged.val) :
    Reports threshold (maximumOf known report) next .Silent := by
  have hmax := (entry_of_report h).2
  obtain ⟨maximum, hsome⟩ : ∃ maximum, maximumOf known report = some maximum := by
    cases report <;> simp_all [maximumOf]
  have hval : maximum.val = Spec.maximumAfter logged.val := by
    rw [hsome] at hmax
    cases report <;> simp_all [absEntry, Spec.maximumThen]
  obtain ⟨second, hsecond, hentry, _⟩ := report_refines threshold (some maximum) next
  have hwithin : next.val ≤ maximum.val := by
    have hbound : next.val ≤ 2147483647 := by scalar_tac
    have htenths : next.val ≤ (logged.val * 11).tdiv 10 := by
      rcases Int.le_total 0 logged.val with hpos | hneg
      · rw [Int.tdiv_eq_ediv_of_nonneg (by grind)]
        grind
      · obtain ⟨n, hn⟩ : ∃ n : Int, logged.val = -n := ⟨-logged.val, by grind⟩
        rw [hn, Int.neg_mul, Int.neg_tdiv, Int.tdiv_eq_ediv_of_nonneg (by grind)]
        grind
    rw [hval]
    simp only [Spec.maximumAfter, Spec.intMin, Spec.intMax]
    grind
  rw [hsome]
  have hnot : ¬ next.val > maximum.val := by grind
  simp only [Spec.entryFor, Option.map, hnot, ↓reduceIte, ite_self] at hentry
  cases second <;> simp_all [absEntry]

end LoggingRemoteInstrument.Proofs
