import StreamDomain.Types
import StreamDomain.Funs
import StreamDomain.TimerNumbers

/-
How the fanout ring buffer finds its oldest reader, stated from Apache Pekko v2.0.0
(`ResizableMultiReaderRingBuffer.scala:51-53,89-92,145-165`) and from
`crates/stream/kernel/specs/impl/ring_buffer_readers_impl.qnt`, and proved over every count and every
list of cursors.

| Theorem | Quint spec | Quint invariant / action / operator |
|---|---|---|
| `readers_join_follows_the_model` | `crates/stream/kernel/specs/impl/ring_buffer_readers_impl.qnt` | `counted`, `join` |
| `readers_join_at_the_limit_is_unknown` | `crates/stream/kernel/specs/impl/ring_buffer_readers_impl.qnt` | none, `usize` is bounded |
| `readers_leave_follows_the_model` | `crates/stream/kernel/specs/impl/ring_buffer_readers_impl.qnt` | `isLast`, `oneLess`, `leftReadIx` |
| `readers_leave_scans_iff_unknown_zero_or_one` | `crates/stream/kernel/specs/impl/ring_buffer_readers_impl.qnt` | `isLast` |
| `readers_join_keeps_the_count_exact` | `crates/stream/kernel/specs/impl/ring_buffer_readers_impl.qnt` | `countIsExact` |
| `readers_leave_keeps_the_count_exact` | `crates/stream/kernel/specs/impl/ring_buffer_readers_impl.qnt` | `countIsExact`, `leftReadIx` |
| `readers_leave_scans_only_after_the_last` | `crates/stream/kernel/specs/impl/ring_buffer_readers_impl.qnt` | `invariant`, `leftReadIx` |
| `oldest_scan_finds_the_minimum_and_its_readers` | `crates/stream/kernel/specs/impl/ring_buffer_readers_impl.qnt` | `scanned`, `countIsExact` |
-/

namespace StreamDomain.Proofs

open Aeneas Aeneas.Std Result fraktor_stream_domain

abbrev ReadersAtReadIx := buffer.readers_at_read_ix.ReadersAtReadIx
abbrev OldestReaders := buffer.oldest_readers.OldestReaders

/-- `type Count = Unknown | Known(int)` of the Quint spec (`readersAtReadIx`, `:51-53`). -/
inductive ModelCount where
  | unknown
  | known (readers : Nat)

/-- The count of the model that a Rust count stands for. -/
def modelCount : ReadersAtReadIx → ModelCount
  | .Unknown => .unknown
  | .Known readers => .known readers.val

/-- `counted` of the Quint spec: `if (readersAtReadIx >= 0) readersAtReadIx += 1` (`:91`). -/
def ModelCount.counted : ModelCount → ModelCount
  | .unknown => .unknown
  | .known n => .known (n + 1)

/-- `isLast` of the Quint spec: the negation of `readersAtReadIx > 1` (`:146`). -/
def ModelCount.isLast : ModelCount → Prop
  | .unknown => True
  | .known n => n ≤ 1

/-- `oneLess` of the Quint spec: `readersAtReadIx -= 1` (`:146`). -/
def ModelCount.oneLess : ModelCount → ModelCount
  | .unknown => .unknown
  | .known n => .known (n - 1)

/-- `countIsExact` of the Quint spec: a known count is the number of cursors at `readIx`. -/
def CountIsExact (count : ReadersAtReadIx) (cursors : List U64) (readIx : U64) : Prop :=
  match count with
  | .Unknown => True
  | .Known readers => readers.val = cursors.count readIx

/-- The largest `usize` that the extracted code compares with is the largest value of the type. -/
theorem usize_max_val : core.num.Usize.MAX.val = Usize.max := by
  simp [core.num.Usize.MAX, Usize.max]

/- Informal: a joining reader raises a known count by one and leaves an unknown one unknown
(`:89-92`), for every count that has a successor in `usize`. -/
theorem readers_join_follows_the_model (count : ReadersAtReadIx)
    (h : count ≠ .Known core.num.Usize.MAX) :
    ∃ after, buffer.readers_at_read_ix.ReadersAtReadIx.join count = ok after ∧
      modelCount after = (modelCount count).counted := by
  cases count with
  | Unknown => exact ⟨.Unknown, rfl, rfl⟩
  | Known readers =>
    have hne : readers.val ≠ Usize.max := fun hv =>
      h (congrArg _ (UScalar.eq_of_val_eq (hv.trans usize_max_val.symm)))
    have hlt : readers < core.num.Usize.MAX := by
      have := usize_max_val
      scalar_tac
    obtain ⟨i, hi, hv⟩ := ok_of_spec (Usize.add_spec (x := readers) (y := 1#usize) (by scalar_tac))
    refine ⟨.Known i, ?_, ?_⟩
    · simp [buffer.readers_at_read_ix.ReadersAtReadIx.join, hlt, hi]
    · simp only [modelCount, ModelCount.counted, ModelCount.known.injEq]
      scalar_tac

/- Informal: the one count without a successor becomes unknown, so the next departure scans instead of
trusting a wrong count. -/
theorem readers_join_at_the_limit_is_unknown :
    buffer.readers_at_read_ix.ReadersAtReadIx.join (.Known core.num.Usize.MAX) = ok .Unknown := by
  simp [buffer.readers_at_read_ix.ReadersAtReadIx.join]

/- Informal: `if (readersAtReadIx > 1) readersAtReadIx -= 1 else scan` (`:145-147`), for every count.
`none` is the scan. -/
theorem readers_leave_follows_the_model (count : ReadersAtReadIx) :
    ∃ after, buffer.readers_at_read_ix.ReadersAtReadIx.leave count = ok after ∧
      (after = none ↔ (modelCount count).isLast) ∧
      ∀ remaining, after = some remaining → modelCount remaining = (modelCount count).oneLess := by
  cases count with
  | Unknown => exact ⟨none, rfl, by simp [modelCount, ModelCount.isLast], by simp⟩
  | Known readers =>
    by_cases h : readers > 1#usize
    · obtain ⟨i, hi, hv⟩ := ok_of_spec (Usize.sub_spec (x := readers) (y := 1#usize) (by scalar_tac))
      refine ⟨some (.Known i), ?_, ?_, ?_⟩
      · simp [buffer.readers_at_read_ix.ReadersAtReadIx.leave, h, hi]
      · simp only [reduceCtorEq, modelCount, ModelCount.isLast, false_iff]
        scalar_tac
      · rintro _ ⟨rfl⟩
        simp only [modelCount, ModelCount.oneLess, ModelCount.known.injEq]
        scalar_tac
    · refine ⟨none, ?_, ?_, by simp⟩
      · simp [buffer.readers_at_read_ix.ReadersAtReadIx.leave, h]
      · simp only [modelCount, ModelCount.isLast, true_iff]
        scalar_tac

/- Informal: a departure scans exactly when the count is unknown, zero or one. With two or more
readers it never does (`:146`). -/
theorem readers_leave_scans_iff_unknown_zero_or_one (count : ReadersAtReadIx) :
    buffer.readers_at_read_ix.ReadersAtReadIx.leave count = ok none ↔
      count = .Unknown ∨ count = .Known 0#usize ∨ count = .Known 1#usize := by
  obtain ⟨after, he, hn, -⟩ := readers_leave_follows_the_model count
  rw [he, Result.ok.injEq, hn]
  cases count with
  | Unknown => simp [modelCount, ModelCount.isLast]
  | Known readers =>
    simp only [modelCount, ModelCount.isLast, reduceCtorEq, false_or,
      buffer.readers_at_read_ix.ReadersAtReadIx.Known.injEq]
    constructor
    · intro h
      rcases Nat.le_one_iff_eq_zero_or_eq_one.mp h with h | h
      · exact Or.inl (UScalar.eq_of_val_eq h)
      · exact Or.inr (UScalar.eq_of_val_eq h)
    · rintro (rfl | rfl) <;> decide

/- Informal: a reader joins at `readIx` (`cursor.cursor = readIx`, `:90`), and an exact count stays
exact, also at the limit of `usize`. -/
theorem readers_join_keeps_the_count_exact (count : ReadersAtReadIx) (cursors : List U64) (readIx : U64)
    (h : CountIsExact count cursors readIx) :
    ∃ after, buffer.readers_at_read_ix.ReadersAtReadIx.join count = ok after ∧
      CountIsExact after (readIx :: cursors) readIx := by
  by_cases hm : count = .Known core.num.Usize.MAX
  · subst hm
    exact ⟨.Unknown, readers_join_at_the_limit_is_unknown, trivial⟩
  · obtain ⟨after, he, ha⟩ := readers_join_follows_the_model count hm
    refine ⟨after, he, ?_⟩
    cases count <;> cases after <;> simp_all [modelCount, ModelCount.counted, CountIsExact]

/- Informal: a reader leaves `readIx`, and `others` are the cursors that stay where they are. If the
buffer does not scan, the new count is exact for them. -/
theorem readers_leave_keeps_the_count_exact (count : ReadersAtReadIx) (others : List U64) (readIx : U64)
    (h : CountIsExact count (readIx :: others) readIx) (remaining : ReadersAtReadIx)
    (e : buffer.readers_at_read_ix.ReadersAtReadIx.leave count = ok (some remaining)) :
    CountIsExact remaining others readIx := by
  obtain ⟨after, he, -, hr⟩ := readers_leave_follows_the_model count
  rw [he, Result.ok.injEq] at e
  have hm := hr remaining e
  cases count <;> cases remaining <;>
    simp_all [modelCount, ModelCount.oneLess, CountIsExact]

/- Informal: with an exact and known count, the buffer scans if and only if no other reader is at
`readIx`: it never frees an element that a reader there still needs, and it never overlooks the last
one that leaves (`:148-149`). -/
theorem readers_leave_scans_only_after_the_last (readers : Usize) (others : List U64) (readIx : U64)
    (h : CountIsExact (.Known readers) (readIx :: others) readIx) :
    buffer.readers_at_read_ix.ReadersAtReadIx.leave (.Known readers) = ok none ↔ readIx ∉ others := by
  obtain ⟨after, he, hn, -⟩ := readers_leave_follows_the_model (.Known readers)
  rw [he, Result.ok.injEq, hn]
  simp only [CountIsExact, List.count_cons_self] at h
  rw [← List.count_eq_zero]
  simp only [modelCount, ModelCount.isLast, h]
  exact ⟨fun hc => Nat.le_zero.mp (Nat.le_of_succ_le_succ hc), fun hc => by rw [hc]⟩

/-- The scan of `update_read_ix`: one visit for each cursor (`:150-160`). -/
def scanFrom (oldest : OldestReaders) : List U64 → Result OldestReaders
  | [] => ok oldest
  | cursor :: rest => do
    let next ← buffer.oldest_readers.OldestReaders.visit oldest cursor
    scanFrom next rest

/-- A scan that has seen the cursors `seen` goes on through `rest`. -/
theorem scan_from_extends (writeIx : U64) (rest seen : List U64) (oldest : OldestReaders)
    (hle : ∀ c ∈ seen, oldest.position.val ≤ c.val) (hw : oldest.position.val ≤ writeIx.val)
    (hmem : oldest.position = writeIx ∨ oldest.position ∈ seen)
    (hcount : oldest.readers.val = seen.count oldest.position)
    (hlen : (seen ++ rest).length ≤ Usize.max) :
    ∃ r, scanFrom oldest rest = ok r ∧
      (∀ c ∈ seen ++ rest, r.position.val ≤ c.val) ∧ r.position.val ≤ writeIx.val ∧
      (r.position = writeIx ∨ r.position ∈ seen ++ rest) ∧
      r.readers.val = (seen ++ rest).count r.position := by
  induction rest generalizing seen oldest with
  | nil => exact ⟨oldest, rfl, by simpa using hle, hw, by simpa using hmem, by simpa using hcount⟩
  | cons cursor rest ih =>
    have happ : seen ++ cursor :: rest = (seen ++ [cursor]) ++ rest := by simp
    rw [happ] at hlen ⊢
    have hcl : seen.count oldest.position ≤ seen.length := List.count_le_length
    have hsl : seen.length + 1 ≤ Usize.max := by
      simp only [List.length_append, List.length_cons, List.length_nil] at hlen
      exact Nat.le_trans (Nat.le_add_right _ rest.length) (by simpa using hlen)
    have step : ∀ next, buffer.oldest_readers.OldestReaders.visit oldest cursor = ok next →
        scanFrom oldest (cursor :: rest) = scanFrom next rest := fun next hv => by simp [scanFrom, hv]
    by_cases hlt : cursor < oldest.position
    · have hnot : cursor ∉ seen := fun hc => by
        have := hle cursor hc
        scalar_tac
      rw [step { position := cursor, readers := 1#usize }
        (by simp [buffer.oldest_readers.OldestReaders.visit, hlt])]
      refine ih _ _ ?_ ?_ ?_ ?_ hlen
      · intro c hc
        rcases List.mem_append.mp hc with hc | hc
        · have := hle c hc
          simp only
          scalar_tac
        · rw [List.mem_singleton.mp hc]
      · simp only
        scalar_tac
      · exact Or.inr (by simp)
      · simp [List.count_append, List.count_eq_zero.mpr hnot]
    · by_cases heq : cursor = oldest.position
      · obtain ⟨i, hi, hv⟩ :=
          ok_of_spec (Usize.add_spec (x := oldest.readers) (y := 1#usize) (by scalar_tac))
        rw [step { oldest with readers := i }
          (by simp [buffer.oldest_readers.OldestReaders.visit, heq, hi])]
        rw [heq] at hlen ⊢
        refine ih _ _ ?_ hw ?_ ?_ hlen
        · intro c hc
          rcases List.mem_append.mp hc with hc | hc
          · exact hle c hc
          · simp_all
        · exact Or.inr (by simp)
        · simp only [List.count_append, List.count_singleton_self]
          scalar_tac
      · rw [step oldest (by simp [buffer.oldest_readers.OldestReaders.visit, hlt, heq])]
        refine ih _ _ ?_ hw ?_ ?_ hlen
        · intro c hc
          rcases List.mem_append.mp hc with hc | hc
          · exact hle c hc
          · simp only [List.mem_singleton] at hc
            subst hc
            scalar_tac
        · exact hmem.imp id (fun hc => List.mem_append.mpr (Or.inl hc))
        · simp [List.count_append, hcount, heq]

/- Informal: over all cursors, in any order, a scan returns the least of `writeIx` and the cursors as the
new `readIx`, and the exact count of the readers there (`minCursor`, `:150-162`). A list of cursors in
memory is never longer than `usize` can count. -/
theorem oldest_scan_finds_the_minimum_and_its_readers (writeIx : U64) (cursors : List U64)
    (h : cursors.length ≤ Usize.max) :
    ∃ start oldest readIx count,
      buffer.oldest_readers.OldestReaders.new writeIx = ok start ∧ scanFrom start cursors = ok oldest ∧
      buffer.oldest_readers.OldestReaders.impl.position oldest = ok readIx ∧
      buffer.oldest_readers.OldestReaders.count oldest = ok (.Known count) ∧
      readIx.val ≤ writeIx.val ∧ (∀ c ∈ cursors, readIx.val ≤ c.val) ∧
      (readIx = writeIx ∨ readIx ∈ cursors) ∧ CountIsExact (.Known count) cursors readIx := by
  obtain ⟨r, he, hle, hw, hmem, hcount⟩ :=
    scan_from_extends writeIx cursors [] { position := writeIx, readers := 0#usize }
      (by simp) (Nat.le_refl _) (Or.inl rfl) (by simp) (by simpa using h)
  simp only [List.nil_append] at hle hmem hcount
  exact ⟨_, r, r.position, r.readers, rfl, he, rfl, rfl, hw, hle, hmem, hcount⟩

end StreamDomain.Proofs
