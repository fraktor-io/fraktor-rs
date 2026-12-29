-- SPDX-License-Identifier: Apache-2.0
import ConfigLiteral.Proofs

/-! Formal proofs for `fraktor-config-domain::literal::QuoteDecision` (#1024).

The statements come from Lightbend `config` v1.4.9: `HOCON.md:242-251` and `HOCON.md:265-268` say what may start,
continue, and end an unquoted string, and `HOCON.md:483-485` that a dot separates path segments.

Outline of `needs_quotes_iff_unsafe`: an ASCII separator after the text changes no decision about a place inside
the text, because it completes neither a keyword nor a `//` nor a UTF-8 sequence. So the scan of the document takes
the steps that the scan of the text alone takes, and the separator itself ends it. -/

open Aeneas Aeneas.Std Result

namespace fraktor_config_domain
open literal.keyword_prefix literal.number_shape literal.quote_decision literal.unquoted_rule text.char_class

/-- A byte that ends every token: a comma, a newline, `]`, or `}`. -/
abbrev Separator (b : Std.U8) : Prop := b = 44#u8 ∨ b = 10#u8 ∨ b = 93#u8 ∨ b = 125#u8

/-- `doc` holds `text` at its start, and nothing, a comma, a newline, `]`, or `}` comes next. -/
def ReadsFirst (text doc : Slice Std.U8) : Prop :=
  ∃ rest : List Std.U8, doc.val = text.val ++ rest ∧ ∀ b ∈ rest.head?, Separator b

private theorem length_le {text doc : Slice Std.U8} (h : ReadsFirst text doc) :
    text.val.length ≤ doc.val.length := by
  obtain ⟨rest, hd, _⟩ := h
  simp [hd]

private theorem get_text {text doc : Slice Std.U8} (h : ReadsFirst text doc) (i : Nat)
    (hi : i < text.val.length) (hd : i < doc.val.length) : doc.val[i]'hd = text.val[i]'hi := by
  obtain ⟨rest, he, _⟩ := h
  simp only [he, List.getElem_append_left hi]

private theorem get_end {text doc : Slice Std.U8} (h : ReadsFirst text doc)
    (hd : text.val.length < doc.val.length) : Separator (doc.val[text.val.length]'hd) := by
  obtain ⟨rest, he, hs⟩ := h
  cases rest with
  | nil => simp [he] at hd
  | cons b more => simpa [he] using hs b (by simp)

private theorem index_text {text doc : Slice Std.U8} (h : ReadsFirst text doc) (i : Std.Usize)
    (hi : i.val < text.val.length) : Slice.index_usize doc i = Slice.index_usize text i := by
  have hd : i.val < doc.val.length := Nat.lt_of_lt_of_le hi (length_le h)
  rw [idx_ok_nat doc i _ rfl hd, idx_ok_nat text i _ rfl hi, get_text h i.val hi hd]

private theorem decode_loop_inside {text doc : Slice Std.U8} (h : ReadsFirst text doc) (index len : Std.Usize)
    (hin : index.val + len.val ≤ text.val.length) :
    ∀ (k : Nat) (cp : Std.U32) (off : Std.Usize), off.val + k = len.val →
      UnquotedRule.decode_utf8_at_loop doc index len cp off =
        UnquotedRule.decode_utf8_at_loop text index len cp off := by
  intro k
  induction k with
  | zero =>
    intro cp off ho
    have hnot : ¬ (off < len) := by scalar_tac
    rw [UnquotedRule.decode_utf8_at_loop, UnquotedRule.decode_utf8_at_loop]
    simp only [hnot, ↓reduceIte]
  | succ k ih =>
    intro cp off ho
    have hlt : off < len := by scalar_tac
    obtain ⟨i, hi, hiv⟩ := ok_of_spec (Std.Usize.add_spec (x := index) (y := off) (by scalar_tac))
    obtain ⟨off1, ho1, hov⟩ := ok_of_spec (Std.Usize.add_spec (x := off) (y := 1#usize) (by scalar_tac))
    rw [UnquotedRule.decode_utf8_at_loop, UnquotedRule.decode_utf8_at_loop]
    simp only [hlt, ↓reduceIte, hi, ho1, bind_ok, index_text h i (by scalar_tac)]
    have hrec : ∀ cp1, UnquotedRule.decode_utf8_at_loop doc index len cp1 off1 =
        UnquotedRule.decode_utf8_at_loop text index len cp1 off1 := fun cp1 => ih cp1 off1 (by scalar_tac)
    simp only [hrec]

/-- A sequence that the end of the text cuts off meets the separator, which continues no sequence. -/
private theorem decode_loop_cut {text doc : Slice Std.U8} (h : ReadsFirst text doc) (index len : Std.Usize)
    (hcut : text.val.length < index.val + len.val) (hdoc : index.val + len.val ≤ doc.val.length) :
    ∀ (k : Nat) (cp : Std.U32) (off : Std.Usize), index.val + off.val + k = text.val.length →
      ∃ cp1, UnquotedRule.decode_utf8_at_loop doc index len cp off = ok (cp1, false) := by
  intro k
  induction k with
  | zero =>
    intro cp off ho
    have hlt : off < len := by scalar_tac
    have hend : text.val.length < doc.val.length := by scalar_tac
    obtain ⟨i, hi, hiv⟩ := ok_of_spec (Std.Usize.add_spec (x := index) (y := off) (by scalar_tac))
    refine ⟨cp, ?_⟩
    rw [UnquotedRule.decode_utf8_at_loop]
    simp only [hlt, ↓reduceIte, hi, bind_ok, idx_ok_nat doc i text.val.length (by scalar_tac) hend, lift]
    rcases get_end h hend with hb | hb | hb | hb <;> rw [hb] <;> rfl
  | succ k ih =>
    intro cp off ho
    have hlt : off < len := by scalar_tac
    obtain ⟨i, hi, hiv⟩ := ok_of_spec (Std.Usize.add_spec (x := index) (y := off) (by scalar_tac))
    obtain ⟨off1, ho1, hov⟩ := ok_of_spec (Std.Usize.add_spec (x := off) (y := 1#usize) (by scalar_tac))
    rw [UnquotedRule.decode_utf8_at_loop]
    simp only [hlt, ↓reduceIte, hi, bind_ok, idx_ok_nat doc i _ rfl (by scalar_tac), lift]
    split
    · exact ⟨cp, rfl⟩
    · obtain ⟨i2, hs, _⟩ := ok_of_spec (U32.ShiftLeft_IScalar_spec cp 6#i32 (by scalar_tac) (by scalar_tac))
      simp only [hs, ho1, bind_ok]
      exact ih _ off1 (by scalar_tac)

private theorem decode_local {text doc : Slice Std.U8} (h : ReadsFirst text doc) (i : Std.Usize)
    (hi : i.val < text.val.length) : UnquotedRule.decode_utf8_at doc i = UnquotedRule.decode_utf8_at text i := by
  have hle := length_le h
  obtain ⟨rt, hrt, hrtv, _⟩ := ok_of_spec (Std.Usize.sub_spec (x := Slice.len text) (y := i) (by scalar_tac))
  obtain ⟨rd, hrd, hrdv, _⟩ := ok_of_spec (Std.Usize.sub_spec (x := Slice.len doc) (y := i) (by scalar_tac))
  unfold UnquotedRule.decode_utf8_at
  simp only [index_text h i hi, hrt, hrd, bind_ok]
  congr 1; funext b0
  congr 1; funext ⟨len, cp, min_cp⟩
  simp only [uncurry_apply_pair]
  by_cases h0 : len = 0#usize
  · simp only [h0, ↓reduceIte]
  · by_cases ht : rt < len
    · by_cases hd : rd < len
      · simp only [h0, ht, hd, ↓reduceIte]
      · obtain ⟨cp1, hc⟩ := decode_loop_cut h i len (by scalar_tac) (by scalar_tac)
          (text.val.length - i.val - 1) cp 1#usize (by scalar_tac)
        simp only [h0, ht, hd, ↓reduceIte, hc, bind_ok]
        rfl
    · have hd : ¬ rd < len := by scalar_tac
      simp only [h0, ht, hd, ↓reduceIte,
        decode_loop_inside h i len (by scalar_tac) (len.val - 1) cp 1#usize (by scalar_tac)]

/-- None of the four separators is text of an unquoted string. -/
private theorem decode_separator (s : Slice Std.U8) (i : Std.Usize) (hi : i.val < s.val.length)
    (hb : Separator (s.val[i.val]'hi)) :
    ∃ cp c, UnquotedRule.decode_utf8_at s i = ok (some cp) ∧ CharClass.classify cp = ok c ∧
      CharClass.can_appear_in_unquoted c = ok false := by
  obtain ⟨r, hr, hrv, _⟩ := ok_of_spec (Std.Usize.sub_spec (x := Slice.len s) (y := i) (by scalar_tac))
  have hr1 : ¬ (r < 1#usize) := by scalar_tac
  have hone : ¬ (1#usize = 0#usize) := by decide
  have hdone : ∀ cp, UnquotedRule.decode_utf8_at_loop s i 1#usize cp 1#usize = ok (cp, true) := by
    intro cp
    have hnot : ¬ (1#usize < 1#usize) := by scalar_tac
    rw [UnquotedRule.decode_utf8_at_loop]
    simp only [hnot, ↓reduceIte]
  have ascii : ∀ (b : Std.U8) (cp : Std.U32), b < 128#u8 →
      (if UScalar.cast .U32 b < 0#u32 then ok none
        else if UScalar.cast .U32 b > 1114111#u32 then ok none
        else if UScalar.cast .U32 b &&& 63488#u32 = 55296#u32 then ok none
        else ok (some (UScalar.cast .U32 b))) = (ok (some cp) : Result (Option Std.U32)) →
      Slice.index_usize s i = ok b → UnquotedRule.decode_utf8_at s i = ok (some cp) := by
    intro b cp hlt hcp hidx
    unfold UnquotedRule.decode_utf8_at
    simp only [hidx, bind_ok, hr, hlt, ↓reduceIte, lift, uncurry_apply_pair, hone, hr1, hdone]
    exact hcp
  have hidx := idx_ok_nat s i _ rfl hi
  rcases hb with hb | hb | hb | hb <;> rw [hb] at hidx <;>
    exact ⟨_, _, ascii _ _ (by decide) rfl hidx, rfl, rfl⟩

private theorem stop_total (s : Slice Std.U8) (i : Std.Usize) : ∃ b, UnquotedRule.is_stop_at s i = ok b := by
  exact (ok_of_spec (is_stop_at_total s i)).imp fun _ hb => hb.1

private theorem double_slash_local {text doc : Slice Std.U8} (h : ReadsFirst text doc) (i : Std.Usize)
    (hi : i.val < text.val.length) :
    UnquotedRule.is_double_slash_at doc i = UnquotedRule.is_double_slash_at text i := by
  have hle := length_le h
  obtain ⟨rt, hrt, hrtv, _⟩ := ok_of_spec (Std.Usize.sub_spec (x := Slice.len text) (y := i) (by scalar_tac))
  obtain ⟨rd, hrd, hrdv, _⟩ := ok_of_spec (Std.Usize.sub_spec (x := Slice.len doc) (y := i) (by scalar_tac))
  obtain ⟨i1, hi1, hi1v⟩ := ok_of_spec (Std.Usize.add_spec (x := i) (y := 1#usize) (by scalar_tac))
  have hnt : ¬ (i >= Slice.len text) := by scalar_tac
  have hnd : ¬ (i >= Slice.len doc) := by scalar_tac
  unfold UnquotedRule.is_double_slash_at
  simp only [hnt, hnd, ↓reduceIte, hrt, hrd, hi1, bind_ok, index_text h i hi]
  by_cases ht : rt >= 2#usize
  · have hd : rd >= 2#usize := by scalar_tac
    simp only [ht, hd, ↓reduceIte, index_text h i1 (by scalar_tac)]
  · by_cases hd : rd >= 2#usize
    · have hend : text.val.length < doc.val.length := by scalar_tac
      have hsep : ¬ (doc.val[text.val.length]'hend = 47#u8) := fun hb => absurd (hb ▸ get_end h hend) (by decide)
      simp only [ht, hd, ↓reduceIte, idx_ok_nat text i _ rfl hi, bind_ok,
        idx_ok_nat doc i1 text.val.length (by scalar_tac) hend, hsep, decide_false, ite_self]
    · simp only [ht, hd, ↓reduceIte]

private theorem stop_local {text doc : Slice Std.U8} (h : ReadsFirst text doc) (i : Std.Usize)
    (hi : i.val < text.val.length) : UnquotedRule.is_stop_at doc i = UnquotedRule.is_stop_at text i := by
  have hle := length_le h
  have hnt : ¬ (i >= Slice.len text) := by scalar_tac
  have hnd : ¬ (i >= Slice.len doc) := by scalar_tac
  unfold UnquotedRule.is_stop_at
  simp only [hnt, hnd, ↓reduceIte, double_slash_local h i hi, decode_local h i hi]

/-- The separator after the text ends an unquoted string (`HOCON.md:265-268`). -/
private theorem stop_at_end {text doc : Slice Std.U8} (h : ReadsFirst text doc) (i : Std.Usize)
    (hi : i.val = text.val.length) : UnquotedRule.is_stop_at doc i = ok true := by
  by_cases hge : i >= Slice.len doc
  · unfold UnquotedRule.is_stop_at
    simp only [hge, ↓reduceIte]
  · have hend : text.val.length < doc.val.length := by scalar_tac
    obtain ⟨r, hr, _⟩ := ok_of_spec (Std.Usize.sub_spec (x := Slice.len doc) (y := i) (by scalar_tac))
    have hds : UnquotedRule.is_double_slash_at doc i = ok false := by
      unfold UnquotedRule.is_double_slash_at
      have hsep : ¬ (doc.val[text.val.length]'hend = 47#u8) := fun hb => absurd (hb ▸ get_end h hend) (by decide)
      simp only [hge, ↓reduceIte, hr, bind_ok, idx_ok_nat doc i text.val.length hi hend, hsep, ite_self]
    obtain ⟨cp, c, hcp, hc, hcan⟩ := decode_separator doc i (by scalar_tac) (by simpa only [hi] using get_end h hend)
    unfold UnquotedRule.is_stop_at
    simp only [hge, ↓reduceIte, hds, bind_ok, Bool.false_eq_true, hcp, hc, hcan, not_false_eq_true, decide_true]

/-- A word without a separator starts the document iff it starts the text. -/
private theorem word_local {text doc : Slice Std.U8} (h : ReadsFirst text doc) (word : List Std.U8)
    (hword : ∀ b ∈ word, ¬ Separator b) : word <+: doc.val ↔ word <+: text.val := by
  obtain ⟨rest, hd, hs⟩ := h
  rw [hd]
  refine ⟨fun hw => ?_, fun hw => hw.trans (List.prefix_append _ _)⟩
  rcases List.prefix_or_prefix_of_prefix hw (List.prefix_append text.val rest) with hin | ⟨more, rfl⟩
  · exact hin
  · cases more with
    | nil => simp
    | cons b more =>
      cases rest with
      | nil => simpa using hw
      | cons c rest =>
        obtain ⟨_, ht⟩ := (List.prefix_append_right_inj _).mp hw
        exact absurd (hs b (by simp [(List.cons.inj ht).1])) (hword b (by simp))

private theorem four_prefix (s : List Std.U8) (b0 b1 b2 b3 : Std.U8) : [b0, b1, b2, b3] <+: s ↔
    ∃ h : 4 ≤ s.length, s[0] = b0 ∧ s[1] = b1 ∧ s[2] = b2 ∧ s[3] = b3 := by
  rcases s with _ | ⟨a0, _ | ⟨a1, _ | ⟨a2, _ | ⟨a3, s⟩⟩⟩⟩ <;>
    simp [List.cons_prefix_cons, @eq_comm _ b0, @eq_comm _ b1, @eq_comm _ b2, @eq_comm _ b3]

private theorem five_prefix (s : List Std.U8) (b0 b1 b2 b3 b4 : Std.U8) : [b0, b1, b2, b3, b4] <+: s ↔
    ∃ h : 5 ≤ s.length, s[0] = b0 ∧ s[1] = b1 ∧ s[2] = b2 ∧ s[3] = b3 ∧ s[4] = b4 := by
  rcases s with _ | ⟨a0, _ | ⟨a1, _ | ⟨a2, _ | ⟨a3, _ | ⟨a4, s⟩⟩⟩⟩⟩ <;>
    simp [List.cons_prefix_cons, @eq_comm _ b0, @eq_comm _ b1, @eq_comm _ b2, @eq_comm _ b3, @eq_comm _ b4]

/-- No keyword holds a separator, so a keyword at the start of the document is one of the text. -/
private theorem detect_local {text doc : Slice Std.U8} (h : ReadsFirst text doc) :
    KeywordPrefix.detect doc = KeywordPrefix.detect text := by
  obtain ⟨kd, hkd, htd, hfd, hnd⟩ := keyword_prefix_spec doc
  obtain ⟨kt, hkt, htt, hft, hnt⟩ := keyword_prefix_spec text
  have ht := (htd.trans (four_prefix ..).symm).trans ((word_local h _ (by decide)).trans ((four_prefix ..).trans htt.symm))
  have hf := (hfd.trans (five_prefix ..).symm).trans ((word_local h _ (by decide)).trans ((five_prefix ..).trans hft.symm))
  have hn := (hnd.trans (four_prefix ..).symm).trans ((word_local h _ (by decide)).trans ((four_prefix ..).trans hnt.symm))
  rw [hkd, hkt]
  clear htd hfd hnd htt hft hnt hkd hkt
  cases kd <;> cases kt <;> simp at ht hf hn ⊢

private theorem can_start_local {text doc : Slice Std.U8} (h : ReadsFirst text doc) (h0 : 0 < text.val.length) :
    UnquotedRule.can_start doc = UnquotedRule.can_start text := by
  have hle := length_le h
  have hnt : ¬ (Slice.len text = 0#usize) := by scalar_tac
  have hnd : ¬ (Slice.len doc = 0#usize) := by scalar_tac
  unfold UnquotedRule.can_start
  simp only [hnt, hnd, ↓reduceIte, index_text h 0#usize (by scalar_tac), detect_local h,
    stop_local h 0#usize (by scalar_tac)]

private theorem scan_loop_total (s : Slice Std.U8) :
    ∀ (k : Nat) (i : Std.Usize), i.val + k = s.val.length →
      ∃ n, UnquotedRule.scan_loop s i = ok n := by
  intro k
  induction k with
  | zero =>
    intro i hi
    have hge : ¬ (i < Slice.len s) := by scalar_tac
    exact ⟨i, by rw [UnquotedRule.scan_loop]; simp only [hge, ↓reduceIte]⟩
  | succ k ih =>
    intro i hi
    have hlt : i < Slice.len s := by scalar_tac
    obtain ⟨b, hb⟩ := stop_total s i
    obtain ⟨i1, hi1, hi1v⟩ := ok_of_spec (Std.Usize.add_spec (x := i) (y := 1#usize) (by scalar_tac))
    rw [UnquotedRule.scan_loop]
    cases b with
    | true => exact ⟨i, by simp only [hlt, ↓reduceIte, hb, bind_ok]⟩
    | false =>
      simp only [hlt, ↓reduceIte, hb, bind_ok, Bool.false_eq_true, hi1]
      exact ih i1 (by scalar_tac)

/-- A scan that takes all of the text takes the same bytes of the document. -/
private theorem scan_loop_local {text doc : Slice Std.U8} (h : ReadsFirst text doc) :
    ∀ (k : Nat) (i : Std.Usize), i.val + k = text.val.length →
      UnquotedRule.scan_loop text i = ok (Slice.len text) → UnquotedRule.scan_loop doc i = ok (Slice.len text) := by
  have hle := length_le h
  intro k
  induction k with
  | zero =>
    intro i hi _
    obtain rfl : i = Slice.len text := by scalar_tac
    rw [UnquotedRule.scan_loop, stop_at_end h _ (by scalar_tac)]
    simp only [bind_ok, ↓reduceIte, ite_self]
  | succ k ih =>
    intro i hi hs
    have hlt : i < Slice.len text := by scalar_tac
    have hld : i < Slice.len doc := by scalar_tac
    obtain ⟨b, hb⟩ := stop_total text i
    obtain ⟨i1, hi1, hi1v⟩ := ok_of_spec (Std.Usize.add_spec (x := i) (y := 1#usize) (by scalar_tac))
    rw [UnquotedRule.scan_loop] at hs ⊢
    rw [stop_local h i (by scalar_tac)]
    cases b with
    | true =>
      simp only [hlt, ↓reduceIte, hb, bind_ok] at hs
      have : i = Slice.len text := Result.ok_injective hs
      scalar_tac
    | false =>
      simp only [hlt, hld, ↓reduceIte, hb, bind_ok, Bool.false_eq_true, hi1] at hs ⊢
      exact ih i1 (by scalar_tac) hs

private theorem scan_total (s : Slice Std.U8) : ∃ n, UnquotedRule.scan s = ok n := by
  have hcan : ∃ b, UnquotedRule.can_start s = ok b ∧ (b = true → 0 < s.val.length) := by
    unfold UnquotedRule.can_start
    by_cases h0 : Slice.len s = 0#usize
    · exact ⟨false, by simp only [h0, ↓reduceIte], fun h => Bool.noConfusion h⟩
    · have hlt : 0 < s.val.length := by scalar_tac
      obtain ⟨b, hb⟩ := is_number_start_total (s.val[0]'hlt)
      obtain ⟨kp, hkp, _⟩ := keyword_prefix_spec s
      obtain ⟨stop, hstop⟩ := stop_total s 0#usize
      simp only [h0, ↓reduceIte, idx_ok_nat s 0#usize 0 (by scalar_tac) hlt, hb, hkp, hstop, bind_ok]
      cases b <;> cases kp <;> simp [hlt]
  obtain ⟨b, hb, hpos⟩ := hcan
  unfold UnquotedRule.scan
  cases b with
  | true =>
    have hlt := hpos rfl
    obtain ⟨n, hn⟩ := scan_loop_total s (s.val.length - 1) 1#usize (by scalar_tac)
    exact ⟨n, by simp only [hb, bind_ok, ↓reduceIte, hn]⟩
  | false => exact ⟨0#usize, by simp only [hb, bind_ok, Bool.false_eq_true, ↓reduceIte]⟩

/-- A string needs no quotes iff it is not empty and every document in which nothing, a comma, a newline, `]`,
    or `}` follows it scans back to exactly this string, as one unquoted token. -/
theorem needs_quotes_iff_unsafe (text : Slice Std.U8) :
    ∃ quotes, QuoteDecision.needs_quotes text = ok quotes ∧
      (quotes = false ↔ 0 < text.val.length ∧
        ∀ doc, ReadsFirst text doc → UnquotedRule.scan doc = ok (Slice.len text)) := by
  obtain ⟨n, hn⟩ := scan_total text
  unfold QuoteDecision.needs_quotes
  by_cases h0 : Slice.len text = 0#usize
  · refine ⟨true, by simp only [h0, ↓reduceIte], ?_⟩
    exact ⟨fun h => Bool.noConfusion h, fun ⟨h, _⟩ => absurd h (by scalar_tac)⟩
  · have hpos : 0 < text.val.length := by scalar_tac
    refine ⟨n != Slice.len text, by simp only [h0, ↓reduceIte, hn, bind_ok], ?_⟩
    rw [bne_eq_false_iff_eq]
    constructor
    · intro heq
      refine ⟨hpos, fun doc h => ?_⟩
      rw [heq] at hn
      unfold UnquotedRule.scan at hn ⊢
      rw [can_start_local h hpos]
      cases hc : UnquotedRule.can_start text with
      | ret b =>
        cases b with
        | true =>
          simp only [hc, bind_ok, ↓reduceIte] at hn ⊢
          exact scan_loop_local h (text.val.length - 1) 1#usize (by scalar_tac) hn
        | false =>
          simp only [hc, bind_ok, Bool.false_eq_true, ↓reduceIte] at hn
          exact absurd (Result.ok_injective hn).symm h0
      | vis e k => simp [hc] at hn
      | div => simp [hc] at hn
    · exact fun ⟨_, h⟩ => Result.ok_injective (hn.symm.trans (h text ⟨[], by simp, by simp⟩))

/-- Lightbend `config` v1.4.9, `HOCON.md:165-177,245-249`. The punctuation follows the spec order.
    Whitespace includes the listed controls, Unicode separators (Zs, Zl, Zp), and the byte order mark. -/
private def hoconForbidden : List Nat :=
  "$\"{}[]:=,+#`^?!@*&\\".toList.map Char.toNat ++
  [0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x1c, 0x1d, 0x1e, 0x1f, 0x20, 0xa0, 0x1680,
   0x2000, 0x2001, 0x2002, 0x2003, 0x2004, 0x2005, 0x2006, 0x2007, 0x2008, 0x2009,
   0x200a, 0x2028, 0x2029, 0x202f, 0x205f, 0x3000, 0xfeff]

/-- Each UTF-8 continuation byte contributes six low bits. -/
private def utf8Append (cp : Nat) (b : Std.U8) : Nat := (cp <<< 6) ||| (b.val &&& 0x3f)

/-- All forbidden characters fit in the Basic Multilingual Plane. On arbitrary byte slices, only
    complete, shortest-form UTF-8 sequences match them (`HOCON.md:117,165-177,245-249`). -/
private def ForbiddenAt (s : List Std.U8) (i : Nat) (hi : i < s.length) : Prop :=
  let b := s[i]
  (b < 0x80#u8 ∧ b.val ∈ hoconForbidden) ∨
  (0xc2#u8 ≤ b ∧ b ≤ 0xdf#u8 ∧ ∃ h : i + 1 < s.length,
    s[i + 1] &&& 0xc0#u8 = 0x80#u8 ∧
    let cp := utf8Append (b.val &&& 0x1f) s[i + 1]
    0x80 ≤ cp ∧ cp ∈ hoconForbidden) ∨
  (0xe0#u8 ≤ b ∧ b ≤ 0xef#u8 ∧ ∃ h : i + 2 < s.length,
    s[i + 1] &&& 0xc0#u8 = 0x80#u8 ∧ s[i + 2] &&& 0xc0#u8 = 0x80#u8 ∧
    let cp := utf8Append (utf8Append (b.val &&& 0x0f) s[i + 1]) s[i + 2]
    0x800 ≤ cp ∧ cp ∈ hoconForbidden)

/-- A bare segment excludes dots, `//`, and forbidden characters including `#`. A lone slash is legal.
    Path elements are strings even when they start with a number or keyword. An empty element
    requires quotes (`HOCON.md:123-126,245-249,483-485,504-519`). -/
def UnquotedPathSegment (s : List Std.U8) : Prop :=
  s ≠ [] ∧ ∀ (i : Nat) (hi : i < s.length),
    s[i] ≠ 0x2e#u8 ∧ ¬ (s[i] = 0x2f#u8 ∧ s[i + 1]? = some 0x2f#u8) ∧ ¬ ForbiddenAt s i hi

private theorem forbidden_class (cp : Std.U32) :
    (do let c ← CharClass.classify cp
        let b ← CharClass.can_appear_in_unquoted c
        ok (¬ b)) = (ok (decide (cp.val ∈ hoconForbidden)) : Result Bool) := by
  unfold CharClass.classify
  split <;> simp only [bind_ok, CharClass.can_appear_in_unquoted, Bool.false_eq_true, not_false_eq_true,
    decide_true, not_true_eq_false, decide_false] <;> try rfl
  suffices h : ∀ n ∈ hoconForbidden, cp.val ≠ n by
    rw [decide_eq_false (fun hn => h _ hn rfl)]
  have ne (a b : Std.U32) : (a = b → False) ↔ a.val ≠ b.val :=
    ⟨mt UScalar.eq_of_val_eq, mt (congrArg UScalar.val)⟩
  simp only [ne] at *
  repeat refine List.forall_mem_cons.mpr ⟨by assumption, ?_⟩
  exact List.forall_mem_nil _

private def DecodesForbidden (r : Result (Option Std.U32)) : Prop :=
  ∃ cp, r = ok (some cp) ∧ cp.val ∈ hoconForbidden

private def CompletesForbidden (r : Result (Std.U32 × Bool)) (minimum : Nat) : Prop :=
  ∃ cp, r = ok (cp, true) ∧ minimum ≤ cp.val ∧ cp.val ∈ hoconForbidden

private theorem forbidden_bounds :
    ∀ n ∈ hoconForbidden, n < 0x10000 ∧ n &&& 0xf800 ≠ 0xd800 := by decide

private theorem finish_iff (r : Result (Std.U32 × Bool)) (lo : Std.U32) :
    DecodesForbidden (do
      let (cp, valid) ← r
      if valid then
        if cp < lo then ok none
        else if cp > 1114111#u32 then ok none
        else if cp &&& 0xf800#u32 = 0xd800#u32 then ok none else ok (some cp)
      else ok none) ↔ CompletesForbidden r lo.val := by
  cases r with
  | vis | div => simp [DecodesForbidden, CompletesForbidden]
  | ret p =>
    obtain ⟨cp, valid⟩ := p
    cases valid
    · simp [DecodesForbidden, CompletesForbidden]
    simp only [bind_ok, uncurry_apply_pair, ↓reduceIte]
    by_cases h : cp.val ∈ hoconForbidden
    · obtain ⟨hlt, hmask⟩ := forbidden_bounds _ h
      have max : ¬ cp > 1114111#u32 := by scalar_tac
      have ns : cp &&& 63488#u32 ≠ 55296#u32 := by
        intro he
        apply hmask
        have hv := congrArg UScalar.val he
        rw [UScalar.val_and] at hv
        exact hv
      simp only [max, ns, ↓reduceIte]
      split <;> simp [DecodesForbidden, CompletesForbidden, h] <;> scalar_tac
    · split_ifs <;> simp [DecodesForbidden, CompletesForbidden, h]

private theorem decode_next (s : Slice Std.U8) (i len off next : Std.Usize)
    (cp : Std.U32) (lo j : Nat) (hj : j < s.val.length) (hidx : i.val + off.val = j)
    (hnext : off.val + 1 = next.val) (hl : off < len) (hsmall : cp.val < 2 ^ 26) :
    ∃ cp' : Std.U32, cp'.val = utf8Append cp.val s.val[j] ∧
      (CompletesForbidden (UnquotedRule.decode_utf8_at_loop s i len cp off) lo ↔
        s.val[j] &&& 0xc0#u8 = 0x80#u8 ∧
          CompletesForbidden (UnquotedRule.decode_utf8_at_loop s i len cp' next) lo) := by
  obtain ⟨idx, hi, hiv⟩ := ok_of_spec (Std.Usize.add_spec (x := i) (y := off) (by scalar_tac))
  obtain ⟨off1, ho, hov⟩ := ok_of_spec (Std.Usize.add_spec (x := off) (y := 1#usize) (by scalar_tac))
  obtain rfl : next = off1 := by scalar_tac
  obtain ⟨shift, hs, hv, _⟩ := ok_of_spec (U32.ShiftLeft_IScalar_spec cp 6#i32 (by scalar_tac) (by scalar_tac))
  refine ⟨shift ||| UScalar.cast .U32 (s.val[j] &&& 63#u8), ?_, ?_⟩
  · rw [UScalar.val_or, UScalar.cast_val_mod_pow_greater_numBits_eq _ _ (by decide),
      UScalar.val_and, hv, show (6#i32).toNat = 6 by decide, U32.size_eq,
      Nat.mod_eq_of_lt (show cp.val <<< 6 < 4294967296 from Nat.shiftLeft_lt (m := 6) hsmall)]
    rfl
  rw [UnquotedRule.decode_utf8_at_loop]
  simp only [hl, ↓reduceIte, hi, idx_ok_nat s idx j (by scalar_tac) hj, lift, bind_ok, ho, hs, bne_iff_ne]
  by_cases hc : s.val[j] &&& 192#u8 = 128#u8
  · simp only [hc, ne_eq, not_true_eq_false, ↓reduceIte, true_and]
  · simp [hc, CompletesForbidden]

private theorem decode_done (s : Slice Std.U8) (i len : Std.Usize) (cp : Std.U32) (lo : Nat) :
    CompletesForbidden (UnquotedRule.decode_utf8_at_loop s i len cp len) lo ↔
      lo ≤ cp.val ∧ cp.val ∈ hoconForbidden := by
  rw [UnquotedRule.decode_utf8_at_loop]
  simp [CompletesForbidden]

private theorem no_four_byte (r : Result (Std.U32 × Bool)) :
    ¬ CompletesForbidden r 65536 := by
  rintro ⟨cp, _, h, hf⟩
  exact Nat.not_lt_of_ge h (forbidden_bounds _ hf).1

private theorem forbidden_at_iff (s : Slice Std.U8) (i : Std.Usize) (hi : i.val < s.val.length) :
    DecodesForbidden (UnquotedRule.decode_utf8_at s i) ↔ ForbiddenAt s.val i.val hi := by
  let b := s.val[i.val]
  have hb : b = s.val[i.val] := rfl
  obtain ⟨r, hr, hrv, _⟩ := ok_of_spec (Std.Usize.sub_spec (x := Slice.len s) (y := i) (by scalar_tac))
  have hc (x : Std.U8) : (UScalar.cast .U32 x).val = x.val :=
    UScalar.cast_val_mod_pow_greater_numBits_eq _ _ (by decide)
  unfold UnquotedRule.decode_utf8_at ForbiddenAt
  simp only [idx_ok_nat s i _ rfl hi, bind_ok, ← hb]
  by_cases ha : b < 128#u8
  · have h2 : ¬ 194#u8 ≤ b := by scalar_tac
    have h3 : ¬ 224#u8 ≤ b := by scalar_tac
    have hr1 : ¬ r < 1#usize := by scalar_tac
    simp only [ha, h2, h3, ↓reduceIte, lift, bind_ok, uncurry_apply_pair, hr, hr1,
      show 1#usize ≠ 0#usize by decide, finish_iff, decode_done, hc, false_and, true_and, or_false]
    simp
  simp only [ha, false_and, false_or, ↓reduceIte]
  by_cases hx : b < 194#u8
  · have h2 : ¬ 194#u8 ≤ b := by scalar_tac
    have h3 : ¬ 224#u8 ≤ b := by scalar_tac
    simp [hx, h2, h3, DecodesForbidden]
  have h2 : 194#u8 ≤ b := by scalar_tac
  by_cases ht : b ≤ 223#u8
  · have h3 : ¬ 224#u8 ≤ b := by scalar_tac
    simp only [hx, h2, ht, h3, ↓reduceIte, lift, bind_ok, uncurry_apply_pair, hr,
      show 2#usize ≠ 0#usize by decide, false_and, true_and, or_false]
    by_cases h : i.val + 1 < s.val.length
    · have hr2 : ¬ r < 2#usize := by scalar_tac
      obtain ⟨cp, hcp, hstep⟩ := decode_next s i 2#usize 1#usize 2#usize (UScalar.cast .U32 (b &&& 31#u8))
        128 _ h (by scalar_tac) (by decide) (by decide)
        (by rw [hc, UScalar.val_and]; exact Nat.lt_of_le_of_lt Nat.and_le_right (by decide))
      simp only [hr2, ↓reduceIte, finish_iff, exists_prop_of_true h, show (128#u32).val = 128 from rfl,
        hstep, decode_done, hcp, hc, UScalar.val_and, show (31#u8).val = 31 from rfl]
    · have hr2 : r < 2#usize := by scalar_tac
      simp [hr2, h, DecodesForbidden]
  have h3 : 224#u8 ≤ b := by scalar_tac
  simp only [hx, ht, h3, ↓reduceIte, and_false, false_and, false_or, true_and]
  by_cases hu : b ≤ 239#u8
  · simp only [hu, ↓reduceIte, lift, bind_ok, uncurry_apply_pair, hr,
      show 3#usize ≠ 0#usize by decide, true_and]
    by_cases h : i.val + 2 < s.val.length
    · have hr3 : ¬ r < 3#usize := by scalar_tac
      obtain ⟨cp, hcp, hstep⟩ := decode_next s i 3#usize 1#usize 2#usize (UScalar.cast .U32 (b &&& 15#u8))
        2048 (i.val + 1) (by scalar_tac) (by scalar_tac) (by decide) (by decide)
        (by rw [hc, UScalar.val_and]; exact Nat.lt_of_le_of_lt Nat.and_le_right (by decide))
      have hsmall : cp.val < 2 ^ 26 := by
        rw [hcp, hc, UScalar.val_and]
        exact Nat.or_lt_two_pow
          (Nat.shiftLeft_lt (n := 20) (Nat.lt_of_le_of_lt Nat.and_le_right (by decide)))
          (Nat.lt_of_le_of_lt Nat.and_le_right (by decide))
      obtain ⟨cp', hcp', hstep'⟩ := decode_next s i 3#usize 2#usize 3#usize cp
        2048 _ h (by scalar_tac) (by decide) (by decide) hsmall
      simp only [hr3, ↓reduceIte, finish_iff, exists_prop_of_true h, show (2048#u32).val = 2048 from rfl,
        hstep, hstep', decode_done, hcp', hcp, hc, UScalar.val_and, show (15#u8).val = 15 from rfl]
    · have hr3 : r < 3#usize := by scalar_tac
      simp [hr3, h, DecodesForbidden]
  simp only [hu, ↓reduceIte, false_and]
  split
  · simp only [lift, bind_ok, uncurry_apply_pair, hr, show 4#usize ≠ 0#usize by decide, ↓reduceIte]
    split
    · simp [DecodesForbidden]
    · rw [finish_iff]
      exact iff_false_intro (no_four_byte _)
  · simp [DecodesForbidden]

private theorem double_slash_spec (s : Slice Std.U8) (i : Std.Usize) (hi : i.val < s.val.length) :
    UnquotedRule.is_double_slash_at s i =
      ok (decide (s.val[i.val] = 47#u8 ∧ s.val[i.val + 1]? = some 47#u8)) := by
  have hin : ¬ i ≥ Slice.len s := by scalar_tac
  obtain ⟨r, hr, hrv, _⟩ := ok_of_spec (Std.Usize.sub_spec (x := Slice.len s) (y := i) (by scalar_tac))
  unfold UnquotedRule.is_double_slash_at
  simp only [hin, ↓reduceIte, hr, bind_ok]
  by_cases h : i.val + 1 < s.val.length
  · have h2 : r ≥ 2#usize := by scalar_tac
    obtain ⟨j, hj, hjv⟩ := ok_of_spec (Std.Usize.add_spec (x := i) (y := 1#usize) (by scalar_tac))
    simp only [h2, ↓reduceIte, idx_ok_nat s i _ rfl hi, bind_ok, hj, idx_ok_nat s j _ (by scalar_tac) h,
      List.getElem?_eq_getElem h]
    split <;> rename_i hb <;> simp [hb]
  · have h2 : ¬ r ≥ 2#usize := by scalar_tac
    simp [h2, List.getElem?_eq_none (Nat.le_of_not_gt h)]

private theorem continues_iff (s : Slice Std.U8) (i : Std.Usize) (hi : i.val < s.val.length) :
    UnquotedRule.is_stop_at s i = ok false ↔
      ¬ (s.val[i.val] = 47#u8 ∧ s.val[i.val + 1]? = some 47#u8) ∧ ¬ ForbiddenAt s.val i.val hi := by
  have hin : ¬ i ≥ Slice.len s := by scalar_tac
  have hnot : UnquotedRule.is_stop_at s i = ok false ↔ UnquotedRule.is_stop_at s i ≠ ok true := by
    obtain ⟨b, hb⟩ := stop_total s i
    cases b <;> simp [hb]
  rw [hnot, ← forbidden_at_iff]
  unfold UnquotedRule.is_stop_at
  simp only [hin, ↓reduceIte, double_slash_spec s i hi, bind_ok, decide_eq_true_eq]
  split
  · rename_i h
    simp [h]
  · rename_i h
    cases UnquotedRule.decode_utf8_at s i with
    | vis | div => simp [DecodesForbidden, h]
    | ret o =>
      cases o with
      | none => simp [DecodesForbidden, h]
      | some cp =>
        simp only [bind_ok, forbidden_class]
        simp [DecodesForbidden, h]

private theorem segment_loop (text : Slice Std.U8) (hpos : 0 < text.val.length) :
    ∀ (k : Nat) (i : Std.Usize), i.val + k = text.val.length →
      ∃ quotes, QuoteDecision.segment_needs_quotes_loop text i = ok quotes ∧
        (quotes = false ↔ ∀ (j : Std.Usize) (hj : j.val < text.val.length), i.val ≤ j.val →
          text.val[j.val]'hj ≠ 46#u8 ∧ UnquotedRule.is_stop_at text j = ok false) := by
  intro k
  induction k with
  | zero =>
    intro i hi
    have hge : ¬ (i < Slice.len text) := by scalar_tac
    have hne : ¬ (Slice.len text = 0#usize) := by scalar_tac
    refine ⟨false, ?_, fun _ j hj hij => absurd hij (by scalar_tac), fun _ => rfl⟩
    rw [QuoteDecision.segment_needs_quotes_loop]
    simp only [hge, ↓reduceIte, hne, decide_false]
  | succ k ih =>
    intro i hi
    have hlt : i < Slice.len text := by scalar_tac
    have hin : i.val < text.val.length := by scalar_tac
    obtain ⟨b, hb⟩ := stop_total text i
    obtain ⟨i1, hi1, hi1v⟩ := ok_of_spec (Std.Usize.add_spec (x := i) (y := 1#usize) (by scalar_tac))
    have hidx := idx_ok_nat text i _ rfl hin
    rw [QuoteDecision.segment_needs_quotes_loop]
    by_cases hdot : text.val[i.val]'hin = 46#u8
    · rw [hdot] at hidx
      exact ⟨true, by simp only [hlt, ↓reduceIte, hidx, bind_ok], fun h => Bool.noConfusion h,
        fun h => absurd hdot (h i hin (Nat.le_refl _)).1⟩
    · cases b with
      | true =>
        refine ⟨true, by simp only [hlt, ↓reduceIte, hidx, bind_ok, hdot, hb], fun h => Bool.noConfusion h, fun h => ?_⟩
        exact Result.ok_injective (hb.symm.trans (h i hin (Nat.le_refl _)).2)
      | false =>
        obtain ⟨quotes, hq, hiff⟩ := ih i1 (by scalar_tac)
        refine ⟨quotes, by simp only [hlt, ↓reduceIte, Bool.false_eq_true, hidx, bind_ok, hdot, hb, hi1, hq],
          hiff.trans ⟨fun h j hj hij => ?_, fun h j hj hij => h j hj (by scalar_tac)⟩⟩
        by_cases he : i.val = j.val
        · obtain rfl : i = j := by scalar_tac
          exact ⟨hdot, hb⟩
        · exact h j hj (by scalar_tac)

/-- The renderer leaves a segment bare exactly when its bytes form one unquoted path element. -/
theorem segment_needs_quotes_iff_unsafe (text : Slice Std.U8) :
    ∃ quotes, QuoteDecision.segment_needs_quotes text = ok quotes ∧
      (quotes = false ↔ UnquotedPathSegment text.val) := by
  unfold QuoteDecision.segment_needs_quotes
  by_cases h0 : Slice.len text = 0#usize
  · have he : text.val = [] := List.length_eq_zero_iff.mp (by scalar_tac)
    refine ⟨true, ?_, by simp [UnquotedPathSegment, he]⟩
    rw [QuoteDecision.segment_needs_quotes_loop]
    simp [h0]
  · have hp : 0 < text.val.length := by scalar_tac
    obtain ⟨quotes, hq, hiff⟩ := segment_loop text hp text.val.length 0#usize (by scalar_tac)
    refine ⟨quotes, hq, hiff.trans ⟨fun h => ⟨List.ne_nil_of_length_pos hp, ?_⟩, ?_⟩⟩
    · intro n hn
      obtain ⟨j, rfl⟩ : ∃ j : Std.Usize, j.val = n :=
        ⟨Std.Usize.ofNatCore n (by scalar_tac), UScalar.ofNatCore_val_eq _⟩
      rw [← continues_iff]
      exact h j hn (by scalar_tac)
    · rintro ⟨_, h⟩ j hj _
      rw [continues_iff]
      exact h j.val hj

end fraktor_config_domain
