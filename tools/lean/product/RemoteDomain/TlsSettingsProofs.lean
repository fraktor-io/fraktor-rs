/-
Proofs about the names in the settings of the TLS engines (`fraktor_remote_domain::settings`). The judgments have no
state, so no Quint specification models them; what they have to answer comes from Apache Pekko v2.0.0 (paths under
`remote/src/main/`).

| Theorem | Pekko source |
|---|---|
| `setting_name_new_spec`, `setting_name_loop_spec`, `setting_name_is_iff` | `ConfigSSLEngineProvider.scala:65-77` (names are `String`s, compared by `String.equals`) |
| `tls_protocol_of_iff`, `tls_protocol_rejects_iff` | `reference.conf:1223-1235`, `ConfigSSLEngineProvider.scala:94,165` |
| `random_source_default_iff`, `random_source_named_iff` | `SecureRandomFactory.scala:44-52` |
| `cipher_suite_choice_loop_spec`, `cipher_suite_choice_available_iff`, `cipher_suite_choice_missing_iff` | `ConfigSSLEngineProvider.scala:164` |
-/
import RemoteDomain.Types
import RemoteDomain.Funs

open Aeneas Aeneas.Std Result
open fraktor_remote_domain

namespace RemoteDomain.TlsSettingsProofs

abbrev SettingName := settings.setting_name.SettingName
abbrev TlsProtocol := settings.tls_protocol.TlsProtocol
abbrev RandomSource := settings.random_source.RandomSource
abbrev CipherSuiteChoice := settings.cipher_suite_choice.CipherSuiteChoice

/-- The bytes are those of `text`, whose characters are all ASCII. -/
def Spells (bytes : List U8) (text : String) : Prop :=
  bytes.map (·.val) = text.toList.map Char.toNat

/-- The protocols that the comments of `reference.conf:1223-1235` name. -/
def protocolName : TlsProtocol → String
  | .Tls12 => "TLSv1.2"
  | .Tls13 => "TLSv1.3"

/-- The names for which `createSecureRandom` takes `new SecureRandom` (`SecureRandomFactory.scala:46-48`). -/
def IsDefaultGenerator (bytes : List U8) : Prop :=
  Spells bytes "" ∨ Spells bytes "SecureRandom"

/-- `place` holds the first `true` of `list`. -/
def IsFirst (list : List Bool) (place : Nat) : Prop :=
  list[place]? = some true ∧ ∀ k < place, list[k]? = some false

/- Informal: a name is its bytes. -/
theorem setting_name_new_spec (bytes : Slice U8) :
    settings.setting_name.SettingName.new bytes = ok { bytes } := rfl

/- Informal: induction on the bytes left; the loop answers `true` exactly when all of them are equal. -/
theorem setting_name_loop_spec (left right : Slice U8) (hlen : left.length = right.length) :
    ∀ (n : Nat) (index : Usize), right.length - index.val = n →
      settings.setting_name.SettingName.is_loop left right index ⦃ r =>
        r = true ↔ ∀ k, index.val ≤ k → left.val[k]? = right.val[k]? ⦄ := by
  intro n
  induction n with
  | zero =>
    intro index hn
    rw [settings.setting_name.SettingName.is_loop]
    have hnot : ¬ (index < Slice.len right) := by scalar_tac
    simp only [hnot, ↓reduceIte, WP.spec_ok, true_iff]
    intro k hk
    rw [List.getElem?_eq_none (by scalar_tac), List.getElem?_eq_none (by scalar_tac)]
  | succ m ih =>
    intro index hn
    rw [settings.setting_name.SettingName.is_loop]
    have hlt : index < Slice.len right := by scalar_tac
    simp only [hlt, ↓reduceIte]
    step as ⟨ x, hx ⟩
    step as ⟨ y, hy ⟩
    have hxat : left.val[index.val]? = some x := by
      rw [hx]
      exact List.getElem?_eq_getElem _
    have hyat : right.val[index.val]? = some y := by
      rw [hy]
      exact List.getElem?_eq_getElem _
    by_cases hsame : x = y
    · simp only [hsame, bne_self_eq_false, Bool.false_eq_true, ↓reduceIte]
      step as ⟨ index1, hindex1 ⟩
      apply WP.spec_mono (ih index1 (by scalar_tac))
      intro r hr
      rw [hr]
      constructor
      · intro hall k hk
        by_cases hke : k = index.val
        · rw [hke, hxat, hyat, hsame]
        · exact hall k (by scalar_tac)
      · intro hall k hk
        exact hall k (by scalar_tac)
    · have hne : (x != y) = true := by simp [hsame]
      simp only [hne, ↓reduceIte, WP.spec_ok, Bool.false_eq_true, false_iff]
      intro hall
      have := hall index.val (Nat.le_refl _)
      rw [hxat, hyat] at this
      exact hsame (Option.some.inj this)

/- Informal: a name is another one exactly when the bytes of both are the same, whatever their lengths. -/
theorem setting_name_is_iff (setting : SettingName) (other : Slice U8) :
    settings.setting_name.SettingName.is setting other ⦃ r => r = true ↔ setting.bytes.val = other.val ⦄ := by
  unfold settings.setting_name.SettingName.is
  by_cases hlen : setting.bytes.length = other.length
  · have heq : Slice.len setting.bytes = Slice.len other := by scalar_tac
    simp only [heq, bne_self_eq_false, Bool.false_eq_true, ↓reduceIte]
    apply WP.spec_mono (setting_name_loop_spec setting.bytes other hlen _ 0#usize rfl)
    intro r hr
    rw [hr]
    constructor
    · intro hall
      exact List.ext_getElem? fun k => hall k (Nat.zero_le _)
    · intro hsame k _
      rw [hsame]
  · have hne : (Slice.len setting.bytes != Slice.len other) = true := by
      simp only [bne_iff_ne, ne_eq]
      intro h
      apply hlen
      scalar_tac
    simp only [hne, ↓reduceIte, WP.spec_ok, Bool.false_eq_true, false_iff]
    intro hsame
    exact hlen (congrArg List.length hsame)

/- Informal: bytes with the same numbers are the same bytes. -/
private theorem same_bytes_iff (left right : List U8) : left = right ↔ left.map (·.val) = right.map (·.val) := by
  constructor
  · intro h
    rw [h]
  · intro h
    exact List.map_injective_iff.mpr (fun _ _ hval => UScalar.eq_of_val_eq hval) h

/- Informal: every name is judged. It gives a protocol exactly when it spells the name of that protocol. -/
theorem tls_protocol_of_iff (setting : SettingName) :
    settings.tls_protocol.TlsProtocol.of setting ⦃ r =>
      ∀ protocol, r = some protocol ↔ Spells setting.bytes.val (protocolName protocol) ⦄ := by
  unfold settings.tls_protocol.TlsProtocol.of
  simp only [lift]
  step with setting_name_is_iff as ⟨ is13, h13 ⟩
  rw [same_bytes_iff] at h13
  split
  · rename_i h
    have hbytes := h13.mp h
    simp only [WP.spec_ok]
    intro protocol
    cases protocol <;> simp [Spells, protocolName, hbytes]
  · rename_i h
    have hnot := fun e => h (h13.mpr e)
    step with setting_name_is_iff as ⟨ is12, h12 ⟩
    rw [same_bytes_iff] at h12
    split
    · rename_i h2
      have hbytes := h12.mp h2
      simp only [WP.spec_ok]
      intro protocol
      cases protocol <;> simp [Spells, protocolName, hbytes]
    · rename_i h2
      have hnot2 := fun e => h2 (h12.mpr e)
      simp only [WP.spec_ok, reduceCtorEq, false_iff]
      intro protocol
      cases protocol
      · exact fun e => hnot2 (e.trans (by decide))
      · exact fun e => hnot (e.trans (by decide))

/- Informal: every other name gives none. -/
theorem tls_protocol_rejects_iff (setting : SettingName) :
    settings.tls_protocol.TlsProtocol.of setting ⦃ r =>
      r = none ↔ ∀ protocol, ¬ Spells setting.bytes.val (protocolName protocol) ⦄ := by
  apply WP.spec_mono (tls_protocol_of_iff setting)
  intro r hr
  constructor
  · intro hnone protocol hspells
    have := (hr protocol).mpr hspells
    simp [hnone] at this
  · intro hall
    cases r with
    | none => rfl
    | some protocol => exact absurd ((hr protocol).mp rfl) (hall protocol)

/- Informal: the empty name and `SecureRandom` give the default generator, and no other name does. -/
theorem random_source_default_iff (setting : SettingName) :
    settings.random_source.RandomSource.of setting ⦃ r =>
      r = .PlatformDefault ↔ IsDefaultGenerator setting.bytes.val ⦄ := by
  unfold settings.random_source.RandomSource.of
  simp only [lift]
  step with setting_name_is_iff as ⟨ isEmpty, hempty ⟩
  rw [same_bytes_iff] at hempty
  split
  · rename_i h
    simp only [WP.spec_ok, true_iff]
    exact Or.inl ((hempty.mp h).trans (by decide))
  · rename_i h
    have hnot := fun e => h (hempty.mpr e)
    step with setting_name_is_iff as ⟨ isSecure, hsecure ⟩
    rw [same_bytes_iff] at hsecure
    split
    · rename_i h2
      simp only [WP.spec_ok, true_iff]
      exact Or.inr ((hsecure.mp h2).trans (by decide))
    · rename_i h2
      have hnot2 := fun e => h2 (hsecure.mpr e)
      simp only [WP.spec_ok, reduceCtorEq, false_iff]
      rintro (e | e)
      · exact hnot (e.trans (by decide))
      · exact hnot2 (e.trans (by decide))

/- Informal: `case custom` of the match in Pekko takes all the other names. -/
theorem random_source_named_iff (setting : SettingName) :
    settings.random_source.RandomSource.of setting ⦃ r =>
      r = .Named ↔ ¬ IsDefaultGenerator setting.bytes.val ⦄ := by
  apply WP.spec_mono (random_source_default_iff setting)
  intro r hr
  rw [← hr]
  cases r <;> simp

/- Informal: induction on the entries left; the loop stops at the first `true`, or finds none. -/
theorem cipher_suite_choice_loop_spec (has_name : Slice Bool) :
    ∀ (n : Nat) (index : Usize), has_name.length - index.val = n →
      (∀ k < index.val, has_name.val[k]? = some false) →
      settings.cipher_suite_choice.CipherSuiteChoice.of_loop has_name index ⦃ r =>
        (∀ place, r = .Available place ↔ IsFirst has_name.val place.val) ∧
          (r = .Missing ↔ ∀ entry ∈ has_name.val, entry = false) ⦄ := by
  intro n
  induction n with
  | zero =>
    intro index hn hbefore
    rw [settings.cipher_suite_choice.CipherSuiteChoice.of_loop]
    have hnot : ¬ (index < Slice.len has_name) := by scalar_tac
    simp only [hnot, ↓reduceIte, WP.spec_ok, reduceCtorEq, false_iff, true_iff]
    have hall : ∀ k (h : k < has_name.val.length), has_name.val[k] = false := by
      intro k h
      have := hbefore k (by scalar_tac)
      rw [List.getElem?_eq_getElem h] at this
      exact Option.some.inj this
    refine ⟨fun place hfirst => ?_, fun entry hentry => ?_⟩
    · obtain ⟨hbound, hvalue⟩ := List.getElem?_eq_some_iff.mp hfirst.1
      rw [hall place.val hbound] at hvalue
      exact Bool.false_ne_true hvalue
    · obtain ⟨k, hbound, hvalue⟩ := List.getElem_of_mem hentry
      rw [← hvalue]
      exact hall k hbound
  | succ m ih =>
    intro index hn hbefore
    rw [settings.cipher_suite_choice.CipherSuiteChoice.of_loop]
    have hlt : index < Slice.len has_name := by scalar_tac
    simp only [hlt, ↓reduceIte]
    step as ⟨ entry, hentry ⟩
    have hat : has_name.val[index.val]? = some entry := by
      rw [hentry]
      exact List.getElem?_eq_getElem _
    cases entry with
    | true =>
      simp only [↓reduceIte, WP.spec_ok, reduceCtorEq, false_iff]
      refine ⟨fun place => ⟨?_, fun hfirst => ?_⟩, fun hall => ?_⟩
      · intro h
        cases h
        exact ⟨hat, hbefore⟩
      · have hplace : place.val = index.val := by
          rcases Nat.lt_trichotomy place.val index.val with h | h | h
          · have := hbefore place.val h
            rw [hfirst.1] at this
            simp at this
          · exact h
          · have := hfirst.2 index.val h
            rw [hat] at this
            simp at this
        rw [UScalar.eq_of_val_eq hplace]
      · exact Bool.false_ne_true (hall true (List.mem_of_getElem? hat)).symm
    | false =>
      simp only [Bool.false_eq_true, ↓reduceIte]
      step as ⟨ index1, hindex1 ⟩
      apply ih index1 (by scalar_tac)
      intro k hk
      by_cases hke : k = index.val
      · rw [hke]
        exact hat
      · exact hbefore k (by scalar_tac)

/- Informal: a cipher suite is chosen exactly when it is the first one with the enabled name. -/
theorem cipher_suite_choice_available_iff (has_name : Slice Bool) :
    settings.cipher_suite_choice.CipherSuiteChoice.of has_name ⦃ r =>
      ∀ place, r = .Available place ↔ IsFirst has_name.val place.val ⦄ := by
  unfold settings.cipher_suite_choice.CipherSuiteChoice.of
  exact WP.spec_mono (cipher_suite_choice_loop_spec has_name _ 0#usize rfl (by simp)) fun _ h => h.1

/- Informal: the settings are refused exactly when no available cipher suite has the enabled name. -/
theorem cipher_suite_choice_missing_iff (has_name : Slice Bool) :
    settings.cipher_suite_choice.CipherSuiteChoice.of has_name ⦃ r =>
      r = .Missing ↔ ∀ entry ∈ has_name.val, entry = false ⦄ := by
  unfold settings.cipher_suite_choice.CipherSuiteChoice.of
  exact WP.spec_mono (cipher_suite_choice_loop_spec has_name _ 0#usize rfl (by simp)) fun _ h => h.2

end RemoteDomain.TlsSettingsProofs
