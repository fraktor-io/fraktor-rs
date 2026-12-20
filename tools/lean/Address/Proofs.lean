import HeavyQueueGuard
import RestartHistory.Funs
import Address.Spec

/-!
Refinement of `inspect`, `compareAddresses`, and `parseAddress` in
`crates/fraktor-actor/specs/actor_address.qnt`. The constructor and scope
theorems support `inspectionMatches`, the authority cases support
`parseMatches`, and field precedence supports `orderingMatches`.
-/

namespace Address.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_kernel_domain

abbrev RustAddress := actor.address.Address

private def decode := alloc.string.String.Insts.CoreConvertFromShared0Str.from

theorem with_optional_host_port_preserves_fields (protocol system : Str)
    (host : Option Str) (port : Option U16) (p s : String) (h : Option String)
    (hp : decode protocol = ok p) (hs : decode system = ok s)
    (hh : (match host with
      | none => ok none
      | some host => do
        let text ← decode host
        ok (some text)) = ok h) :
    actor.address.Address.with_optional_host_port protocol system host port =
      ok { protocol := p, system := s, host := h, port } := by
  unfold actor.address.Address.with_optional_host_port
  change
    (do let host ← (match host with
          | none => ok none
          | some host => do
            let text ← decode host
            ok (some text))
        let p ← decode protocol
        let s ← decode system
        ok ({ protocol := p, system := s, host := host, port } : RustAddress)) =
      ok { protocol := p, system := s, host := h, port }
  simp [hh, hp, hs]

theorem new_is_local (protocol system : Str) (p s : String)
    (hp : decode protocol = ok p) (hs : decode system = ok s) :
    actor.address.Address.new protocol system = ok { protocol := p, system := s, host := none, port := none } := by
  exact with_optional_host_port_preserves_fields protocol system none none p s none hp hs rfl

theorem with_host_port_preserves_fields (protocol system host : Str) (port : U16)
    (p s h : String) (hp : decode protocol = ok p) (hs : decode system = ok s)
    (hh : decode host = ok h) :
    actor.address.Address.with_host_port protocol system host port =
      ok { protocol := p, system := s, host := some h, port := some port } := by
  apply with_optional_host_port_preserves_fields protocol system (some host) (some port) p s (some h) hp hs
  simp [hh]

theorem scope_matches_host_presence (address : RustAddress) :
    actor.address.Address.has_local_scope address = ok (!address.host.isSome) ∧
    actor.address.Address.has_global_scope address = ok address.host.isSome := by
  cases h : address.host <;> simp [actor.address.Address.has_local_scope, actor.address.Address.has_global_scope,
    core.option.Option.is_none, core.option.Option.is_some, h]

theorem uri_authority_absent_user_and_port_is_local (protocol host : Str) (p h : String)
    (hp : decode protocol = ok p) (hh : decode host = ok h) :
    actor.address.Address.from_authority protocol host none none =
      ok (some { protocol := p, system := h, host := none, port := none }) := by
  simp [actor.address.Address.from_authority, new_is_local protocol host p h hp hh]

theorem uri_authority_user_and_port_is_remote (protocol host user : Str)
    (port : U16) (p h u : String)
    (hp : decode protocol = ok p) (hh : decode host = ok h) (hu : decode user = ok u) :
    actor.address.Address.from_authority protocol host (some user) (some port) =
      ok (some { protocol := p, system := u, host := some h, port := some port }) := by
  simp [actor.address.Address.from_authority, with_host_port_preserves_fields protocol user host port p u h hp hu hh]

theorem uri_authority_rejects_mismatched_user_and_port
    (protocol host user : Str) (port : U16) :
    actor.address.Address.from_authority protocol host (some user) none = ok none ∧
    actor.address.Address.from_authority protocol host none (some port) = ok none := ⟨rfl, rfl⟩

/-- The byte scan agrees with the model's reset at every dot. -/
theorem invalid_host_suffix_matches (host : Slice U8) :
    actor.address.Address.invalid_host_suffix host ⦃ b => b = Spec.invalidFinalLabel host.val ⦄ := by
  unfold actor.address.Address.invalid_host_suffix actor.address.Address.invalid_host_suffix_loop
  refine loop.spec_decr_nat (fun endPos : Usize => endPos.val)
    (fun endPos => endPos.val ≤ host.length ∧
      Spec.invalidFinalLabel (host.val.take endPos.val) = Spec.invalidFinalLabel host.val)
    _ _ _ ?_ ?_
  · intro endPos ⟨inBounds, invariant⟩
    unfold actor.address.Address.invalid_host_suffix_loop.body
    split
    · rename_i nonempty
      step as ⟨index, hIndex⟩
      step as ⟨byte, hByte⟩
      have inBounds' : index.val < host.length := by scalar_tac
      have stepBack : endPos.val = index.val + 1 := by scalar_tac
      have prefixEq : host.val.take endPos.val = host.val.take index.val ++ [byte] := by
        rw [stepBack, List.take_succ_eq_append_getElem inBounds', hByte]
      rw [prefixEq] at invariant
      simp only [Spec.invalidFinalLabel, List.foldl_append, List.foldl_cons, List.foldl_nil] at invariant
      split
      · exact (WP.spec_ok _).2 (by simpa only [Spec.invalidFinalLabel, eq_self, ite_true] using invariant)
      · have different : ((95#8)#uscalar : U8) ≠ ((46#8)#uscalar : U8) := by decide
        exact (WP.spec_ok _).2 (by simpa only [Spec.invalidFinalLabel, ite_eq_right different,
          beq_self_eq_true, Bool.or_true] using invariant)
      · rename_i notDot notUnderscore
        have notUnderscore' : (byte == ((95#8)#uscalar : U8)) = false := beq_eq_false_iff_ne.mpr notUnderscore
        have retained : Spec.invalidFinalLabel (host.val.take index.val) = Spec.invalidFinalLabel host.val := by
          simpa only [ite_eq_right notDot, notUnderscore', Bool.or_false, Spec.invalidFinalLabel] using invariant
        exact (WP.spec_ok _).2 ⟨Nat.le_of_lt inBounds', retained, stepBack ▸ Nat.lt_succ_self index.val⟩
    · rename_i empty
      have zero : endPos.val = 0 := by scalar_tac
      simpa only [WP.spec_ok, zero, List.take_zero, Spec.invalidFinalLabel, List.foldl_nil] using invariant
  · simp only [Slice.len_val, Slice.length, le_refl, List.take_length, true_and]

theorem absent_host_has_no_invalid_characters (address : RustAddress) (h : address.host = none) :
    actor.address.Address.has_invalid_host_characters address = ok false := by
  simp [actor.address.Address.has_invalid_host_characters, actor.address.Address.impl.host,
    core.option.Option.as_deref, h]

theorem present_host_checks_its_final_label (address : RustAddress) (host : String) (raw : Str)
    (h : address.host = some host) (hs : alloc.string.String.as_str host = ok raw) :
    actor.address.Address.has_invalid_host_characters address ⦃ b => b = Spec.invalidFinalLabel raw.val ⦄ := by
  simp only [actor.address.Address.has_invalid_host_characters, actor.address.Address.impl.host,
    core.option.Option.as_deref, alloc.string.String.Insts.CoreOpsDerefDerefStr.deref,
    core.str.Str.as_bytes, bind_ok, h, hs]
  have computation := Aeneas.Std.bind_ok (α := Slice U8) raw actor.address.Address.invalid_host_suffix
  exact Eq.mpr (congrArg (fun m => WP.spec m (fun b => b = Spec.invalidFinalLabel raw.val)) computation)
    (invalid_host_suffix_matches raw)

private def finishOrder (pending : Ordering) (left right : List U16) : Ordering :=
  if pending = .eq then Spec.orderUnits left right else pending

theorem compare_units_refines (left right : List U16) :
    actor.address.Address.compare_text_loop .eq left right ⦃ order => order = Spec.orderUnits left right ⦄ := by
  unfold actor.address.Address.compare_text_loop
  refine loop.spec_decr_nat (fun xs : Ordering × List U16 × List U16 => xs.2.1.length + xs.2.2.length)
    (fun xs => finishOrder xs.1 xs.2.1 xs.2.2 = Spec.orderUnits left right) _ _ _ ?_ ?_
  · rintro ⟨order, l, r⟩ invariant
    cases order with
    | lt => simpa [actor.address.Address.compare_text_loop.body, WP.spec_ok, finishOrder] using invariant
    | gt => simpa [actor.address.Address.compare_text_loop.body, WP.spec_ok, finishOrder] using invariant
    | eq =>
      cases l <;> cases r <;>
        simp [actor.address.Address.compare_text_loop.body,
          core.str.iter.EncodeUtf16.Insts.CoreIterTraitsIteratorIteratorU16.next,
          WP.spec_ok, finishOrder, Spec.orderUnits, core.cmp.impls.OrdU16.cmp, lift] at *
      all_goals first | exact invariant | scalar_tac
  · simp [finishOrder]

private def compareComponent (left right : String) : Result Ordering := do
  let l ← alloc.string.String.as_str left
  let r ← alloc.string.String.as_str right
  actor.address.Address.compare_text l r

/-- The first differing field decides the total order. -/
theorem ordering_is_lexicographic (left right : RustAddress) (p s h n : Ordering)
    (hp : compareComponent left.protocol right.protocol = ok p)
    (hs : compareComponent left.system right.system = ok s)
    (hh : actor.address.Address.compare_hosts left.host right.host = ok h)
    (hn : core.option.Option.Insts.CoreCmpOrd.cmp core.cmp.OrdU16 left.port right.port = ok n) :
    actor.address.Address.Insts.CoreCmpOrd.cmp left right = ok (Spec.firstDifferent p s h n) := by
  have computation : actor.address.Address.Insts.CoreCmpOrd.cmp left right = (do
    let protocol ← compareComponent left.protocol right.protocol
    match protocol with
    | .lt => ok .lt
    | .eq => do
      let system ← compareComponent left.system right.system
      match system with
      | .lt => ok .lt
      | .eq => do
        let host ← actor.address.Address.compare_hosts left.host right.host
        match host with
        | .lt => ok .lt
        | .eq => core.option.Option.Insts.CoreCmpOrd.cmp core.cmp.OrdU16 left.port right.port
        | .gt => ok .gt
      | .gt => ok .gt
    | .gt => ok .gt) := by
    simp only [actor.address.Address.Insts.CoreCmpOrd.cmp, actor.address.Address.compare,
      compareComponent, Aeneas.Std.bind_assoc]
    rfl
  rw [computation]
  cases p <;> cases s <;> cases h <;> simp [hp, hs, hh, hn, Spec.firstDifferent]

theorem equality_is_fieldwise (left right : RustAddress) :
    actor.address.Address.Insts.CoreCmpPartialEqAddress.eq left right =
      ok (decide (left.protocol = right.protocol ∧ left.system = right.system ∧
        left.host = right.host ∧ left.port = right.port)) := by
  cases l : left.host <;> cases r : right.host <;>
    cases p : left.port <;> cases q : right.port <;>
    simp [actor.address.Address.Insts.CoreCmpPartialEqAddress.eq,
      alloc.string.String.Insts.CoreCmpPartialEqString.eq,
      core.option.Option.Insts.CoreCmpPartialEqOption.eq, core.cmp.impls.PartialEqU16.eq,
      l, r, p, q, beq_iff_eq]
  all_goals repeat' (split <;> simp_all)

theorem compare_text_refines (left right : Str) (leftUnits rightUnits : List U16)
    (hl : core.str.Str.encode_utf16 left = ok leftUnits)
    (hr : core.str.Str.encode_utf16 right = ok rightUnits) :
    actor.address.Address.compare_text left right ⦃ order => order = Spec.orderUnits leftUnits rightUnits ⦄ := by
  simpa [actor.address.Address.compare_text, hl, hr] using compare_units_refines leftUnits rightUnits

/-- An absent host sorts before a present one, including an empty string. -/
theorem absent_host_sorts_before_present (host : String) :
    actor.address.Address.compare_hosts none (some host) = ok .lt := rfl

/-- The Aeneas-extracted `Address::from_authority` returns `some _` if and only if
`Address.Spec.validAuthority` holds on `(user_info, port)`. -/
theorem from_authority_accepts_iff_valid_authority
    (protocol host : Str) (user_info : Option Str) (port : Option U16)
    (p h : String)
    (hp : decode protocol = ok p) (hh : decode host = ok h)
    (hu : ∀ u, user_info = some u → ∃ s, decode u = ok s) :
    actor.address.Address.from_authority protocol host user_info port
      ⦃ opt => (∃ addr, opt = some addr) ↔ Spec.validAuthority user_info port = true ⦄ := by
  cases user_info with
  | none =>
    cases port with
    | none =>
      rw [uri_authority_absent_user_and_port_is_local protocol host p h hp hh]
      simp [WP.spec_ok, Spec.validAuthority]
    | some pt =>
      rw [(uri_authority_rejects_mismatched_user_and_port protocol host host pt).2]
      simp [WP.spec_ok, Spec.validAuthority]
  | some u =>
    cases port with
    | none =>
      rw [(uri_authority_rejects_mismatched_user_and_port protocol host u 0#u16).1]
      simp [WP.spec_ok, Spec.validAuthority]
    | some pt =>
      obtain ⟨s, hs⟩ := hu u rfl
      rw [uri_authority_user_and_port_is_remote protocol host u pt p h s hp hh hs]
      simp [WP.spec_ok, Spec.validAuthority]

/-- The Aeneas-extracted `Address::from_authority` constructs an `Address` accepted by
`Address::has_invalid_host_characters` (`false`) if and only if
`Address.Spec.isValidAuthorityAddress` holds. -/
theorem constructor_accepts_iff_predicate
    (protocol host : Str) (user_info : Option Str) (port : Option U16)
    (p h : String)
    (hp : decode protocol = ok p) (hh : decode host = ok h)
    (hhStr : alloc.string.String.as_str h = ok host)
    (hu : ∀ u, user_info = some u → ∃ s, decode u = ok s) :
    (do
      let opt ← actor.address.Address.from_authority protocol host user_info port
      match opt with
      | none => ok false
      | some addr => do
        let invalid ← actor.address.Address.has_invalid_host_characters addr
        ok (!invalid))
      ⦃ accepted => accepted = true ↔ Spec.isValidAuthorityAddress host.val user_info port = true ⦄ := by
  cases user_info with
  | none =>
    cases port with
    | none =>
      rw [uri_authority_absent_user_and_port_is_local protocol host p h hp hh, bind_ok]
      dsimp only
      rw [absent_host_has_no_invalid_characters _ rfl, bind_ok]
      simp [WP.spec_ok, Spec.isValidAuthorityAddress]
    | some pt =>
      rw [(uri_authority_rejects_mismatched_user_and_port protocol host host pt).2, bind_ok]
      simp [WP.spec_ok, Spec.isValidAuthorityAddress]
  | some u =>
    cases port with
    | none =>
      rw [(uri_authority_rejects_mismatched_user_and_port protocol host u 0#u16).1, bind_ok]
      simp [WP.spec_ok, Spec.isValidAuthorityAddress]
    | some pt =>
      obtain ⟨s, hs⟩ := hu u rfl
      rw [uri_authority_user_and_port_is_remote protocol host u pt p h s hp hh hs, bind_ok]
      dsimp only
      apply WP.spec_bind (present_host_checks_its_final_label _ h host rfl hhStr)
      intro invalid hInvalid
      simp [hInvalid, Spec.isValidAuthorityAddress, WP.spec_ok]

end Address.Proofs
