import DnsResolution.Generated
import DnsResolution.Spec
/-
From `crates/actor/kernel/specs/interface/dns_resolution_contract.qnt`, `resolve`, `v4Field`,
`v4Literal`, `scopedLiteral` and `repliedAtOnce`. The inputs are the lexical observations and
decoded bytes supplied by Rust's string and address APIs. Split on pattern membership before
validating the address. The range bound ensures that narrowing preserves every octet.
-/

namespace DnsResolution.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_domain DnsResolution.Spec
open dns.resolution.numeric_name dns.resolution.zone

def resultOf : Option NumericName → LiteralResult
  | none => .lookup
  | some (.V4 bytes) => .ipv4 (bytes.val.map (·.val))
  | some (.V6 bytes scope) => .ipv6 (bytes.val.map (·.val)) (scope.map (·.val))
  | some .NamedZone => .namedZone
  | some .Malformed => .unknownHost

def scopeMeaning : Zone → Scope
  | .Absent => .absent
  | .Empty => .empty
  | .Named => .named
  | .Number n => .number n.val

theorem decimal_field (len : Usize) (decimal : Bool) (value : Option U16) :
    field len decimal value
      ⦃ found => found = if decimal ∧ 1 ≤ len.val ∧ len.val ≤ 3 then value else none ⦄ := by
  unfold field
  cases decimal
  · simp [WP.spec_ok]
  · simp only [↓reduceIte, true_and]
    split
    · split
      · have h : 1 ≤ len.val ∧ len.val ≤ 3 := by scalar_tac
        simp [WP.spec_ok, h]
      · have h : ¬len.val ≤ 3 := by scalar_tac
        simp [WP.spec_ok, h]
    · have h : ¬1 ≤ len.val := by scalar_tac
      simp [WP.spec_ok, h]

private theorem fits_octet (x : U16) (h : ¬x > 255#u16) :
    (UScalar.cast .U8 x).val = x.val := by
  rw [UScalar.cast_val_eq]
  apply Nat.mod_eq_of_lt
  change x.val < 256
  scalar_tac

theorem ipv4_refines (a b c d : Option U16) (extra whole : Bool) :
    NumericName.ipv4 (a,b,c,d) extra whole
      ⦃ found => resultOf found =
        v4Result ([a,b,c,d].map (fun n => n.map (·.val))) extra whole ⦄ := by
  cases a <;> cases b <;> cases c <;> cases d <;>
    simp [NumericName.ipv4, WP.spec_ok, resultOf, v4Result]
  rename_i a b c d
  cases extra <;> cases whole <;> simp [WP.spec_ok]
  split
  · have h : ¬a.val ≤ 255 := by scalar_tac
    simp [WP.spec_ok, h]
  split
  · have h : ¬b.val ≤ 255 := by scalar_tac
    simp [WP.spec_ok, h]
  split
  · have h : ¬c.val ≤ 255 := by scalar_tac
    simp [WP.spec_ok, h]
  split
  · have h : ¬d.val ≤ 255 := by scalar_tac
    simp [WP.spec_ok, h]
  · rename_i ha hb hc hd
    have h : (a.val ≤ 255 ∧ b.val ≤ 255) ∧ c.val ≤ 255 ∧ d.val ≤ 255 := by scalar_tac
    simp [lift, WP.spec_ok, h, fits_octet a ha, fits_octet b hb, fits_octet c hc, fits_octet d hd]

theorem zone_refines (len : Usize) (decimal : Bool) (value : Option U32) :
    Zone.after_percent len decimal value
      ⦃ z => scopeMeaning z = scopeOf len.val decimal (value.map (·.val)) ⦄ := by
  unfold Zone.after_percent scopeOf
  split
  · have h : len.val = 0 := by scalar_tac
    simp [WP.spec_ok, scopeMeaning, h]
  · have h : len.val ≠ 0 := by scalar_tac
    cases value <;> cases decimal <;> simp [WP.spec_ok, scopeMeaning, h]
    split <;> simp [WP.spec_ok] <;> scalar_tac

theorem ipv6_refines (address : Option (Aeneas.Std.Array U8 16#usize))
    (mapped : Option (Aeneas.Std.Array U8 4#usize)) (zone : Zone) (suffixMatches whole : Bool) :
    NumericName.ipv6 address mapped zone suffixMatches whole
      ⦃ found => resultOf found = v6Result (address.map fun a => a.val.map (·.val))
        (mapped.map fun a => a.val.map (·.val)) (scopeMeaning zone) suffixMatches whole ⦄ := by
  cases address <;> cases zone <;> cases mapped <;> cases suffixMatches <;> cases whole <;>
    simp only [NumericName.ipv6, Bool.false_eq_true, ↓reduceIte, WP.spec_ok] <;> rfl

theorem line_end_refines (c : U32) :
    is_line_end c ⦃ yes => yes = true ↔ c.val = 10 ∨ c.val = 13 ∨ unicodeBreak c.val ⦄ := by
  unfold is_line_end
  split <;> simp [WP.spec_ok, unicodeBreak] <;> try decide
  rename_i h10 h13 h133 h8232 h8233
  simp only [UScalar.eq_equiv] at h10 h13 h133 h8232 h8233
  exact ⟨h10, h13, h133, h8232, h8233⟩

theorem white_space_refines (c : U32) :
    is_white_space c ⦃ yes => yes = true ↔ c.val = 32 ∨ 9 ≤ c.val ∧ c.val ≤ 13 ⦄ := by
  unfold is_white_space
  split <;> split <;> try split
  all_goals simp [WP.spec_ok]
  all_goals try first | decide | scalar_tac
  rename_i h32
  simp only [UScalar.eq_equiv] at h32
  exact ⟨h32, by scalar_tac⟩

theorem suffix_refines (first : Option U32) (more : Bool) :
    valid_suffix first more
      ⦃ yes => yes = true ↔ more = false ∧ ∀ c ∈ first, unicodeBreak c.val ⦄ := by
  cases more <;> cases first <;> simp [valid_suffix, WP.spec_ok]
  split <;> simp [WP.spec_ok, unicodeBreak] <;> try decide
  rename_i h133 h8232 h8233
  simp only [UScalar.eq_equiv] at h133 h8232 h8233
  exact ⟨h133, h8232, h8233⟩

end DnsResolution.Proofs
