-- SPDX-License-Identifier: Apache-2.0
import ChromePin.Funs

open Aeneas Aeneas.Std Result
namespace chrome_pin_domain

/-- A build is pinned for Linux and macOS on x86-64 and AArch64, and for nothing else. -/
theorem platform_pinned :
    platform Os.Linux Arch.X86_64 = ok (some Platform.Linux64) ∧
      platform Os.Linux Arch.Aarch64 = ok (some Platform.LinuxArm64) ∧
      platform Os.Macos Arch.Aarch64 = ok (some Platform.MacArm64) ∧
      platform Os.Macos Arch.X86_64 = ok (some Platform.MacX64) := ⟨rfl, rfl, rfl, rfl⟩

theorem platform_other (os : Os) (arch : Arch) (h : os = Os.Other ∨ arch = Arch.Other) :
    platform os arch = ok none := by
  cases os <;> cases arch <;> first | rfl | (simp at h)

theorem equal_loop_spec (digest want : Array U8 32#usize) (i : Usize) (hi : i.val ≤ 32)
    (hpre : ∀ k < i.val, digest.val[k]? = want.val[k]?) :
    equal_loop digest want i ⦃ r => (r = true ↔ digest = want) ⦄ := by
  unfold equal_loop
  refine loop.spec_decr_nat
    (fun i : Usize => 32 - i.val)
    (fun i => i.val ≤ 32 ∧ ∀ k < i.val, digest.val[k]? = want.val[k]?)
    _ _ _ ?_ ⟨hi, hpre⟩
  rintro i ⟨hi, hpre⟩
  have hd : digest.val.length = 32 := by simp
  have hw : want.val.length = 32 := by simp
  unfold equal_loop.body
  split
  · rename_i hlt
    step as ⟨x, hx⟩
    step as ⟨y, hy⟩
    have hxd : digest.val[i.val]? = some x := by
      rw [List.getElem?_eq_getElem (by scalar_tac)]; simp [hx]
    have hyw : want.val[i.val]? = some y := by
      rw [List.getElem?_eq_getElem (by scalar_tac)]; simp [hy]
    split
    · rename_i hne
      simp only [WP.spec_ok, Bool.false_eq_true, false_iff]
      intro heq
      subst heq
      rw [hxd] at hyw
      simp at hyw
      simp [hyw] at hne
    · rename_i heq
      step as ⟨i1, hi1⟩
      refine ⟨by scalar_tac, fun k hk => ?_, by scalar_tac⟩
      rcases Nat.lt_or_ge k i.val with hk' | hk'
      · exact hpre k hk'
      · have hki : k = i.val := by scalar_tac
        subst hki
        have hxy : x = y := UScalar.eq_of_val_eq (by simpa using heq)
        rw [hxd, hyw, hxy]
  · rename_i hge
    simp only [WP.spec_ok, true_iff]
    apply Std.Array.ext
    apply List.ext_getElem?
    intro k
    by_cases hk : k < 32
    · exact hpre k (by scalar_tac)
    · rw [List.getElem?_eq_none (by scalar_tac), List.getElem?_eq_none (by scalar_tac)]

/-- Two digests compare equal exactly when they are the same. -/
theorem equal_spec (a b : Array U8 32#usize) : equal a b ⦃ r => (r = true ↔ a = b) ⦄ := by
  unfold equal
  exact equal_loop_spec a b 0#usize (by simp) (by intro k hk; simp at hk)

/-- The download is accepted exactly when its SHA-256 is the pinned one. -/
theorem verified_spec (p : Platform) (digest : Array U8 32#usize) :
    verified p digest ⦃ r => ∃ want, pinned p = ok want ∧ (r = true ↔ digest = want) ⦄ := by
  unfold verified
  cases p <;> simp only [pinned, bind_ok, bind_tc_ok] <;>
    exact WP.spec_mono (equal_spec digest _) (fun r hr => ⟨_, rfl, hr⟩)

/-- The extracted binary is accepted exactly when its SHA-256 is the pinned one. -/
theorem binary_verified_spec (p : Platform) (digest : Array U8 32#usize) :
    binary_verified p digest ⦃ r => ∃ want, pinned_binary p = ok want ∧ (r = true ↔ digest = want) ⦄ := by
  unfold binary_verified
  cases p <;> simp only [pinned_binary, bind_ok, bind_tc_ok] <;>
    exact WP.spec_mono (equal_spec digest _) (fun r hr => ⟨_, rfl, hr⟩)

/-- A digest that differs from the pinned one in any byte is refused. -/
theorem other_digest_refused (p : Platform) (digest want : Array U8 32#usize) (hp : pinned p = ok want)
    (hne : digest ≠ want) : verified p digest ⦃ r => r = false ⦄ := by
  refine WP.spec_mono (verified_spec p digest) ?_
  rintro r ⟨w, hw, hr⟩
  have hww : want = w := by rw [hp] at hw; simpa using hw
  subst hww
  cases r
  · rfl
  · exact absurd (hr.mp rfl) hne


/-- A binary that differs from the pinned one in any byte is refused, so a zip or a binary changed
after the zip was verified never installs. -/
theorem other_binary_refused (p : Platform) (digest want : Array U8 32#usize)
    (hp : pinned_binary p = ok want) (hne : digest ≠ want) :
    binary_verified p digest ⦃ r => r = false ⦄ := by
  refine WP.spec_mono (binary_verified_spec p digest) ?_
  rintro r ⟨w, hw, hr⟩
  have hww : want = w := by rw [hp] at hw; simpa using hw
  subst hww
  cases r
  · rfl
  · exact absurd (hr.mp rfl) hne

end chrome_pin_domain
