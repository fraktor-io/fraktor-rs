-- SPDX-License-Identifier: Apache-2.0
import MdLinks.Funs

open Aeneas Aeneas.Std Result
namespace md_links_domain

theorem untracked_missing (s : Lang) (t : Target) (sibling switcher : Bool) :
    verdict ⟨s, t, false, sibling, switcher⟩ = ok Verdict.Missing := rfl

theorem switcher_valid (s : Lang) (t : Target) (sibling : Bool) :
    verdict ⟨s, t, true, sibling, true⟩ = ok Verdict.Valid := rfl

theorem en_to_ja_rejected (sibling : Bool) :
    verdict ⟨Lang.En, Target.Markdown Lang.Ja, true, sibling, false⟩ = ok Verdict.EnToJa := by
  cases sibling <;> rfl

theorem ja_to_en_rejected :
    verdict ⟨Lang.Ja, Target.Markdown Lang.En, true, true, false⟩ = ok Verdict.JaToEn := rfl

theorem single_language_valid :
    verdict ⟨Lang.Ja, Target.Markdown Lang.En, true, false, false⟩ = ok Verdict.Valid := rfl

theorem same_language_valid (l : Lang) (sibling switcher : Bool) :
    verdict ⟨l, Target.Markdown l, true, sibling, switcher⟩ = ok Verdict.Valid := by
  cases l <;> cases sibling <;> cases switcher <;> rfl

theorem other_target_valid (s : Lang) (sibling switcher : Bool) :
    verdict ⟨s, Target.Other, true, sibling, switcher⟩ = ok Verdict.Valid := by
  cases s <;> cases sibling <;> cases switcher <;> rfl

end md_links_domain
