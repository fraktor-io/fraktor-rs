/-
Proofs about `RouterDeclaration::warns_of_ignored_router`
(`crates/actor/domain/src/routing/router_declaration.rs`) against the definitions of `Spec.lean`.

Source: `crates/actor/kernel/specs/interface/actor_debug_settings_contract.qnt`. `counts_the_warnings`
translates `warnings`, which the actions `createActor` and `createPool` add up.
`warns_only_with_the_setting` translates `warnsOnlyWithTheSetting`.

No theorem has a hypothesis on the inputs. `answers_one` shows that each of the 8 inputs has exactly
one answer, so none is left out.
-/
import RouterDeclaration.Funs
import RouterDeclaration.Spec

namespace RouterDeclaration.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_domain RouterDeclaration.Spec

/-- The call ends without a panic and with `answer`. -/
def Answers (inCode inConfig isChecked answer : Bool) : Prop :=
  routing.router_declaration.RouterDeclaration.warns_of_ignored_router
    { in_code := inCode, in_config := inConfig } isChecked = ok answer

/- Informal: no branch fails, and the answer is a function of the input. -/
theorem answers_one (inCode inConfig isChecked : Bool) :
    ∃! answer, Answers inCode inConfig isChecked answer := by
  cases inCode <;> cases inConfig <;> cases isChecked <;>
    simp [Answers, routing.router_declaration.RouterDeclaration.warns_of_ignored_router]

/- Informal: the answer is yes exactly where the provider of Pekko warns, whatever router the `Props`
have, and whether the deployer finds no entry, an entry without a router, or one with a router. -/
theorem warns_iff (isChecked : Bool) (props : RouterConfig) (found : Option RouterConfig) :
    Answers props.isRouter (foundRouter found) isChecked true ↔ Warns isChecked props found := by
  constructor
  · rcases found with _ | _ | _ <;> cases props <;> cases isChecked <;>
      simp [Answers, routing.router_declaration.RouterDeclaration.warns_of_ignored_router,
        RouterConfig.isRouter, foundRouter]
    exact .ignored .entry
  · rintro ⟨⟨⟩⟩
    simp [Answers, routing.router_declaration.RouterDeclaration.warns_of_ignored_router,
      RouterConfig.isRouter, foundRouter]

/- Informal: where the log lets warnings through, one warning for each actor that the answer names is
what the contract counts, for every number of actors. -/
theorem counts_the_warnings (settings : Settings) (inCode inConfig : Bool) (actors : Nat) :
    ∃ answer, Answers inCode inConfig settings.misconfiguration answer ∧
      (if answer && settings.logsWarnings then actors else 0) =
        warnings settings inCode inConfig actors := by
  obtain ⟨misconfiguration, logsWarnings⟩ := settings
  cases inCode <;> cases inConfig <;> cases misconfiguration <;> cases logsWarnings <;>
    simp [Answers, routing.router_declaration.RouterDeclaration.warns_of_ignored_router, warnings]

/- Informal: with the flag off, nothing is warned of. -/
theorem warns_only_with_the_setting (inCode inConfig : Bool) :
    Answers inCode inConfig false false := by
  cases inCode <;> cases inConfig <;>
    simp [Answers, routing.router_declaration.RouterDeclaration.warns_of_ignored_router]

/- Informal: a router in the code takes the settings of the deployment, so none is ignored. -/
theorem a_router_in_code_is_never_warned_of (inConfig isChecked : Bool) :
    Answers true inConfig isChecked false := by
  cases inConfig <;> cases isChecked <;>
    simp [Answers, routing.router_declaration.RouterDeclaration.warns_of_ignored_router]

end RouterDeclaration.Proofs
