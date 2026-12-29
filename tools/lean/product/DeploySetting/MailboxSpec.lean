import RestartHistory.Types

/-! The mailbox read in `created` of
`crates/actor/kernel/specs/interface/balancing_pool_mailbox_contract.qnt:101-115`.
Pekko v2.0.0 `Balancing.scala:129-136` selects the section. `Dispatchers.scala:341-354`
checks for a path and reads its string before looking up the queue. A name may still
fail lookup or refer to an incompatible queue. -/

namespace DeploySetting.MailboxSpec

open Aeneas Aeneas.Std fraktor_actor_domain

abbrev Setting := actor.pool_mailbox_setting.PoolMailboxSetting
abbrev Decision := actor.pool_mailbox_decision.PoolMailboxDecision

/-- Every spelling that can request a lookup. In particular, no trimming or number
normalization may change which mailbox the dispatcher looks up. -/
def Names (s : Setting) (key : Str) : Prop :=
  s = .Text key ∨ s = .Number key ∨
    (s = .Boolean true ∧ toStr "true" = key) ∨ (s = .Boolean false ∧ toStr "false" = key)

/-- The preimage of each observable result of the read. An object can occupy the
path itself or just its child paths. An unresolved value has no spelling yet. -/
def Reads (s : Setting) (d : Decision) : Prop :=
  (d = .DefaultQueue ↔ s = .Missing false ∨ s = .Null) ∧
  (∀ key, d = .Named key ↔ Names s key) ∧
  (d = .WrongType ↔ s = .List ∨ s = .Object ∨ s = .Missing true) ∧
  (d = .NotResolved ↔ s = .Substitution ∨ s = .DelayedMerge)

end DeploySetting.MailboxSpec
