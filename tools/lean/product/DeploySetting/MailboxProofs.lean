import RestartHistory.Funs
import DeploySetting.MailboxSpec

/-! The read before `create` in
`crates/actor/kernel/specs/interface/balancing_pool_mailbox_contract.qnt`.
`theNamedMailboxIsShared` requires the right lookup key and `aRefusalNamesItsReason`
distinguishes a type error from a failed lookup (`Dispatchers.scala:341-354`). -/

namespace DeploySetting.MailboxProofs

open Aeneas Aeneas.Std Result fraktor_actor_domain DeploySetting.MailboxSpec

/- Split only on the shape and the two boolean observations. Each scalar spelling
remains arbitrary, as does the lookup key in the reverse implication. -/
theorem classify_refines (s : Setting) :
    ∃ d, actor.pool_mailbox_setting.PoolMailboxSetting.classify s = ok d ∧ Reads s d := by
  rcases s with (_ | _) | _ | (_ | _) | n | t | _ | _ | _ | _ <;>
    simp [actor.pool_mailbox_setting.PoolMailboxSetting.classify, Reads, Names]

/-- The `mutantWrongTypeCountsAsNone` replay must also fail when a merge leaves only
the child paths of a nonempty object. -/
theorem refutes_mutant_wrong_type_counts_as_none :
    ¬Reads .List .DefaultQueue ∧ ¬Reads .Object .DefaultQueue ∧
      ¬Reads (.Missing true) .DefaultQueue := by
  simp [Reads]

end DeploySetting.MailboxProofs
