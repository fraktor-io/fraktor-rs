/-
Proofs about `SystemStashLevel`
(`crates/actor/kernel-domain/src/dispatch/mailbox/system_stash_level.rs`, #115), against the Spec
translated from `stateOf` and `shouldStash` of
`crates/actor/kernel/specs/impl/actor_termination_impl.qnt`:

| what holds | source | theorem |
|---|---|---|
| the level of an actor is `stateOf` | `ActorCell.scala:501-504` | `new_refines` |
| a level sets aside what `shouldStash` says | `ActorCell.scala:515-520` | `should_stash_refines` |
| the levels compare as Pekko's numbers | `ActorCell.scala:405-407`, `:548` | `is_below_refines` |
| state 0 sets nothing aside | `ActorCell.scala:517` | `default_stashes_nothing` |
| state 1 sets aside `Failed` alone | `ActorCell.scala:518` | `suspended_stashes_only_failed` |
| a higher state sets aside strictly more | `ActorCell.scala:546-547` | `a_higher_level_stashes_strictly_more` |
| six kinds are never set aside | `sysmsg/SystemMessage.scala:222-287` | `six_kinds_are_never_stashed` |
| `can_stash` is whether some level stashes | `ActorCell.scala:515-520` | `can_stash_iff_some_level_stashes` |
| asking `can_stash` first changes no answer | `ActorCell.scala:515-520` | `can_stash_guard_changes_nothing` |

They hold for each of the three levels, each of the ten kinds and every pair of booleans.
-/
import SystemStashLevel.Funs
import SystemStashLevel.Spec

namespace SystemStashLevel.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_kernel_domain SystemStashLevel.Spec

abbrev Level := dispatch.mailbox.system_stash_level.SystemStashLevel
abbrev RustKind := dispatch.mailbox.closed_system_message_kind.ClosedSystemMessageKind

/-- Abstraction from the extracted `SystemStashLevel` to `Spec.State`. -/
def absLevel : Level → State
  | .Default => .defaultState
  | .Suspended => .suspendedState
  | .WaitingForChildren => .suspendedWaitForChildrenState

/-- Abstraction from the extracted `ClosedSystemMessageKind` to `Spec.Kind`. -/
def absKind : RustKind → Kind
  | .Create => .create
  | .Suspend => .suspend
  | .Resume => .resume
  | .Recreate => .recreate
  | .Failed => .failed
  | .Terminate => .terminate
  | .Supervise => .supervise
  | .Watch => .watch
  | .Unwatch => .unwatch
  | .DeathWatchNotification => .deathWatchNotification

/- Informal: case split on the two booleans. -/
theorem new_refines (waits suspended : Bool) :
    ∃ level,
      dispatch.mailbox.system_stash_level.SystemStashLevel.new waits suspended = ok level ∧
      absLevel level = stateOf waits suspended := by
  cases waits <;> cases suspended <;> exact ⟨_, rfl, rfl⟩

/- Informal: case split on the three levels and the ten kinds. -/
theorem should_stash_refines (level : Level) (kind : RustKind) :
    ∃ stashed,
      dispatch.mailbox.system_stash_level.SystemStashLevel.should_stash level kind = ok stashed ∧
      (stashed = true ↔ ShouldStash (absLevel level) (absKind kind)) := by
  cases level <;> cases kind <;>
    exact ⟨_, rfl, by simp [ShouldStash, StashWhenFailed, StashWhenWaitingForChildren, absLevel, absKind]⟩

/- Informal: case split on the nine pairs of levels. -/
theorem is_below_refines (level before : Level) :
    ∃ below,
      dispatch.mailbox.system_stash_level.SystemStashLevel.is_below level before = ok below ∧
      (below = true ↔ (absLevel level).code < (absLevel before).code) := by
  cases level <;> cases before <;>
    simp [dispatch.mailbox.system_stash_level.SystemStashLevel.is_below, absLevel, State.code]

/- Informal: case split on the ten kinds. -/
theorem default_stashes_nothing (kind : RustKind) :
    dispatch.mailbox.system_stash_level.SystemStashLevel.should_stash .Default kind = ok false := by
  cases kind <;> rfl

/- Informal: case split on the ten kinds. -/
theorem suspended_stashes_only_failed (kind : RustKind) :
    dispatch.mailbox.system_stash_level.SystemStashLevel.should_stash .Suspended kind = ok true ↔
      kind = .Failed := by
  cases kind <;> simp [dispatch.mailbox.system_stash_level.SystemStashLevel.should_stash]

/- Informal: from 0 to 1 the kind that is new is `Failed`; from 0 or 1 to 2 it is `Suspend`. What the
lower level sets aside, the higher one does too, by a case split on the kinds. -/
theorem a_higher_level_stashes_strictly_more (lower higher : Level)
    (order : (absLevel lower).code < (absLevel higher).code) :
    (∀ kind,
      dispatch.mailbox.system_stash_level.SystemStashLevel.should_stash lower kind = ok true →
      dispatch.mailbox.system_stash_level.SystemStashLevel.should_stash higher kind = ok true) ∧
    ∃ kind,
      dispatch.mailbox.system_stash_level.SystemStashLevel.should_stash higher kind = ok true ∧
      dispatch.mailbox.system_stash_level.SystemStashLevel.should_stash lower kind = ok false := by
  cases lower <;> cases higher <;> simp only [absLevel, State.code] at order <;>
    first
    | exact absurd order (by decide)
    | refine ⟨fun kind => ?_, .Failed, rfl, rfl⟩
      cases kind <;> simp [dispatch.mailbox.system_stash_level.SystemStashLevel.should_stash]
    | refine ⟨fun kind => ?_, .Suspend, rfl, rfl⟩
      cases kind <;> simp [dispatch.mailbox.system_stash_level.SystemStashLevel.should_stash]

/- Informal: case split on the levels, for each of the six kinds. -/
theorem six_kinds_are_never_stashed (level : Level) (kind : RustKind)
    (six : kind ∈ ([.Watch, .Unwatch, .DeathWatchNotification, .Create, .Terminate, .Supervise] :
      List RustKind)) :
    dispatch.mailbox.system_stash_level.SystemStashLevel.should_stash level kind = ok false := by
  cases level <;> cases kind <;> first | rfl | simp at six

/- Informal: case split on the ten kinds; the witness is the wait for children, and no level stashes
the six other kinds. -/
theorem can_stash_iff_some_level_stashes (kind : RustKind) :
    ∃ stashable,
      dispatch.mailbox.system_stash_level.SystemStashLevel.can_stash kind = ok stashable ∧
      (stashable = true ↔ ∃ state, ShouldStash state (absKind kind)) := by
  cases kind <;>
    exact ⟨_, rfl, by simp [ShouldStash, StashWhenFailed, StashWhenWaitingForChildren, absKind]⟩

/- Informal: case split on the three levels and the ten kinds. The kernel asks `can_stash` before it
reads the level of the actor, and gets the answer of `shouldStash` all the same. -/
theorem can_stash_guard_changes_nothing (level : Level) (kind : RustKind) :
    (do
      let stashable ← dispatch.mailbox.system_stash_level.SystemStashLevel.can_stash kind
      if stashable then
        dispatch.mailbox.system_stash_level.SystemStashLevel.should_stash level kind
      else ok false) =
      dispatch.mailbox.system_stash_level.SystemStashLevel.should_stash level kind := by
  cases level <;> cases kind <;>
    simp [dispatch.mailbox.system_stash_level.SystemStashLevel.can_stash,
      dispatch.mailbox.system_stash_level.SystemStashLevel.should_stash]

end SystemStashLevel.Proofs
