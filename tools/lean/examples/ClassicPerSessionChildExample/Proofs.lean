import ClassicPerSessionChildExample.Spec

/-! From `crates/actor/kernel/specs/boundary/classic_per_session_child_example_boundary.qnt`.
`collect` models updating the matching field in Session::receive. The per-child
`complete` invariant gives `bothRequired` for Alice and Bobby independently.
`ready` models the value returned before receive sends the reply and stops. -/

namespace ClassicPerSessionChildExample

theorem emptyComplete : complete empty := rfl

theorem collectPreservesComplete (s : Session) (reply : Reply) (h : complete s) :
    complete (collect s reply) := by
  by_cases stopped : s.done = true
  · simpa [collect, stopped] using h
  · cases reply <;> simp [collect, stopped, complete]

theorem readyIffBoth (who owner k w : String) (s : Session) :
    ready who s = some (owner, k, w) ↔
      who = owner ∧ s.keys = some k ∧ s.wallet = some w := by
  cases s with
  | mk keys wallet done => cases keys <;> cases wallet <;> simp [ready]

theorem readyIffDone (who : String) (s : Session) (h : complete s) :
    (ready who s).isSome = s.done := by
  rw [show s.done = (s.keys.isSome && s.wallet.isSome) from h]
  cases s with
  | mk keys wallet done => cases keys <;> cases wallet <;> rfl

theorem eitherOrder (who k w : String) :
    ready who (collect (collect empty (.keys k)) (.wallet w)) = some (who, k, w) ∧
    ready who (collect (collect empty (.wallet w)) (.keys k)) = some (who, k, w) :=
  ⟨rfl, rfl⟩

theorem repeatedKeys (who old k w : String) :
    let s := collect (collect empty (.keys old)) (.keys k)
    ready who s = none ∧ ready who (collect s (.wallet w)) = some (who, k, w) :=
  ⟨rfl, rfl⟩

theorem repeatedWallet (who old k w : String) :
    let s := collect (collect empty (.wallet old)) (.wallet w)
    ready who s = none ∧ ready who (collect s (.keys k)) = some (who, k, w) :=
  ⟨rfl, rfl⟩

theorem stoppedUnchanged (s : Session) (reply : Reply) (h : s.done = true) :
    collect s reply = s := by
  simp [collect, h]

end ClassicPerSessionChildExample
