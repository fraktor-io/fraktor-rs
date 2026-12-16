import HeavyQueueGuard
import ClassicPerSessionChildExample.Spec

/-! From `crates/fraktor-actor/specs/classic_per_session_child_example.qnt`.
`init` and `collect` establish and preserve `complete` for either session in
`bothRequired`. A stopped child ignores further replies. -/

namespace ClassicPerSessionChildExample

theorem readyIffBoth (keys wallet : Bool) :
    ready keys wallet = true ↔ keys = true ∧ wallet = true := by
  simp [ready]

theorem emptyComplete : complete empty := rfl

theorem collectPreservesComplete (s : Session) (reply : Reply) (h : complete s) :
    complete (collect s reply) := by
  by_cases stopped : s.done = true
  · simpa [collect, stopped] using h
  · cases reply <;> simp [collect, stopped, complete, ready]

theorem stoppedUnchanged (s : Session) (reply : Reply) (h : s.done = true) :
    collect s reply = s := by
  simp [collect, h]

end ClassicPerSessionChildExample
