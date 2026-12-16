/-!
`classic_tail_chopping_example.qnt` counts elapsed ticks before each transition.
`TailChopping::pre_start` sends the primary request and arms TryBackup.
In `examples/src/classic_tail_chopping/tail_chopping.rs`, `receive` matches
Deadline before Reply. These message types are disjoint. TryBackup sends a
second lookup and arms Final. Only TimedOut and Found reach ctx.stop.
The stopped flag models the runtime discarding later deliveries.
-/
namespace ClassicTailChopping

inductive Event
  | tryBackup
  | finalDeadline
  | reply (value : String)
  | other

inductive Decision
  | startBackup
  | timeOut
  | found (value : String)
  | ignore

def dispatch (stopped : Bool) (event : Event) : Decision :=
  if stopped then .ignore else
    match event with
    | .tryBackup => .startBackup
    | .finalDeadline => .timeOut
    | .reply value => .found value
    | .other => .ignore

/-- The replay observes TryBackup at tick 2 and Final at tick 5. -/
def tick (elapsed : Nat) : Event :=
  if elapsed = 1 then .tryBackup else if elapsed = 4 then .finalDeadline else .other

theorem delayedBackup (elapsed : Nat) :
    dispatch false (tick elapsed) = .startBackup ↔ elapsed = 1 := by
  by_cases h : elapsed = 1
  · subst elapsed
    simp [tick, dispatch]
  · by_cases k : elapsed = 4 <;> simp [tick, dispatch, h, k]

theorem finalDeadline (elapsed : Nat) :
    dispatch false (tick elapsed) = .timeOut ↔ elapsed = 4 := by
  by_cases h : elapsed = 1
  · subst elapsed
    simp [tick, dispatch]
  · by_cases k : elapsed = 4 <;> simp [tick, dispatch, h, k]

theorem replyWins (value : String) :
    dispatch false (.reply value) = .found value := rfl

theorem ignoreWhileRunning (event : Event) :
    (dispatch false event = .ignore) = (event = .other) := by
  apply propext
  cases event <;> simp [dispatch]

theorem stoppedTakesPriority (event : Event) : dispatch true event = .ignore := rfl

def stops : Decision → Bool
  | .timeOut | .found _ => true
  | .startBackup | .ignore => false

theorem terminalMessages (event : Event) :
    stops (dispatch false event) = true ↔ event = .finalDeadline ∨ ∃ value, event = .reply value := by
  cases event <;> simp [dispatch, stops]

theorem oneOutcome (first next : Event) (terminal : stops (dispatch false first) = true) :
    dispatch (stops (dispatch false first)) next = .ignore := by
  exact congrArg (fun stopped => dispatch stopped next) terminal

theorem replyStops (value : String) : stops (dispatch false (.reply value)) = true := rfl

theorem timeoutStops : stops (dispatch false .finalDeadline) = true := rfl

theorem backupKeepsRaceOpen : stops (dispatch false .tryBackup) = false := rfl

/-- Quint chooses one action per step. Mailbox order breaks the race. -/
theorem replyBeforeFinal (value : String) :
    dispatch (stops (dispatch false (.reply value))) .finalDeadline = .ignore :=
  oneOutcome (.reply value) .finalDeadline (replyStops value)

theorem finalBeforeReply (value : String) :
    dispatch (stops (dispatch false .finalDeadline)) (.reply value) = .ignore :=
  oneOutcome .finalDeadline (.reply value) timeoutStops

theorem replyAfterBackup (value : String) :
    dispatch (stops (dispatch false .tryBackup)) (.reply value) = .found value := rfl

end ClassicTailChopping

#print axioms ClassicTailChopping.delayedBackup
#print axioms ClassicTailChopping.finalDeadline
#print axioms ClassicTailChopping.replyWins
#print axioms ClassicTailChopping.ignoreWhileRunning
#print axioms ClassicTailChopping.stoppedTakesPriority
#print axioms ClassicTailChopping.terminalMessages
#print axioms ClassicTailChopping.oneOutcome
#print axioms ClassicTailChopping.replyStops
#print axioms ClassicTailChopping.timeoutStops
#print axioms ClassicTailChopping.backupKeepsRaceOpen
#print axioms ClassicTailChopping.replyBeforeFinal
#print axioms ClassicTailChopping.finalBeforeReply
#print axioms ClassicTailChopping.replyAfterBackup
