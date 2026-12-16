import HeavyQueueGuard

/- Classic TailChopping.receive and classic_tail_chopping_example.qnt.
   The scheduler supplies the deadlines. A stopped actor receives no more messages. -/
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

theorem unrelatedMessage : dispatch false .other = .ignore := rfl

def stops : Decision → Bool
  | .timeOut | .found _ => true
  | .startBackup | .ignore => false

theorem oneOutcome (first next : Event) (terminal : stops (dispatch false first) = true) :
    dispatch (stops (dispatch false first)) next = .ignore := by
  exact congrArg (fun stopped => dispatch stopped next) terminal

theorem replyStops (value : String) : stops (dispatch false (.reply value)) = true := rfl

theorem timeoutStops : stops (dispatch false .finalDeadline) = true := rfl

theorem backupKeepsRaceOpen : stops (dispatch false .tryBackup) = false := rfl

end ClassicTailChopping
