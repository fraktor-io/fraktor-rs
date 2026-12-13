import HeavyQueueGuard

/-! Pure start-wait step and non-blocking poll decision rules for
`TestActorRef::wait_for_start` and `TestFsmRef::start` (#2008).

Source specification (Quint):
* `crates/fraktor-actor/specs/execution_permit.qnt`:
  - `InvDeadlineWaitNeverBlocksOnPermit`
  - `deadlineWaitProbeWith` / `tryLendProbe`
  - `stepDeadlineWait` / `deadlineWaitUsesTryLendTest`

Rust counterpart:
* `crates/fraktor-testkit/src/test_actor_ref/start_wait_step.rs`:
  - `StartWaitStep::decide`
  - `StartWaitStep::should_sleep`
  - `StartWaitStep::bounded_sleep`

Informal argument:
* `decide` checks mailbox closure (`isClosed`) and startup completion (`hasStarted`)
  before the deadline (`beforeDeadline`). Thus whenever `hasStarted` or `isClosed`
  holds, the loop terminates immediately as `started` or `failedToStart`; when
  neither holds and the deadline has been reached (`beforeDeadline = false`),
  `decide` returns `timedOut` unconditionally.
* `shouldSleep` maps the non-blocking `try_run_one` outcome (`Option Bool`) so that
  only `some true` (work delivered) skips sleeping, whereas `none` (permit held by
  another thread, `REFUSED` in `execution_permit.qnt`) and `some false` (idle)
  yield to a bounded sleep clamped by `min remaining cap`.
* All decision properties follow by finite case analysis over booleans and
  `Option Bool`, and the sleep bound follows directly from `Nat.min_le_left` and
  `Nat.min_le_right`. -/

namespace StartWait

/-- Pure outcome of one lock-free start-wait iteration, matching
`StartWaitStep` in `crates/fraktor-testkit/src/test_actor_ref/start_wait_step.rs`. -/
inductive StartWaitStep where
  | started
  | failedToStart
  | timedOut
  | driveNonBlocking
  deriving DecidableEq, Repr

/-- Pure step decision matching `StartWaitStep::decide`. -/
def decide (hasStarted isClosed beforeDeadline failIfClosedAfterStart : Bool) : StartWaitStep :=
  if isClosed && (!hasStarted || failIfClosedAfterStart) then
    .failedToStart
  else if hasStarted then
    .started
  else if !beforeDeadline then
    .timedOut
  else
    .driveNonBlocking

/-- Pure poll sleep decision matching `StartWaitStep::should_sleep`. -/
def shouldSleep (tryRunOutcome : Option Bool) : Bool :=
  match tryRunOutcome with
  | some true => false
  | _ => true

/-- Pure bounded sleep calculation in nanoseconds matching `StartWaitStep::bounded_sleep`. -/
def boundedSleepNanos (remaining cap : Nat) : Nat :=
  min remaining cap

/-- When startup has not completed and the mailbox is still open, reaching the
deadline always terminates the wait with `timedOut`. -/
theorem timed_out_when_unstarted_and_open_at_deadline (failIfClosedAfterStart : Bool) :
    decide false false false failIfClosedAfterStart = .timedOut := by
  cases failIfClosedAfterStart <;> rfl

/-- Once startup has completed or the mailbox has closed, the loop never drives
another step and never reports a timeout. -/
theorem never_continues_when_started_or_closed
    (hasStarted isClosed beforeDeadline failIfClosedAfterStart : Bool)
    (h : hasStarted = true ∨ isClosed = true) :
    decide hasStarted isClosed beforeDeadline failIfClosedAfterStart ≠ .driveNonBlocking ∧
    decide hasStarted isClosed beforeDeadline failIfClosedAfterStart ≠ .timedOut := by
  cases hasStarted <;> cases isClosed <;> cases beforeDeadline <;> cases failIfClosedAfterStart <;>
    simp [decide] at h ⊢

/-- A mailbox that closed before startup always fails startup, regardless of the
deadline or post-start closure policy. -/
theorem closed_before_start_always_fails (beforeDeadline failIfClosedAfterStart : Bool) :
    decide false true beforeDeadline failIfClosedAfterStart = .failedToStart := by
  cases beforeDeadline <;> cases failIfClosedAfterStart <;> rfl

/-- An actor that has started with an open mailbox always succeeds, regardless
of the deadline or post-start closure policy. -/
theorem started_and_open_always_succeeds (beforeDeadline failIfClosedAfterStart : Bool) :
    decide true false beforeDeadline failIfClosedAfterStart = .started := by
  cases beforeDeadline <;> cases failIfClosedAfterStart <;> rfl

/-- A non-blocking drive step is attempted if and only if the actor is still
unstarted, open, and before its deadline. -/
theorem drive_only_when_pending_before_deadline
    (hasStarted isClosed beforeDeadline failIfClosedAfterStart : Bool) :
    decide hasStarted isClosed beforeDeadline failIfClosedAfterStart = .driveNonBlocking ↔
    (hasStarted = false ∧ isClosed = false ∧ beforeDeadline = true) := by
  cases hasStarted <;> cases isClosed <;> cases beforeDeadline <;> cases failIfClosedAfterStart <;>
    simp [decide]

/-- When `try_run_one` returns `none` (another thread holds the execution
permit, `REFUSED` in `execution_permit.qnt`), the caller yields to a bounded
sleep instead of blocking on the permit. -/
theorem busy_permit_never_blocks_and_sleeps : shouldSleep none = true := by
  rfl

/-- When `try_run_one` returns `some false` (idle), the caller yields to a
bounded sleep. -/
theorem idle_step_sleeps : shouldSleep (some false) = true := by
  rfl

/-- When `try_run_one` returns `some true` (work delivered), the caller re-checks
immediately without sleeping. -/
theorem delivered_step_rechecks_without_sleep : shouldSleep (some true) = false := by
  rfl

/-- The clamped sleep duration never exceeds either the remaining time until the
deadline or the polling cap. -/
theorem bounded_sleep_within_remaining_and_cap (remaining cap : Nat) :
    boundedSleepNanos remaining cap ≤ remaining ∧ boundedSleepNanos remaining cap ≤ cap := by
  exact ⟨Nat.min_le_left remaining cap, Nat.min_le_right remaining cap⟩

end StartWait
