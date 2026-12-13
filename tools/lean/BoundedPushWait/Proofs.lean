import HeavyQueueGuard

/-! Bounded-queue wait decisions (#1512).

Source specification (Quint):
* `crates/fraktor-actor/specs/bounded_push_wait.qnt`:
  - `immediateNeverBlocks`
  - `infiniteNeverTimesOut`
  - `enterWait` / `timeOut`

Rust counterpart:
* `crates/fraktor-actor-kernel/src/kernel/dispatch/push_wait_decision.rs`:
  - `PushWaitDecision::decide`

Informal argument:
* `decide` checks `capacity = 0` first (`giveUp`), then `hasRoom = true`
  (`retryNow`, even when `spent ≥ limit` or `immediate`, matching
  `LinkedBlockingQueue.offer`), then branches on `PushTimeout` and `hostCanWait`.
  Finite sleeps are clamped to `min (limit - spent) maxSleep`. -/

namespace BoundedPushWait

/-- Pure representation of `PushTimeout` in nanoseconds. -/
inductive PushTimeout where
  | immediate
  | finite (limitNanos : Nat)
  | infinite
  deriving DecidableEq, Repr

/-- Mirrors `PushWaitDecision`. -/
inductive PushWaitDecision where
  | retryNow
  | sleep (nanos : Nat)
  | giveUp
  deriving DecidableEq, Repr

/-- Mirrors `PushWaitDecision::decide`. -/
def decide
    (capacity : Nat)
    (hasRoom : Bool)
    (timeout : PushTimeout)
    (spentNanos : Nat)
    (hostCanWait : Bool)
    (maxSleepNanos : Nat) : PushWaitDecision :=
  if capacity = 0 then
    .giveUp
  else if hasRoom then
    .retryNow
  else
    match timeout with
    | .immediate => .giveUp
    | .finite limit =>
      if spentNanos ≥ limit || !hostCanWait then
        .giveUp
      else
        .sleep (min (limit - spentNanos) maxSleepNanos)
    | .infinite =>
      if !hostCanWait then
        .giveUp
      else
        .sleep maxSleepNanos

/-- A queue of capacity zero always gives up without waiting. -/
theorem zero_capacity_always_gives_up
    (hasRoom : Bool) (timeout : PushTimeout) (spentNanos : Nat)
    (hostCanWait : Bool) (maxSleepNanos : Nat) :
    decide 0 hasRoom timeout spentNanos hostCanWait maxSleepNanos = .giveUp := by
  rfl

/-- When capacity > 0 and room is available, `decide` always returns `retryNow`
even if `spentNanos ≥ limit` or `timeout = immediate` (`LinkedBlockingQueue.offer`). -/
theorem room_precedes_timeout
    (capacity : Nat) (hCap : capacity ≠ 0) (timeout : PushTimeout)
    (spentNanos : Nat) (hostCanWait : Bool) (maxSleepNanos : Nat) :
    decide capacity true timeout spentNanos hostCanWait maxSleepNanos = .retryNow := by
  simp [decide, hCap]

/-- Corresponds to `immediateNeverBlocks` in `bounded_push_wait.qnt`:
an `immediate` timeout never sleeps when the queue is full. -/
theorem immediate_never_sleeps
    (capacity : Nat) (spentNanos : Nat) (hostCanWait : Bool) (maxSleepNanos : Nat) :
    decide capacity false .immediate spentNanos hostCanWait maxSleepNanos = .giveUp := by
  by_cases hCap : capacity = 0 <;> simp [decide, hCap]

/-- Corresponds to `infiniteNeverTimesOut` in `bounded_push_wait.qnt`:
when capacity > 0 and the host can wait, an `infinite` timeout never gives up
when full and sleeps for `maxSleepNanos`. -/
theorem infinite_never_gives_up_when_host_can_wait
    (capacity : Nat) (hCap : capacity ≠ 0) (spentNanos maxSleepNanos : Nat) :
    decide capacity false .infinite spentNanos true maxSleepNanos = .sleep maxSleepNanos := by
  simp [decide, hCap]

/-- On a `no_std` host without wait clock/signal (`hostCanWait = false`), a full
queue always gives up immediately for every `PushTimeout`. -/
theorem non_waiting_host_always_gives_up_when_full
    (capacity : Nat) (timeout : PushTimeout) (spentNanos maxSleepNanos : Nat) :
    decide capacity false timeout spentNanos false maxSleepNanos = .giveUp := by
  by_cases hCap : capacity = 0
  · simp [decide, hCap]
  · cases timeout <;> simp [decide, hCap]

/-- A finite timeout whose budget is exhausted (`spentNanos ≥ limit`) gives up when full. -/
theorem finite_expired_gives_up_when_full
    (capacity limit spentNanos maxSleepNanos : Nat) (hostCanWait : Bool)
    (hExpired : spentNanos ≥ limit) :
    decide capacity false (.finite limit) spentNanos hostCanWait maxSleepNanos = .giveUp := by
  by_cases hCap : capacity = 0
  · simp [decide, hCap]
  · simp [decide, hCap, hExpired]

/-- When a finite timeout has remaining budget (`spentNanos < limit`) on a waiting
host, the chosen sleep duration is bounded by both `limit - spentNanos` and `maxSleepNanos`. -/
theorem finite_sleep_clamped_by_remaining_and_cap
    (capacity limit spentNanos maxSleepNanos : Nat)
    (hCap : capacity ≠ 0) (hLeft : spentNanos < limit) :
    ∃ sleep,
      decide capacity false (.finite limit) spentNanos true maxSleepNanos = .sleep sleep ∧
      sleep ≤ limit - spentNanos ∧
      sleep ≤ maxSleepNanos := by
  have hNotGe : ¬ limit ≤ spentNanos := Nat.not_le_of_lt hLeft
  refine ⟨min (limit - spentNanos) maxSleepNanos, ?_, Nat.min_le_left _ _, Nat.min_le_right _ _⟩
  simp [decide, hCap, hNotGe]

end BoundedPushWait
