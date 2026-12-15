import HeavyQueueGuard
import ClassicPipeToExample.Spec

/-! Source: `crates/fraktor-actor/specs/classic_pipe_to_example.qnt`.
`update` preserves `bounded` and `rejectedOnlyAtCapacity`. Counting occupied
slots connects the Rust vacancy scan to the Quint guard. `classify` and
`complete` cover the three storage replies. `restart` changes the owner
tested by `completeOld`, which preserves `staleIsolated`. -/

namespace ClassicPipeToExample

theorem occupiedBound (slots : List Bool) : occupied slots ≤ slots.length := by
  induction slots with
  | nil => exact Nat.le_refl 0
  | cons filled rest ih =>
    cases filled with
    | false => exact Nat.le_trans ih (Nat.le_succ _)
    | true => exact Nat.succ_le_succ ih

theorem noVacancyIffFull (slots : List Bool) :
    hasVacancy slots = false ↔ occupied slots = slots.length := by
  induction slots with
  | nil => simp [hasVacancy, occupied]
  | cons filled rest ih =>
    cases filled with
    | false =>
      have below : occupied rest < rest.length + 1 := Nat.succ_le_succ (occupiedBound rest)
      simp [hasVacancy, occupied, Nat.ne_of_lt below]
    | true => simpa [hasVacancy, occupied] using ih

theorem rejectsExactlyWhenFull (slots : List Bool) (size : slots.length = 10) :
    (update (occupied slots)).2 = true ↔ hasVacancy slots = false := by
  rw [noVacancyIffFull, size]
  by_cases full : occupied slots = 10 <;> simp [update, full]

theorem acceptedUpdate (pending : Nat) (space : pending < 10) :
    update pending = (pending + 1, false) := by
  simp [update, Nat.ne_of_lt space]

theorem bounded (pending : Nat) (bound : pending ≤ 10) : (update pending).1 ≤ 10 := by
  by_cases full : pending = 10
  · simp [update, full]
  · have space := Nat.lt_of_le_of_ne bound full
    rw [acceptedUpdate pending space]
    exact Nat.succ_le_of_lt space

theorem rejectedOnlyAtCapacity (pending : Nat) (rejected : (update pending).2 = true) :
    pending = 10 ∧ (update pending).1 = pending := by
  by_cases full : pending = 10
  · simp [update, full]
  · simp [update, full] at rejected

theorem failureTakesPrecedence (isUnit : Bool) : classify true isUnit = .failed := rfl

theorem savedOnlyForUnit (cause unit : Bool) :
    classify cause unit = .saved ↔ cause = false ∧ unit = true := by
  cases cause <;> cases unit <;> simp [classify]

theorem unexpectedReply : classify false false = .unexpected := rfl

theorem releasesOne (remaining : Nat) (cause unit : Bool) :
    complete (remaining + 1) cause unit = (remaining, classify cause unit) := by
  simp [complete]

theorem staleIsolated (pending old : Nat) :
    completeOld pending old (old + 1) = (pending, false) := by
  simp [completeOld, Nat.ne_of_lt (Nat.lt_succ_self old)]

end ClassicPipeToExample
