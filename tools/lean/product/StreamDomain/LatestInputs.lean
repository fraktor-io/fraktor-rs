import StreamDomain.Funs

/-
When a row of `ZipLatestWith` leaves and how the stage ends, proved for every number of inputs, both ways to complete,
every zipper that may fail for any rows, and every sequence of pushes, pulls and completions.

`Ports` and `Ports.next` are the contract, translated from the spec below. `Stage.next` runs the extracted functions
as `ZipLatestWithApply.scala.template:75-131` calls them. The first theorem says that the two agree, and the others say
what the contract promises.

| Theorem | Quint spec | Quint invariant / action / operator |
|---|---|---|
| `stage_follows_the_contract` | `crates/stream/kernel/specs/interface/zip_latest_with_contract.qnt` | `signalled`, `willShutDown`, `receiverAsks`, `senderGives`, `senderCompletes` |
| `rows_need_every_input` | `crates/stream/kernel/specs/interface/zip_latest_with_contract.qnt` | `rowsNeedEveryInput` |
| `rows_are_the_latest` | `crates/stream/kernel/specs/interface/zip_latest_with_contract.qnt` | `rowsAreTheLatest` |
| `every_row_takes_a_new_element` | `crates/stream/kernel/specs/interface/zip_latest_with_contract.qnt` | `everyRowTakesANewElement` |
| `new_elements_leave_on_demand` | `crates/stream/kernel/specs/interface/zip_latest_with_contract.qnt` | `newElementsLeaveOnDemand` |
| `no_stream_outlives_an_empty_input` | `crates/stream/kernel/specs/interface/zip_latest_with_contract.qnt` | `noStreamOutlivesAnEmptyInput` |
| `completion_waits_only_for_a_row` | `crates/stream/kernel/specs/interface/zip_latest_with_contract.qnt` | `completionWaitsOnlyForARow` |
| `completion_loses_no_row` | `crates/stream/kernel/specs/interface/zip_latest_with_contract.qnt` | `completionLosesNoRow` |
| `the_first_failed_row_ends_the_stream` | `crates/stream/kernel/specs/interface/zip_latest_with_contract.qnt` | `signalled` |

`senderGivesLast` is a push and a completion here. The demand of the inputs (`asks`) and the end that a sender or the
receiver forces do not reach these functions, so an open input may give an element at any time.
-/

namespace StreamDomain.Proofs.LatestInputs

open Aeneas Aeneas.Std Result fraktor_stream_domain

abbrev Inputs := graph_ops.latest_with.latest_inputs.LatestInputs
abbrev Row := graph_ops.latest_with.latest_row.LatestRow

/-- Whether the zipper fails for row number `row`. -/
abbrev Zipper := Nat → Bool

inductive Receiver
  | receiving
  | gotCompletion
  | gotCallbackFailure
  deriving DecidableEq

/-- What the neighbours of the stage see. `given` counts the elements of an input, and `row` says which element of each
input the last row took. -/
structure Ports (n : Nat) where
  given : Fin n → Nat
  gone : Finset (Fin n)
  demanded : Bool
  fresh : Bool
  rows : Nat
  row : Fin n → Nat
  receiver : Receiver

inductive Event (n : Nat)
  | gives (input : Fin n)
  | completes (input : Fin n)
  | asks

namespace Ports

variable {n : Nat}

def start (n : Nat) : Ports n := ⟨fun _ => 0, ∅, false, false, 0, fun _ => 0, .receiving⟩

def HasAllValues (s : Ports n) : Prop := ∀ input, 0 < s.given input

instance (s : Ports n) : Decidable s.HasAllValues := by unfold HasAllValues; infer_instance

def WillShutDown (eager : Bool) (s : Ports n) : Prop :=
  if eager then s.gone ≠ ∅ else s.gone = Finset.univ

instance (eager : Bool) (s : Ports n) : Decidable (s.WillShutDown eager) := by
  unfold WillShutDown; infer_instance

def taken (s : Ports n) (input : Fin n) : Ports n :=
  { s with given := Function.update s.given input (s.given input + 1), fresh := true }

def pushed (s : Ports n) : Ports n :=
  { s with demanded := false, fresh := false, rows := s.rows + 1, row := s.given }

def signalled (eager : Bool) (fails : Zipper) (s : Ports n) : Ports n :=
  if s.demanded = true ∧ s.fresh = true ∧ s.HasAllValues then
    if fails (s.rows + 1) then { s with receiver := .gotCallbackFailure }
    else if s.WillShutDown eager then { s.pushed with receiver := .gotCompletion }
    else s.pushed
  else s

/-- The port protocol delivers no element behind the completion of an input, a pull only while none is open, and one
completion of each input (`GraphStage.scala:735-752`). -/
def Delivers (s : Ports n) : Event n → Prop
  | .gives input => s.receiver = .receiving ∧ input ∉ s.gone
  | .completes input => s.receiver = .receiving ∧ input ∉ s.gone
  | .asks => s.receiver = .receiving ∧ s.demanded = false

instance (s : Ports n) (event : Event n) : Decidable (s.Delivers event) := by
  cases event <;> unfold Delivers <;> infer_instance

def left (s : Ports n) (input : Fin n) : Ports n := { s with gone := insert input s.gone }

def next (eager : Bool) (fails : Zipper) (s : Ports n) (event : Event n) : Ports n :=
  if s.Delivers event then
    match event with
    | .gives input => signalled eager fails (s.taken input)
    | .asks => signalled eager fails { s with demanded := true }
    | .completes input =>
      if s.given input = 0 ∨ ((s.left input).WillShutDown eager ∧ s.fresh = false) then
        { s.left input with receiver := .gotCompletion }
      else s.left input
  else s

def run (eager : Bool) (fails : Zipper) (events : List (Event n)) : Ports n :=
  events.foldl (next eager fails) (start n)

end Ports

/-- The ports together with the state that the stage keeps. -/
structure Stage (n : Nat) where
  ports : Ports n
  inputs : Inputs

namespace Stage

variable {n : Nat}

/-- `pushOutput` (`ZipLatestWithApply.scala.template:95-100`): the zipper runs before the stage completes. -/
def follow (fails : Zipper) (s : Ports n) (inputs : Inputs) : Row → Stage n
  | .Waits => ⟨s, inputs⟩
  | .Leaves =>
    ⟨if fails (s.rows + 1) then { s with receiver := .gotCallbackFailure } else s.pushed, inputs⟩
  | .LeavesLast =>
    ⟨if fails (s.rows + 1) then { s with receiver := .gotCallbackFailure }
      else { s.pushed with receiver := .gotCompletion }, inputs⟩

def next (eager : Bool) (fails : Zipper) (stage : Stage n) (event : Event n) : Result (Stage n) :=
  if stage.ports.Delivers event then
    match event with
    | .gives input => do
      let (inputs, row) ← graph_ops.latest_with.latest_inputs.LatestInputs.on_push stage.inputs
        (decide (stage.ports.given input = 0))
      ok (follow fails (stage.ports.taken input) inputs row)
    | .asks => do
      let (inputs, row) ← graph_ops.latest_with.latest_inputs.LatestInputs.on_pull stage.inputs
      ok (follow fails { stage.ports with demanded := true } inputs row)
    | .completes input => do
      let inputs ← graph_ops.latest_with.latest_inputs.LatestInputs.on_upstream_finish stage.inputs
        (decide (0 < stage.ports.given input)) eager
      match inputs with
      | some inputs => ok ⟨stage.ports.left input, inputs⟩
      | none => ok ⟨{ stage.ports.left input with receiver := .gotCompletion }, stage.inputs⟩
  else ok stage

def walk (eager : Bool) (fails : Zipper) (stage : Stage n) : List (Event n) → Result (Stage n)
  | [] => ok stage
  | event :: rest => do
    let stage ← next eager fails stage event
    walk eager fails stage rest

def run (inputs : Std.U8) (eager : Bool) (fails : Zipper) (events : List (Event inputs.val)) :
    Result (Stage inputs.val) := do
  let state ← graph_ops.latest_with.latest_inputs.LatestInputs.new inputs
  walk eager fails ⟨.start _, state⟩ events

end Stage

def emptyInputs {n : Nat} (s : Ports n) : Finset (Fin n) := Finset.univ.filter fun input => s.given input = 0

/-- What the state of the stage means for its neighbours. -/
structure Counts {n : Nat} (eager : Bool) (s : Ports n) (d : Inputs) : Prop where
  empty : d.empty_inputs.val = (emptyInputs s).card
  open_ : d.upstreams_to_wait.val = if eager = true ∧ s.gone ≠ ∅ then 0 else n - s.gone.card
  demanded : d.is_demanded = s.demanded
  stale : d.is_stale = !s.fresh
  some_ : s.fresh = true → 0 < n

def Matches {n : Nat} (eager : Bool) (stage : Stage n) (s : Ports n) : Prop :=
  stage.ports = s ∧ (s.receiver = .receiving → Counts eager s stage.inputs)

theorem ok_of_spec {α : Type} {result : Result α} {post : α → Prop} (holds : result ⦃ z => post z ⦄) :
    ∃ z, result = ok z ∧ post z := by
  cases result with
  | ret z => exact ⟨z, rfl, by simpa using holds⟩
  | vis effect rest => simp at holds
  | div => simp at holds

theorem zero_iff (number : Std.U8) : number = 0#u8 ↔ number.val = 0 := by
  constructor
  · rintro same; rw [same]; rfl
  · intro same; apply UScalar.eq_of_val_eq; rw [same]; rfl

theorem mem_emptyInputs {n : Nat} (s : Ports n) (input : Fin n) : input ∈ emptyInputs s ↔ s.given input = 0 := by
  simp [emptyInputs]

theorem no_empty_input_iff {n : Nat} (s : Ports n) : (emptyInputs s).card = 0 ↔ s.HasAllValues := by
  simp [emptyInputs, Finset.filter_eq_empty_iff, Ports.HasAllValues, Nat.pos_iff_ne_zero]

/- Informal: with at least one input, no upstream is left to wait for exactly when the next row is the last. -/
theorem none_to_wait_for_iff {n : Nat} (eager : Bool) (s : Ports n) (d : Inputs) (counts : Counts eager s d)
    (some_ : 0 < n) : d.upstreams_to_wait = 0#u8 ↔ s.WillShutDown eager := by
  have most : s.gone.card ≤ n := by simpa using Finset.card_le_univ s.gone
  have full : s.gone = Finset.univ ↔ s.gone.card = n := by
    rw [← Finset.card_eq_iff_eq_univ, Fintype.card_fin]
  rw [zero_iff, counts.open_]
  cases eager with
  | true =>
    by_cases gone : s.gone = ∅ <;> simp [Ports.WillShutDown, gone]; grind
  | false => simp only [Ports.WillShutDown, full, Bool.false_eq_true, false_and, ↓reduceIte]; grind

theorem new_counts_nothing (eager : Bool) (inputs : Std.U8) :
    ∃ d, graph_ops.latest_with.latest_inputs.LatestInputs.new inputs = ok d ∧
      Counts eager (.start inputs.val) d :=
  ⟨⟨inputs, inputs, false, true⟩, rfl, by simp [Ports.start, emptyInputs], by simp [Ports.start], rfl, rfl,
    by simp [Ports.start]⟩

/- Informal: `row` lets the row leave under the condition of `signalled`, and it is the last one when no upstream is
left to wait for. -/
theorem row_follows_the_contract {n : Nat} (eager : Bool) (fails : Zipper) (s : Ports n) (d : Inputs)
    (counts : Counts eager s d) :
    ∃ d' row, graph_ops.latest_with.latest_inputs.LatestInputs.row d = ok (d', row) ∧
      Matches eager (Stage.follow fails s d' row) (s.signalled eager fails) := by
  have empty : d.empty_inputs > 0#u8 ↔ ¬ s.HasAllValues := by
    rw [← no_empty_input_iff, ← counts.empty]; scalar_tac
  by_cases leaves : s.demanded = true ∧ s.fresh = true ∧ s.HasAllValues
  · obtain ⟨demanded, fresh, all⟩ := leaves
    have none_ : ¬ d.empty_inputs > 0#u8 := fun more => empty.mp more all
    have last := none_to_wait_for_iff eager s d counts (counts.some_ fresh)
    by_cases ends : s.WillShutDown eager
    · refine ⟨{ d with is_demanded := false, is_stale := true }, .LeavesLast, ?_, ?_⟩
      · simp only [graph_ops.latest_with.latest_inputs.LatestInputs.row, counts.demanded, counts.stale, demanded,
          fresh, none_, last.mpr ends, Bool.not_true, Bool.false_eq_true, ↓reduceIte]
      · cases failed : fails (s.rows + 1) <;>
          simp [Matches, Stage.follow, Ports.signalled, demanded, fresh, all, ends, failed]
    · refine ⟨{ d with is_demanded := false, is_stale := true }, .Leaves, ?_, ?_⟩
      · have more : ¬ d.upstreams_to_wait = 0#u8 := fun zero => ends (last.mp zero)
        simp only [graph_ops.latest_with.latest_inputs.LatestInputs.row, counts.demanded, counts.stale, demanded,
          fresh, none_, more, Bool.not_true, Bool.false_eq_true, ↓reduceIte]
      · cases failed : fails (s.rows + 1)
        · simp only [Matches, Stage.follow, Ports.signalled, demanded, fresh, all, ends, failed, and_self, ↓reduceIte,
            Bool.false_eq_true, true_and]
          exact fun _ => ⟨counts.empty, counts.open_, rfl, rfl, by simp [Ports.pushed]⟩
        · simp [Matches, Stage.follow, Ports.signalled, demanded, fresh, all, failed]
  · refine ⟨d, .Waits, ?_, ?_⟩
    · cases demanded : s.demanded with
      | false => simp [graph_ops.latest_with.latest_inputs.LatestInputs.row, counts.demanded, demanded]
      | true =>
        cases fresh : s.fresh with
        | false =>
          simp [graph_ops.latest_with.latest_inputs.LatestInputs.row, counts.demanded, counts.stale, demanded, fresh]
        | true =>
          have some_ : d.empty_inputs > 0#u8 := empty.mpr fun all => leaves ⟨demanded, fresh, all⟩
          simp only [graph_ops.latest_with.latest_inputs.LatestInputs.row, counts.demanded, counts.stale, demanded,
            fresh, some_, Bool.not_true, Bool.false_eq_true, ↓reduceIte]
    · simp only [Matches, Stage.follow, Ports.signalled, leaves, ↓reduceIte, true_and]
      exact fun _ => counts

/- Informal: only the first element of an input makes one empty input less, and that input was counted before. -/
theorem push_counts_the_first_element {n : Nat} (eager : Bool) (s : Ports n) (d : Inputs) (input : Fin n)
    (counts : Counts eager s d) :
    ∃ d', graph_ops.latest_with.latest_inputs.LatestInputs.on_push d (decide (s.given input = 0)) =
        graph_ops.latest_with.latest_inputs.LatestInputs.row d' ∧ Counts eager (s.taken input) d' := by
  have rest : emptyInputs (s.taken input) = (emptyInputs s).erase input := by
    ext other
    by_cases same : other = input
    · subst same; simp [mem_emptyInputs, Ports.taken]
    · simp [mem_emptyInputs, Ports.taken, same]
  by_cases first : s.given input = 0
  · have member : input ∈ emptyInputs s := (mem_emptyInputs s input).mpr first
    have some_ : 0 < (emptyInputs s).card := Finset.card_pos.mpr ⟨input, member⟩
    have counted := counts.empty
    obtain ⟨less, done, value⟩ := ok_of_spec (U8.sub_spec (x := d.empty_inputs) (y := 1#u8) (by scalar_tac))
    refine ⟨{ d with empty_inputs := less, is_stale := false }, ?_, ?_, counts.open_, counts.demanded, rfl,
      fun _ => input.pos⟩
    · simp [graph_ops.latest_with.latest_inputs.LatestInputs.on_push, first, done]
    · rw [rest, Finset.card_erase_of_mem member, ← counted]; scalar_tac
  · have absent : input ∉ emptyInputs s := fun member => first ((mem_emptyInputs s input).mp member)
    refine ⟨{ d with is_stale := false }, ?_, ?_, counts.open_, counts.demanded, rfl, fun _ => input.pos⟩
    · simp [graph_ops.latest_with.latest_inputs.LatestInputs.on_push, first]
    · rw [rest, Finset.erase_eq_of_notMem absent]; exact counts.empty

theorem finish_follows_the_contract {n : Nat} (eager : Bool) (s : Ports n) (d : Inputs) (input : Fin n)
    (counts : Counts eager s d) (here : input ∉ s.gone) :
    ∃ inputs, graph_ops.latest_with.latest_inputs.LatestInputs.on_upstream_finish d (decide (0 < s.given input)) eager
        = ok inputs ∧
      match inputs with
      | some d' => ¬ (s.given input = 0 ∨ ((s.left input).WillShutDown eager ∧ s.fresh = false)) ∧
          Counts eager (s.left input) d'
      | none => s.given input = 0 ∨ ((s.left input).WillShutDown eager ∧ s.fresh = false) := by
  by_cases empty : s.given input = 0
  · exact ⟨none, by simp [graph_ops.latest_with.latest_inputs.LatestInputs.on_upstream_finish, empty], .inl empty⟩
  have has : 0 < s.given input := Nat.pos_of_ne_zero empty
  have more : (insert input s.gone).card = s.gone.card + 1 := Finset.card_insert_of_notMem here
  have most : (insert input s.gone).card ≤ n := by simpa using Finset.card_le_univ (insert input s.gone)
  have left_ : ∃ rest : Std.U8,
      (if eager = true then ok 0#u8 else d.upstreams_to_wait - 1#u8) = ok rest ∧
        Counts eager (s.left input) { d with upstreams_to_wait := rest } := by
    cases eager with
    | true =>
      exact ⟨0#u8, by simp, counts.empty, by simp [Ports.left], counts.demanded, counts.stale, counts.some_⟩
    | false =>
      have waiting := counts.open_
      simp only [Bool.false_eq_true, false_and, ↓reduceIte] at waiting
      obtain ⟨less, done, value⟩ := ok_of_spec
        (U8.sub_spec (x := d.upstreams_to_wait) (y := 1#u8) (by scalar_tac))
      refine ⟨less, by simpa using done, counts.empty, ?_, counts.demanded, counts.stale, counts.some_⟩
      simp only [Bool.false_eq_true, false_and, ↓reduceIte, Ports.left, more]; scalar_tac
  obtain ⟨rest, done, after⟩ := left_
  have last : rest = 0#u8 ↔ _ := none_to_wait_for_iff eager _ _ after input.pos
  have ran : graph_ops.latest_with.latest_inputs.LatestInputs.on_upstream_finish d true eager =
      if rest = 0#u8 then if d.is_stale then ok none else ok (some { d with upstreams_to_wait := rest })
      else ok (some { d with upstreams_to_wait := rest }) := by
    cases eager with
    | true =>
      simp only [↓reduceIte, ok.injEq] at done
      subst done
      simp [graph_ops.latest_with.latest_inputs.LatestInputs.on_upstream_finish]
    | false =>
      simp only [Bool.false_eq_true, ↓reduceIte] at done
      simp [graph_ops.latest_with.latest_inputs.LatestInputs.on_upstream_finish, done]
  have stale := counts.stale
  simp only [has, decide_true, ran]
  by_cases ends : (s.left input).WillShutDown eager
  · cases fresh : s.fresh with
    | false => exact ⟨none, by rw [ite_eq_left (last.mpr ends)]; simp [stale, fresh], .inr ⟨ends, rfl⟩⟩
    | true => exact ⟨some _, by rw [ite_eq_left (last.mpr ends)]; simp [stale, fresh], by simp [empty], after⟩
  · have more : ¬ rest = 0#u8 := fun zero => ends (last.mp zero)
    exact ⟨some _, by rw [ite_eq_right more], by simp [empty, ends], after⟩

theorem next_follows_the_contract {n : Nat} (eager : Bool) (fails : Zipper) (stage : Stage n) (s : Ports n)
    (before : Matches eager stage s) (event : Event n) :
    ∃ stage', Stage.next eager fails stage event = ok stage' ∧ Matches eager stage' (s.next eager fails event) := by
  obtain ⟨same, counts⟩ := before
  subst same
  by_cases comes : stage.ports.Delivers event
  swap
  · exact ⟨stage, by simp [Stage.next, comes], by simp only [Ports.next, comes, ↓reduceIte]; exact ⟨rfl, counts⟩⟩
  cases event with
  | gives input =>
    obtain ⟨d, pushes, counted⟩ := push_counts_the_first_element eager stage.ports stage.inputs input (counts comes.1)
    obtain ⟨d', row, done, holds⟩ := row_follows_the_contract eager fails _ d counted
    exact ⟨Stage.follow fails (stage.ports.taken input) d' row, by simp [Stage.next, comes, pushes, done],
      by simpa [Ports.next, comes] using holds⟩
  | asks =>
    have before := counts comes.1
    have counted : Counts eager { stage.ports with demanded := true } { stage.inputs with is_demanded := true } :=
      ⟨before.empty, before.open_, rfl, before.stale, before.some_⟩
    obtain ⟨d', row, done, holds⟩ := row_follows_the_contract eager fails _ _ counted
    exact ⟨Stage.follow fails { stage.ports with demanded := true } d' row,
      by simp [Stage.next, comes, graph_ops.latest_with.latest_inputs.LatestInputs.on_pull, done],
      by simpa [Ports.next, comes] using holds⟩
  | completes input =>
    obtain ⟨inputs, done, holds⟩ :=
      finish_follows_the_contract eager stage.ports stage.inputs input (counts comes.1) comes.2
    cases inputs with
    | some d =>
      refine ⟨⟨stage.ports.left input, d⟩, by simp only [Stage.next, comes, ↓reduceIte, done]; simp, ?_⟩
      simp only [Ports.next, comes, holds.1, ↓reduceIte]
      exact ⟨rfl, fun _ => holds.2⟩
    | none =>
      refine ⟨⟨{ stage.ports.left input with receiver := .gotCompletion }, stage.inputs⟩,
        by simp only [Stage.next, comes, ↓reduceIte, done]; simp, ?_⟩
      simp only [Ports.next, comes, ↓reduceIte]
      rw [ite_eq_left holds]
      exact ⟨rfl, by simp⟩

/- Informal: whatever the neighbours and the zipper do, no step of the stage underflows, and the neighbours see what the
contract says. Induction on the events, with the meaning of the state (`Counts`) as the invariant. -/
theorem stage_follows_the_contract (inputs : Std.U8) (eager : Bool) (fails : Zipper)
    (events : List (Event inputs.val)) :
    ∃ stage, Stage.run inputs eager fails events = ok stage ∧ stage.ports = Ports.run eager fails events := by
  obtain ⟨d, made, counts⟩ := new_counts_nothing eager inputs
  suffices walked : ∀ (events : List (Event inputs.val)) (stage : Stage inputs.val) (s : Ports inputs.val),
      Matches eager stage s → ∃ stage', stage.walk eager fails events = ok stage' ∧
        Matches eager stage' (events.foldl (Ports.next eager fails) s) by
    obtain ⟨stage, done, holds⟩ := walked events ⟨.start _, d⟩ (.start _) ⟨rfl, fun _ => counts⟩
    exact ⟨stage, by simp [Stage.run, made, done], holds.1⟩
  intro events
  induction events with
  | nil => exact fun stage _ holds => ⟨stage, rfl, holds⟩
  | cons event rest ih =>
    intro stage s holds
    obtain ⟨middle, first, kept⟩ := next_follows_the_contract eager fails stage s holds event
    obtain ⟨last, others, ends⟩ := ih middle _ kept
    exact ⟨last, by simp [Stage.walk, first, others], ends⟩

/-- The invariants of the contract that concern the stage, in the order of the spec. -/
structure Holds {n : Nat} (eager : Bool) (fails : Zipper) (s : Ports n) : Prop where
  needs : 0 < s.rows → s.HasAllValues
  latest : s.fresh = false → s.row = s.given
  new : s.rows + (if s.fresh then 1 else 0) ≤ ∑ input, s.given input
  leaves : s.receiver = .receiving → s.demanded = true → s.fresh = true → ¬ s.HasAllValues
  kept : s.receiver = .receiving → ∀ input ∈ s.gone, 0 < s.given input
  waits : s.receiver = .receiving → s.gone ≠ ∅ → s.WillShutDown eager → s.fresh = true
  lost : s.receiver = .gotCompletion →
    (∃ input ∈ s.gone, s.given input = 0) ∨ (s.WillShutDown eager ∧ s.fresh = false)
  sound : ∀ row, 1 ≤ row → row ≤ s.rows → fails row = false
  failed : s.receiver = .gotCallbackFailure → fails (s.rows + 1) = true

theorem start_holds (n : Nat) (eager : Bool) (fails : Zipper) : Holds eager fails (.start n) := by
  constructor <;> simp [Ports.start]
  intro row one none_; grind

/- Informal: a row that leaves takes the elements that every input has, so nothing new is left behind it. A stage that
ends by it was waiting for no other input. -/
theorem signalled_holds {n : Nat} (eager : Bool) (fails : Zipper) (s : Ports n) (live : s.receiver = .receiving)
    (needs : 0 < s.rows → s.HasAllValues) (latest : s.fresh = false → s.row = s.given)
    (new : s.rows + (if s.fresh then 1 else 0) ≤ ∑ input, s.given input)
    (kept : ∀ input ∈ s.gone, 0 < s.given input)
    (waits : s.gone ≠ ∅ → s.WillShutDown eager → s.fresh = true)
    (sound : ∀ row, 1 ≤ row → row ≤ s.rows → fails row = false) :
    Holds eager fails (s.signalled eager fails) := by
  by_cases due : s.demanded = true ∧ s.fresh = true ∧ s.HasAllValues
  swap
  · simp only [Ports.signalled, due, ↓reduceIte]
    exact ⟨needs, latest, new, fun _ asked fresh all => due ⟨asked, fresh, all⟩, fun _ => kept, fun _ => waits,
      by simp [live], sound, by simp [live]⟩
  obtain ⟨asked, fresh, all⟩ := due
  have more : s.rows + 1 ≤ ∑ input, s.given input := by simpa [fresh] using new
  cases failed : fails (s.rows + 1) with
  | true =>
    rw [show s.signalled eager fails = { s with receiver := .gotCallbackFailure } by
      simp [Ports.signalled, asked, fresh, all, failed]]
    exact ⟨needs, latest, new, by simp, by simp, by simp, by simp, sound, fun _ => failed⟩
  | false =>
    have grown : ∀ row, 1 ≤ row → row ≤ s.rows + 1 → fails row = false := by
      intro row one most
      rcases Nat.lt_or_ge s.rows row with later | before
      · rwa [Nat.le_antisymm most later]
      · exact sound row one before
    by_cases ends : s.WillShutDown eager
    · rw [show s.signalled eager fails = { s.pushed with receiver := .gotCompletion } by
        simp [Ports.signalled, asked, fresh, all, failed, ends]]
      exact ⟨fun _ => all, fun _ => rfl, by simpa [Ports.pushed] using more, by simp, by simp, by simp,
        fun _ => .inr ⟨ends, rfl⟩, grown, by simp⟩
    · rw [show s.signalled eager fails = s.pushed by simp [Ports.signalled, asked, fresh, all, failed, ends]]
      exact ⟨fun _ => all, fun _ => rfl, by simpa [Ports.pushed] using more, by simp [Ports.pushed], fun _ => kept,
        fun _ _ shut => absurd shut ends, by simp [Ports.pushed, live], grown, by simp [Ports.pushed, live]⟩

theorem next_holds {n : Nat} (eager : Bool) (fails : Zipper) (s : Ports n) (before : Holds eager fails s)
    (event : Event n) : Holds eager fails (s.next eager fails event) := by
  by_cases comes : s.Delivers event
  swap
  · simpa [Ports.next, comes] using before
  obtain ⟨needs, latest, new, leaves, kept, waits, lost, sound, failed⟩ := before
  have live : s.receiver = .receiving := by cases event <;> exact comes.1
  cases event with
  | gives input =>
    have positive : ∀ other, 0 < s.given other → 0 < (s.taken input).given other := by
      intro other has
      by_cases same : other = input
      · subst same; simp [Ports.taken]
      · simpa [Ports.taken, same] using has
    have sum : ∑ other, (s.taken input).given other = ∑ other, s.given other + 1 := by
      simp only [Ports.taken]
      rw [Finset.sum_update_of_mem (Finset.mem_univ input), ← Finset.add_sum_erase _ s.given (Finset.mem_univ input),
        Finset.sdiff_singleton_eq_erase]
      ac_rfl
    have some_ : s.rows ≤ ∑ other, s.given other := Nat.le_trans (Nat.le_add_right _ _) new
    simp only [Ports.next, comes, ↓reduceIte]
    exact signalled_holds eager fails _ live (fun one other => positive other (needs one other)) (by simp [Ports.taken])
      (by rw [sum]; simpa [Ports.taken] using some_) (fun other gone => positive other (kept live other gone))
      (fun _ _ => rfl) sound
  | asks =>
    simp only [Ports.next, comes, ↓reduceIte]
    exact signalled_holds eager fails _ live needs latest new (kept live) (waits live) sound
  | completes input =>
    by_cases ends : s.given input = 0 ∨ ((s.left input).WillShutDown eager ∧ s.fresh = false)
    · simp only [Ports.next, comes, ends, ↓reduceIte]
      exact ⟨needs, latest, new, by simp, by simp, by simp,
        fun _ => ends.imp_left fun empty => ⟨input, Finset.mem_insert_self _ _, empty⟩, sound, by simp⟩
    · simp only [Ports.next, comes, ends, ↓reduceIte]
      obtain ⟨has, later⟩ := not_or.mp ends
      refine ⟨needs, latest, new, fun _ => leaves live, fun _ other gone => ?_, fun _ _ shut => ?_,
        by simp [Ports.left, live], sound, by simp [Ports.left, live]⟩
      · rcases Finset.mem_insert.mp gone with same | gone
        · subst same; exact Nat.pos_of_ne_zero has
        · exact kept live other gone
      · cases fresh : s.fresh with
        | true => exact fresh
        | false => exact absurd ⟨shut, fresh⟩ later

theorem run_holds {n : Nat} (eager : Bool) (fails : Zipper) (events : List (Event n)) :
    Holds eager fails (Ports.run eager fails events) := by
  unfold Ports.run
  generalize begun : Ports.start n = s
  have holds : Holds eager fails s := begun ▸ start_holds n eager fails
  clear begun
  induction events generalizing s with
  | nil => exact holds
  | cons event rest ih => exact ih _ (next_holds eager fails s holds event)

/- Informal: `No element is emitted until at least one element from each Source becomes available`
(`Graph.scala:1174`). -/
theorem rows_need_every_input (inputs : Std.U8) (eager : Bool) (fails : Zipper) (events : List (Event inputs.val)) :
    ∃ stage, Stage.run inputs eager fails events = ok stage ∧
      (0 < stage.ports.rows → ∀ input, 0 < stage.ports.given input) := by
  obtain ⟨stage, done, same⟩ := stage_follows_the_contract inputs eager fails events
  exact ⟨stage, done, same ▸ (run_holds eager fails events).needs⟩

/- Informal: the last row took the latest element of every input, unless a newer one waits for its demand
(`Graph.scala:1174-1176`). -/
theorem rows_are_the_latest (inputs : Std.U8) (eager : Bool) (fails : Zipper) (events : List (Event inputs.val)) :
    ∃ stage, Stage.run inputs eager fails events = ok stage ∧
      (stage.ports.fresh = false → stage.ports.row = stage.ports.given) := by
  obtain ⟨stage, done, same⟩ := stage_follows_the_contract inputs eager fails events
  exact ⟨stage, done, same ▸ (run_holds eager fails events).latest⟩

/- Informal: each row takes an element that no row before it took, so the receiver never gets the same elements twice
(`GraphZipLatestSpec.scala:73-104`). -/
theorem every_row_takes_a_new_element (inputs : Std.U8) (eager : Bool) (fails : Zipper)
    (events : List (Event inputs.val)) :
    ∃ stage, Stage.run inputs eager fails events = ok stage ∧
      stage.ports.rows + (if stage.ports.fresh then 1 else 0) ≤ ∑ input, stage.ports.given input := by
  obtain ⟨stage, done, same⟩ := stage_follows_the_contract inputs eager fails events
  exact ⟨stage, done, same ▸ (run_holds eager fails events).new⟩

/- Informal: `Emits when all of the inputs have at least an element available, and then each time an element becomes
available on either of the inputs` (`Graph.scala:1178-1179`). A demand and a new element wait together only for an input
that has given none. -/
theorem new_elements_leave_on_demand (inputs : Std.U8) (eager : Bool) (fails : Zipper)
    (events : List (Event inputs.val)) :
    ∃ stage, Stage.run inputs eager fails events = ok stage ∧
      (stage.ports.receiver = .receiving → stage.ports.demanded = true → stage.ports.fresh = true →
        ∃ input, stage.ports.given input = 0) := by
  obtain ⟨stage, done, same⟩ := stage_follows_the_contract inputs eager fails events
  refine ⟨stage, done, fun live asked fresh => ?_⟩
  rw [same] at live asked fresh ⊢
  have empty := (run_holds eager fails events).leaves live asked fresh
  simpa [Ports.HasAllValues] using empty

/- Informal: `The combined stream completes immediately if some upstreams have already completed while some upstreams
did not emitted any value yet` (`Graph.scala:1168-1169`). -/
theorem no_stream_outlives_an_empty_input (inputs : Std.U8) (eager : Bool) (fails : Zipper)
    (events : List (Event inputs.val)) :
    ∃ stage, Stage.run inputs eager fails events = ok stage ∧
      (stage.ports.receiver = .receiving → ∀ input ∈ stage.ports.gone, 0 < stage.ports.given input) := by
  obtain ⟨stage, done, same⟩ := stage_follows_the_contract inputs eager fails events
  exact ⟨stage, done, same ▸ (run_holds eager fails events).kept⟩

/- Informal: behind the first completion of an eager stage and the last one of any other, the stream goes on only while
a row waits (`Graph.scala:1170-1172`). -/
theorem completion_waits_only_for_a_row (inputs : Std.U8) (eager : Bool) (fails : Zipper)
    (events : List (Event inputs.val)) :
    ∃ stage, Stage.run inputs eager fails events = ok stage ∧
      (stage.ports.receiver = .receiving → stage.ports.gone ≠ ∅ →
        (eager = true ∨ stage.ports.gone = Finset.univ) → stage.ports.fresh = true) := by
  obtain ⟨stage, done, same⟩ := stage_follows_the_contract inputs eager fails events
  refine ⟨stage, done, fun live some_ ends => ?_⟩
  rw [same] at live some_ ends ⊢
  refine (run_holds eager fails events).waits live some_ ?_
  cases eager <;> simp_all [Ports.WillShutDown]

/- Informal: the stage completes by itself for an input that is gone without an element, or once the inputs that it
waits for are gone and every new element has left (`Graph.scala:1170-1172`). -/
theorem completion_loses_no_row (inputs : Std.U8) (eager : Bool) (fails : Zipper)
    (events : List (Event inputs.val)) :
    ∃ stage, Stage.run inputs eager fails events = ok stage ∧
      (stage.ports.receiver = .gotCompletion → (∃ input ∈ stage.ports.gone, stage.ports.given input = 0) ∨
        ((if eager then stage.ports.gone ≠ ∅ else stage.ports.gone = Finset.univ) ∧ stage.ports.fresh = false)) := by
  obtain ⟨stage, done, same⟩ := stage_follows_the_contract inputs eager fails events
  exact ⟨stage, done, same ▸ (run_holds eager fails events).lost⟩

/- Informal: every row that reached the receiver is one for which the zipper did not fail, and a stream that failed did
so at the next one (`ZipLatestWithApply.scala.template:95-100`). -/
theorem the_first_failed_row_ends_the_stream (inputs : Std.U8) (eager : Bool) (fails : Zipper)
    (events : List (Event inputs.val)) :
    ∃ stage, Stage.run inputs eager fails events = ok stage ∧
      (∀ row, 1 ≤ row → row ≤ stage.ports.rows → fails row = false) ∧
      (stage.ports.receiver = .gotCallbackFailure → fails (stage.ports.rows + 1) = true) := by
  obtain ⟨stage, done, same⟩ := stage_follows_the_contract inputs eager fails events
  exact ⟨stage, done, same ▸ (run_holds eager fails events).sound, same ▸ (run_holds eager fails events).failed⟩

end StreamDomain.Proofs.LatestInputs
