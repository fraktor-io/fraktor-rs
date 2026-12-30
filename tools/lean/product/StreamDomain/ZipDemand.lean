import StreamDomain.Funs

/-
When a row of `ZipWithN` leaves and how the stage ends, proved for every number of inputs, every zipper that may
fail for any rows with any supervision outcome, and every sequence of pushes, pulls and completions.

`Ports` and `Ports.next` are the contract, translated from the spec below. `Stage.next` runs the extracted functions
as `Graph.scala:1301-1356` calls them. The first theorem says that the two agree, and the others say what the
contract promises.

| Theorem | Quint spec | Quint invariant / action / operator |
|---|---|---|
| `stage_follows_the_contract` | `crates/stream/kernel/specs/interface/zip_n_contract.qnt` | `given`, `demandedBy`, `completedBy`, `rowLeaves`, `dropped`, `goesOn` |
| `rows_stay_aligned` | `crates/stream/kernel/specs/interface/zip_n_contract.qnt` | `rowsStayAligned` |
| `full_row_leaves_on_demand` | `crates/stream/kernel/specs/interface/zip_n_contract.qnt` | `fullRowLeavesOnDemand` |
| `no_stream_outlives_an_empty_input` | `crates/stream/kernel/specs/interface/zip_n_contract.qnt` | `noStreamOutlivesAnEmptyInput` |
| `last_elements_get_their_row` | `crates/stream/kernel/specs/interface/zip_n_contract.qnt` | `lastElementsGetTheirRow` |
| `only_stop_fails` | `crates/stream/kernel/specs/interface/zip_n_contract.qnt` | `onlyStopFails` |
| `dropped_row_keeps_the_demand` | `crates/stream/kernel/specs/interface/zip_n_contract.qnt` | `droppedRowKeepsTheDemand` |

The end that a sender or the receiver forces (`failedBy`, `receiverCancels`) does not reach these functions.
-/

namespace StreamDomain.Proofs.ZipDemand

open Aeneas Aeneas.Std Result fraktor_stream_domain

abbrev Demand := graph_ops.zip_with_n.zip_demand.ZipDemand
abbrev FollowUp := graph_ops.zip_with_n.zip_follow_up.ZipFollowUp
abbrev Outcome := supervision.supervision_outcome.SupervisionOutcome

/-- What the zipper does with row number `row`: `none` is an element, `some` a failure with its supervision. -/
abbrev Zipper := Nat → Option Outcome

inductive Receiver
  | receiving
  | gotCompletion
  | gotCallbackFailure
  deriving DecidableEq

/-- What the neighbours of the stage see. `given` counts the elements of an input, and `got` lists the numbers of the
rows that reached the receiver. -/
structure Ports (n : Nat) where
  waiting : Finset (Fin n)
  gone : Finset (Fin n)
  given : Fin n → Nat
  demanded : Bool
  rows : Nat
  got : List Nat
  receiver : Receiver

inductive Event (n : Nat)
  | gives (input : Fin n)
  | completes (input : Fin n)
  | asks

namespace Ports

variable {n : Nat}

def start (n : Nat) : Ports n := ⟨∅, ∅, fun _ => 0, false, 0, [], .receiving⟩

def goesOn (s : Ports n) : Ports n :=
  if s.gone = ∅ then s else { s with receiver := .gotCompletion }

/-- The row takes the element of every input. -/
def grabbed (s : Ports n) : Ports n := { s with rows := s.rows + 1, waiting := ∅ }

def pushed (s : Ports n) : Ports n := { s with demanded := false, got := s.got ++ [s.rows] }

def rowLeaves (zipper : Zipper) (s : Ports n) : Ports n :=
  match zipper (s.rows + 1) with
  | none => goesOn (pushed (grabbed s))
  | some .FailStage => { grabbed s with receiver := .gotCallbackFailure }
  | some _ => goesOn (grabbed s)

def holding (s : Ports n) (input : Fin n) : Ports n :=
  { s with waiting := insert input s.waiting, given := Function.update s.given input (s.given input + 1) }

def leavesIfFull (zipper : Zipper) (s : Ports n) : Ports n :=
  if s.demanded = true ∧ s.waiting = Finset.univ then rowLeaves zipper s else s

/-- The port protocol delivers an element only to an input that was asked, a pull only while none is open, and one
completion of each input (`GraphStage.scala:735-752`). -/
def delivers (s : Ports n) : Event n → Prop
  | .gives input => s.receiver = .receiving ∧ input ∉ s.waiting
  | .completes input => s.receiver = .receiving ∧ input ∉ s.gone
  | .asks => s.receiver = .receiving ∧ s.demanded = false

instance (s : Ports n) (event : Event n) : Decidable (s.delivers event) := by
  cases event <;> unfold delivers <;> infer_instance

def next (zipper : Zipper) (s : Ports n) (event : Event n) : Ports n :=
  if s.delivers event then
    match event with
    | .gives input => leavesIfFull zipper (holding s input)
    | .asks => leavesIfFull zipper { s with demanded := true }
    | .completes input =>
      let s := { s with gone := insert input s.gone }
      if input ∈ s.waiting then s else { s with receiver := .gotCompletion }
  else s

def run (zipper : Zipper) (events : List (Event n)) : Ports n := events.foldl (next zipper) (start n)

end Ports

/-- The ports together with the state that the stage keeps. -/
structure Stage (n : Nat) where
  ports : Ports n
  demand : Demand

namespace Stage

variable {n : Nat}

def follow (s : Ports n) (demand : Demand) : FollowUp → Stage n
  | .PullAll => ⟨s, demand⟩
  | .CompleteStage => ⟨{ s with receiver := .gotCompletion }, demand⟩
  | .FailStage => ⟨{ s with receiver := .gotCallbackFailure }, demand⟩

/-- `pushAll` (`Graph.scala:1310-1329`). -/
def pushRow (zipper : Zipper) (s : Ports n) (demand : Demand) : Result (Stage n) :=
  match zipper (s.rows + 1) with
  | none => do
    let followUp ← graph_ops.zip_with_n.zip_demand.ZipDemand.after_row demand
    ok (follow s.grabbed.pushed demand followUp)
  | some outcome => do
    let (demand, followUp) ← graph_ops.zip_with_n.zip_demand.ZipDemand.after_failure demand outcome
    ok (follow s.grabbed demand followUp)

/-- The end of `onPush` and `onPull` (`Graph.scala:1343,1355`). The ports play no part in the decision. -/
def counted (zipper : Zipper) (s : Ports n) (demand : Demand) : Result (Stage n) := do
  let due ← graph_ops.zip_with_n.zip_demand.ZipDemand.is_row_due demand
  if due then pushRow zipper s demand else ok ⟨s, demand⟩

def next (zipper : Zipper) (stage : Stage n) (event : Event n) : Result (Stage n) :=
  if stage.ports.delivers event then
    match event with
    | .gives input => do
      let demand ← graph_ops.zip_with_n.zip_demand.ZipDemand.on_push stage.demand
      counted zipper (stage.ports.holding input) demand
    | .asks => do
      let demand ← graph_ops.zip_with_n.zip_demand.ZipDemand.on_pull stage.demand
      counted zipper { stage.ports with demanded := true } demand
    | .completes input => do
      let ports := { stage.ports with gone := insert input stage.ports.gone }
      let demand ← graph_ops.zip_with_n.zip_demand.ZipDemand.on_upstream_finish stage.demand
        (decide (input ∈ ports.waiting))
      match demand with
      | some demand => ok ⟨ports, demand⟩
      | none => ok ⟨{ ports with receiver := .gotCompletion }, stage.demand⟩
  else ok stage

def walk (zipper : Zipper) (stage : Stage n) : List (Event n) → Result (Stage n)
  | [] => ok stage
  | event :: rest => do
    let stage ← next zipper stage event
    walk zipper stage rest

def run (inputs : Std.U32) (zipper : Zipper) (events : List (Event inputs.val)) : Result (Stage inputs.val) := do
  let demand ← graph_ops.zip_with_n.zip_demand.ZipDemand.new inputs
  walk zipper ⟨.start _, demand⟩ events

end Stage

/-- The counter is the demand of the open pull less the elements that wait, and the flag says that an input is gone. -/
def Counts {n : Nat} (s : Ports n) (d : Demand) : Prop :=
  d.input_ports.val = n ∧ d.pending.val = (if s.demanded then (n : Int) else 0) - s.waiting.card ∧
    (d.will_shut_down = true ↔ s.gone ≠ ∅)

def Matches {n : Nat} (stage : Stage n) (s : Ports n) : Prop :=
  stage.ports = s ∧ (s.receiver = .receiving → Counts s stage.demand)

theorem ok_of_spec {α : Type} {result : Result α} {post : α → Prop} (holds : result ⦃ z => post z ⦄) :
    ∃ z, result = ok z ∧ post z := by
  cases result with
  | ret z => exact ⟨z, rfl, by simpa using holds⟩
  | vis effect rest => simp at holds
  | div => simp at holds

theorem new_counts_nothing (inputs : Std.U32) :
    ∃ d, graph_ops.zip_with_n.zip_demand.ZipDemand.new inputs = ok d ∧ Counts (.start inputs.val) d := by
  obtain ⟨number, done, value⟩ := ok_of_spec (UScalar.hcast_inBounds_spec .I64 inputs (by scalar_tac))
  exact ⟨⟨number, 0#i64, false⟩, by simp [graph_ops.zip_with_n.zip_demand.ZipDemand.new, done], value,
    by simp [Ports.start], by simp [Ports.start]⟩

/- Informal: a pull adds the number of inputs. The sum stays far below the limit of `i64`, because the number of inputs
is a `u32` and no more elements wait than there are inputs. -/
theorem pull_adds_the_inputs {n : Nat} (small : n ≤ Std.U32.max) (s : Ports n) (d : Demand) (counts : Counts s d)
    (closed : s.demanded = false) :
    ∃ d', graph_ops.zip_with_n.zip_demand.ZipDemand.on_pull d = ok d' ∧
      Counts { s with demanded := true } d' := by
  obtain ⟨ports, pending, flag⟩ := counts
  have most : s.waiting.card ≤ n := by simpa using Finset.card_le_univ s.waiting
  simp only [closed, Bool.false_eq_true, ↓reduceIte] at pending
  obtain ⟨sum, done, value⟩ := ok_of_spec
    (I64.add_spec (x := d.pending) (y := d.input_ports) (by scalar_tac) (by scalar_tac))
  refine ⟨{ d with pending := sum }, ?_, ports, ?_, flag⟩
  · simp [graph_ops.zip_with_n.zip_demand.ZipDemand.on_pull, done]
  · simp only [↓reduceIte, value, pending, ports]; grind

theorem push_takes_one {n : Nat} (small : n ≤ Std.U32.max) (s : Ports n) (d : Demand) (input : Fin n)
    (counts : Counts s d) (empty : input ∉ s.waiting) :
    ∃ d', graph_ops.zip_with_n.zip_demand.ZipDemand.on_push d = ok d' ∧ Counts (s.holding input) d' := by
  obtain ⟨ports, pending, flag⟩ := counts
  have most : s.waiting.card ≤ n := by simpa using Finset.card_le_univ s.waiting
  have low : -(n : Int) ≤ d.pending.val := by rw [pending]; split <;> grind
  obtain ⟨less, done, value⟩ := ok_of_spec
    (I64.sub_spec (x := d.pending) (y := 1#i64) (by scalar_tac) (by scalar_tac))
  refine ⟨{ d with pending := less }, ?_, ports, ?_, flag⟩
  · simp [graph_ops.zip_with_n.zip_demand.ZipDemand.on_push, done]
  · simp only [Ports.holding, Finset.card_insert_of_notMem empty, value, pending]; push_cast; grind

/- Informal: the counter is zero with an open pull only if as many elements wait as there are inputs. -/
theorem zero_iff_full {n : Nat} (s : Ports n) (d : Demand) (counts : Counts s d)
    (signalled : s.demanded = true ∨ s.waiting ≠ ∅) :
    d.pending = 0#i64 ↔ s.demanded = true ∧ s.waiting = Finset.univ := by
  obtain ⟨_, pending, _⟩ := counts
  have full : s.waiting = Finset.univ ↔ s.waiting.card = n := by
    rw [← Finset.card_eq_iff_eq_univ, Fintype.card_fin]
  have zero : d.pending = 0#i64 ↔ d.pending.val = 0 := by
    constructor
    · rintro same; rw [same]; rfl
    · intro same; apply IScalar.eq_of_val_eq; rw [same]; rfl
  rw [zero, pending, full]
  cases open_ : s.demanded with
  | true => simp only [↓reduceIte, true_and]; grind
  | false =>
    have some_ : s.waiting.card ≠ 0 := by
      rcases signalled with yes | yes
      · simp [open_] at yes
      · simpa using yes
    simp only [Bool.false_eq_true, ↓reduceIte, false_and, iff_false]; grind

theorem row_follows_the_contract {n : Nat} (small : n ≤ Std.U32.max) (zipper : Zipper) (s : Ports n) (d : Demand)
    (counts : Counts s d)
    (full : s.demanded = true ∧ s.waiting = Finset.univ) :
    ∃ stage, Stage.pushRow zipper s d = ok stage ∧ Matches stage (s.rowLeaves zipper) := by
  obtain ⟨ports, pending, flag⟩ := counts
  have zero : d.pending.val = 0 := by rw [pending, full.1, full.2]; simp
  have pull := pull_adds_the_inputs small { s.grabbed with demanded := false } d
    ⟨ports, by simp [Ports.grabbed, zero], flag⟩ rfl
  have same : ({ s.grabbed with demanded := true } : Ports n) = s.grabbed := by
    simp [Ports.grabbed, full.1]
  simp only [same] at pull
  obtain ⟨d', done, again⟩ := pull
  cases gone : d.will_shut_down with
  | true =>
    have some_ : s.gone ≠ ∅ := flag.mp gone
    cases verdict : zipper (s.rows + 1) with
    | none =>
      exact ⟨_, by simp [Stage.pushRow, verdict, graph_ops.zip_with_n.zip_demand.ZipDemand.after_row, gone]; rfl,
        by simp [Matches, Stage.follow, Ports.rowLeaves, Ports.goesOn, Ports.pushed, Ports.grabbed, verdict, some_]⟩
    | some outcome =>
      cases outcome <;>
      exact ⟨_, by simp [Stage.pushRow, verdict, graph_ops.zip_with_n.zip_demand.ZipDemand.after_failure, gone]; rfl,
        by simp [Matches, Stage.follow, Ports.rowLeaves, Ports.goesOn, Ports.grabbed, verdict, some_]⟩
  | false =>
    have none_ : s.gone = ∅ := by
      by_contra some_
      simp [flag.mpr some_] at gone
    cases verdict : zipper (s.rows + 1) with
    | none =>
      refine ⟨_, by simp [Stage.pushRow, verdict, graph_ops.zip_with_n.zip_demand.ZipDemand.after_row, gone]; rfl, ?_⟩
      refine ⟨by simp [Stage.follow, Ports.rowLeaves, Ports.goesOn, Ports.pushed, Ports.grabbed, verdict, none_], ?_⟩
      intro _
      refine ⟨ports, ?_, ?_⟩ <;>
        simp [Stage.follow, Ports.rowLeaves, Ports.goesOn, Ports.pushed, Ports.grabbed, verdict, none_, zero, gone]
    | some outcome =>
      cases outcome with
      | FailStage =>
        exact ⟨_, by simp [Stage.pushRow, verdict, graph_ops.zip_with_n.zip_demand.ZipDemand.after_failure]; rfl,
          by simp [Matches, Stage.follow, Ports.rowLeaves, Ports.grabbed, verdict]⟩
      | DropAndPull | ResetAndPull =>
        refine ⟨⟨s.grabbed, d'⟩,
          by simp [Stage.pushRow, verdict, graph_ops.zip_with_n.zip_demand.ZipDemand.after_failure, gone, done,
            Stage.follow], ?_⟩
        have stays : s.rowLeaves zipper = s.grabbed := by
          simp [Ports.rowLeaves, Ports.goesOn, Ports.grabbed, verdict, none_]
        rw [stays]
        exact ⟨rfl, fun _ => again⟩

theorem count_follows_the_contract {n : Nat} (small : n ≤ Std.U32.max) (zipper : Zipper) (s : Ports n) (d : Demand)
    (counts : Counts s d) (signalled : s.demanded = true ∨ s.waiting ≠ ∅) :
    ∃ stage, Stage.counted zipper s d = ok stage ∧ Matches stage (s.leavesIfFull zipper) := by
  have due := zero_iff_full s d counts signalled
  by_cases full : s.demanded = true ∧ s.waiting = Finset.univ
  · obtain ⟨stage, done, holds⟩ := row_follows_the_contract small zipper s d counts full
    refine ⟨stage, ?_, by simpa [Ports.leavesIfFull, full] using holds⟩
    simpa [Stage.counted, graph_ops.zip_with_n.zip_demand.ZipDemand.is_row_due, due.mpr full] using done
  · refine ⟨⟨s, d⟩, ?_, ?_⟩
    · have later : ¬ d.pending = 0#i64 := fun zero => full (due.mp zero)
      simp [Stage.counted, graph_ops.zip_with_n.zip_demand.ZipDemand.is_row_due, later]
    · simp only [Ports.leavesIfFull, full, ↓reduceIte]
      exact ⟨rfl, fun _ => counts⟩

theorem next_follows_the_contract {n : Nat} (small : n ≤ Std.U32.max) (zipper : Zipper) (stage : Stage n)
    (s : Ports n) (before : Matches stage s) (event : Event n) :
    ∃ stage', Stage.next zipper stage event = ok stage' ∧ Matches stage' (s.next zipper event) := by
  obtain ⟨same, counts⟩ := before
  subst same
  by_cases comes : stage.ports.delivers event
  swap
  · exact ⟨stage, by simp [Stage.next, comes], by simp [Ports.next, comes, Matches]; exact counts⟩
  cases event with
  | gives input =>
    obtain ⟨live, empty⟩ := id comes
    obtain ⟨d, done, counted⟩ := push_takes_one small stage.ports stage.demand input (counts live) empty
    obtain ⟨stage', ends, holds⟩ := count_follows_the_contract small zipper (stage.ports.holding input) d counted
      (.inr (Finset.insert_ne_empty _ _))
    exact ⟨stage', by simp [Stage.next, comes, done, ends], by simpa [Ports.next, comes] using holds⟩
  | asks =>
    obtain ⟨live, closed⟩ := id comes
    obtain ⟨d, done, counted⟩ := pull_adds_the_inputs small stage.ports stage.demand (counts live) closed
    obtain ⟨stage', ends, holds⟩ := count_follows_the_contract small zipper { stage.ports with demanded := true } d
      counted (.inl rfl)
    exact ⟨stage', by simp [Stage.next, comes, done, ends], by simpa [Ports.next, comes] using holds⟩
  | completes input =>
    obtain ⟨ports, pending, _⟩ := counts comes.1
    by_cases holds : input ∈ stage.ports.waiting
    · refine ⟨⟨{ stage.ports with gone := insert input stage.ports.gone }, { stage.demand with will_shut_down := true }⟩,
        by simp [Stage.next, comes, holds, graph_ops.zip_with_n.zip_demand.ZipDemand.on_upstream_finish], ?_⟩
      simp only [Ports.next, comes, holds, ↓reduceIte]
      exact ⟨rfl, fun _ => ⟨ports, pending, by simp⟩⟩
    · exact ⟨_, by simp [Stage.next, comes, holds, graph_ops.zip_with_n.zip_demand.ZipDemand.on_upstream_finish]; rfl,
        by simp [Ports.next, comes, holds, Matches]⟩

/- Informal: whatever the neighbours and the zipper do, no step of the stage overflows, and the neighbours see what the
contract says. Induction on the events, with the meaning of the counter (`Counts`) as the invariant. -/
theorem stage_follows_the_contract (inputs : Std.U32) (zipper : Zipper) (events : List (Event inputs.val)) :
    ∃ stage, Stage.run inputs zipper events = ok stage ∧ stage.ports = Ports.run zipper events := by
  have small : inputs.val ≤ Std.U32.max := by scalar_tac
  obtain ⟨d, made, counts⟩ := new_counts_nothing inputs
  suffices walked : ∀ (events : List (Event inputs.val)) (stage : Stage inputs.val) (s : Ports inputs.val),
      Matches stage s → ∃ stage', stage.walk zipper events = ok stage' ∧
        Matches stage' (events.foldl (Ports.next zipper) s) by
    obtain ⟨stage, done, holds⟩ := walked events ⟨.start _, d⟩ (.start _) ⟨rfl, fun _ => counts⟩
    exact ⟨stage, by simp [Stage.run, made, done], holds.1⟩
  intro events
  induction events with
  | nil => exact fun stage _ holds => ⟨stage, rfl, holds⟩
  | cons event rest ih =>
    intro stage s holds
    obtain ⟨middle, first, kept⟩ := next_follows_the_contract small zipper stage s holds event
    obtain ⟨last, others, ends⟩ := ih middle _ kept
    exact ⟨last, by simp [Stage.walk, first, others], ends⟩

/-- The invariants of the contract that concern the stage, in the order of the spec. -/
structure Holds {n : Nat} (zipper : Zipper) (s : Ports n) : Prop where
  aligned : ∀ input, s.given input = s.rows + if input ∈ s.waiting then 1 else 0
  passed : s.got = (List.range' 1 s.rows).filter fun row => (zipper row).isNone
  leaves : s.receiver = .receiving → s.demanded = true →
    s.waiting ≠ Finset.univ ∨ (n = 0 ∧ 1 ≤ s.rows ∧ zipper s.rows ≠ none)
  kept : s.receiver = .receiving → s.gone ⊆ s.waiting
  last : s.receiver = .gotCompletion → ¬ s.gone ⊆ s.waiting
  failed : s.receiver = .gotCallbackFailure ↔ ∃ row, 1 ≤ row ∧ row ≤ s.rows ∧ zipper row = some .FailStage
  dropped : s.receiver = .receiving → 1 ≤ s.rows → zipper s.rows ≠ none → s.demanded = true

theorem start_holds (n : Nat) (zipper : Zipper) : Holds zipper (.start n) := by
  constructor <;> simp [Ports.start]

/- Informal: a row that leaves takes one element of each input, so the counts stay level. It reaches the receiver
unless the zipper failed, and only `FailStage` turns the failure into the end of the stream. -/
theorem row_holds {n : Nat} (zipper : Zipper) (s : Ports n) (live : s.receiver = .receiving)
    (aligned : ∀ input, s.given input = s.rows + 1)
    (passed : s.got = (List.range' 1 s.rows).filter fun row => (zipper row).isNone)
    (sound : ∀ row, 1 ≤ row → row ≤ s.rows → zipper row ≠ some .FailStage) (demanded : s.demanded = true) :
    Holds zipper (s.rowLeaves zipper) := by
  have more : List.range' 1 (s.rows + 1) = List.range' 1 s.rows ++ [s.rows + 1] := by
    rw [List.range'_concat]; simp [Nat.add_comm]
  have none_full : (∅ : Finset (Fin n)) = Finset.univ → n = 0 := by
    intro same
    have cards := congrArg Finset.card same
    simpa using cards.symm
  have grown : ∀ row, row ≤ s.rows + 1 → row ≤ s.rows ∨ row = s.rows + 1 := fun row => by grind
  cases verdict : zipper (s.rows + 1) with
  | none =>
    by_cases gone : s.gone = ∅ <;>
    constructor <;>
    simp [Ports.rowLeaves, Ports.goesOn, Ports.pushed, Ports.grabbed, verdict, gone, aligned, passed, more, live,
      List.filter_append] <;>
    grind
  | some outcome =>
    cases outcome <;> by_cases gone : s.gone = ∅ <;>
    constructor <;>
    simp [Ports.rowLeaves, Ports.goesOn, Ports.grabbed, verdict, gone, aligned, passed, more, live, demanded,
      List.filter_append] <;>
    grind

theorem next_holds {n : Nat} (zipper : Zipper) (s : Ports n) (before : Holds zipper s) (event : Event n) :
    Holds zipper (s.next zipper event) := by
  by_cases comes : s.delivers event
  swap
  · simpa [Ports.next, comes] using before
  obtain ⟨aligned, passed, leaves, kept, last, failed, dropped⟩ := before
  have live : s.receiver = .receiving := by cases event <;> exact comes.1
  have sound : ∀ row, 1 ≤ row → row ≤ s.rows → zipper row ≠ some .FailStage := by
    intro row one most fails
    have ended := failed.mpr ⟨row, one, most, fails⟩
    simp [live] at ended
  cases event with
  | gives input =>
    have empty : input ∉ s.waiting := comes.2
    have level : ∀ other, (s.holding input).given other =
        s.rows + if other ∈ insert input s.waiting then 1 else 0 := by
      intro other
      by_cases same : other = input
      · subst same; simp [Ports.holding, aligned, empty]
      · simp [Ports.holding, aligned, same]
    simp only [Ports.next, comes, ↓reduceIte, Ports.leavesIfFull]
    by_cases full : s.demanded = true ∧ insert input s.waiting = Finset.univ
    · rw [ite_eq_left (by simpa [Ports.holding] using full)]
      exact row_holds zipper _ live (fun other => by rw [level, full.2]; simp [Ports.holding]) passed sound full.1
    · rw [ite_eq_right (by simpa [Ports.holding] using full)]
      refine ⟨level, passed, fun _ asked => .inl fun all => full ⟨asked, all⟩, fun _ => ?_, ?_, failed, dropped⟩
      · exact (kept live).trans (Finset.subset_insert _ _)
      · intro ended; simp [Ports.holding, live] at ended
  | asks =>
    simp only [Ports.next, comes, ↓reduceIte, Ports.leavesIfFull]
    by_cases full : s.waiting = Finset.univ
    · rw [ite_eq_left ⟨trivial, full⟩]
      exact row_holds zipper _ live (fun other => by simp [aligned, full]) passed sound rfl
    · rw [ite_eq_right (by simpa using full)]
      exact ⟨aligned, passed, fun _ _ => .inl full, kept, last, failed, fun _ _ _ => rfl⟩
  | completes input =>
    by_cases holds : input ∈ s.waiting
    · simp only [Ports.next, comes, holds, ↓reduceIte]
      refine ⟨aligned, passed, leaves, fun _ => Finset.insert_subset holds (kept live), ?_, failed, dropped⟩
      intro ended; simp [live] at ended
    · simp only [Ports.next, comes, holds, ↓reduceIte, ↓reduceIte]
      refine ⟨aligned, passed, by simp, by simp, fun _ all => holds (all (Finset.mem_insert_self _ _)), ?_, by simp⟩
      constructor
      · simp
      · rintro ⟨row, one, most, fails⟩; exact absurd fails (sound row one most)

theorem run_holds {n : Nat} (zipper : Zipper) (events : List (Event n)) : Holds zipper (Ports.run zipper events) := by
  unfold Ports.run
  generalize begun : Ports.start n = s
  have holds : Holds zipper s := begun ▸ start_holds n zipper
  clear begun
  induction events generalizing s with
  | nil => exact holds
  | cons event rest ih => exact ih _ (next_holds zipper s holds event)

/- Informal: each row has taken one element of every input, and an input that holds an element is one ahead. The
receiver has the rows in their order, but for those for which the zipper failed (`Graph.scala:1312`). -/
theorem rows_stay_aligned (inputs : Std.U32) (zipper : Zipper) (events : List (Event inputs.val)) :
    ∃ stage, Stage.run inputs zipper events = ok stage ∧
      (∀ input, stage.ports.given input = stage.ports.rows + if input ∈ stage.ports.waiting then 1 else 0) ∧
      stage.ports.got = (List.range' 1 stage.ports.rows).filter fun row => (zipper row).isNone := by
  obtain ⟨stage, done, same⟩ := stage_follows_the_contract inputs zipper events
  exact ⟨stage, done, same ▸ (run_holds zipper events).aligned, same ▸ (run_holds zipper events).passed⟩

/- Informal: `Emits when all of the inputs has an element available` (`Graph.scala:1253`). With at least one input, a
demand stays open only while some input holds no element. Without an input, only a dropped row leaves it open. -/
theorem full_row_leaves_on_demand (inputs : Std.U32) (zipper : Zipper) (events : List (Event inputs.val)) :
    ∃ stage, Stage.run inputs zipper events = ok stage ∧
      (stage.ports.receiver = .receiving → stage.ports.demanded = true →
        (∃ input, input ∉ stage.ports.waiting) ∨
          (inputs.val = 0 ∧ 1 ≤ stage.ports.rows ∧ zipper stage.ports.rows ≠ none)) := by
  obtain ⟨stage, done, same⟩ := stage_follows_the_contract inputs zipper events
  refine ⟨stage, done, fun live asked => ?_⟩
  rw [same] at live asked ⊢
  refine ((run_holds zipper events).leaves live asked).imp_left fun some_ => ?_
  by_contra none_
  exact some_ (Finset.eq_univ_iff_forall.mpr fun input => by
    by_contra empty
    exact none_ ⟨input, empty⟩)

/- Informal: `Completes when any upstream completes` (`Graph.scala:1346-1349`): the stream goes on behind the end of an
input only while the last element of that input waits. -/
theorem no_stream_outlives_an_empty_input (inputs : Std.U32) (zipper : Zipper) (events : List (Event inputs.val)) :
    ∃ stage, Stage.run inputs zipper events = ok stage ∧
      (stage.ports.receiver = .receiving → stage.ports.gone ⊆ stage.ports.waiting) := by
  obtain ⟨stage, done, same⟩ := stage_follows_the_contract inputs zipper events
  exact ⟨stage, done, same ▸ (run_holds zipper events).kept⟩

/- Informal: the stage completes by itself only if an input is gone whose elements have all left. -/
theorem last_elements_get_their_row (inputs : Std.U32) (zipper : Zipper) (events : List (Event inputs.val)) :
    ∃ stage, Stage.run inputs zipper events = ok stage ∧
      (stage.ports.receiver = .gotCompletion →
        ∃ input, input ∈ stage.ports.gone ∧ input ∉ stage.ports.waiting) := by
  obtain ⟨stage, done, same⟩ := stage_follows_the_contract inputs zipper events
  refine ⟨stage, done, fun ended => ?_⟩
  exact Finset.not_subset.mp ((same ▸ (run_holds zipper events).last) ended)

/- Informal: the stage fails exactly when the zipper failed for a row under `Stop` (`Graph.scala:1314-1317`). -/
theorem only_stop_fails (inputs : Std.U32) (zipper : Zipper) (events : List (Event inputs.val)) :
    ∃ stage, Stage.run inputs zipper events = ok stage ∧
      (stage.ports.receiver = .gotCallbackFailure ↔
        ∃ row, 1 ≤ row ∧ row ≤ stage.ports.rows ∧ zipper row = some .FailStage) := by
  obtain ⟨stage, done, same⟩ := stage_follows_the_contract inputs zipper events
  exact ⟨stage, done, same ▸ (run_holds zipper events).failed⟩

/- Informal: while the stream goes on behind a row that was dropped, the demand for it stays open
(`Graph.scala:1318-1323`). -/
theorem dropped_row_keeps_the_demand (inputs : Std.U32) (zipper : Zipper) (events : List (Event inputs.val)) :
    ∃ stage, Stage.run inputs zipper events = ok stage ∧
      (stage.ports.receiver = .receiving → 1 ≤ stage.ports.rows → zipper stage.ports.rows ≠ none →
        stage.ports.demanded = true) := by
  obtain ⟨stage, done, same⟩ := stage_follows_the_contract inputs zipper events
  exact ⟨stage, done, same ▸ (run_holds zipper events).dropped⟩

end StreamDomain.Proofs.ZipDemand
