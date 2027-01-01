import LogStackTrace.Funs
import LogStackTrace.Spec
/-
Proofs about the extracted `StackTraceDecision` and `CauseClass` of `fraktor-actor-domain`.

Source: `crates/actor/kernel/specs/interface/log_stack_trace_contract.qnt`, the action `log` and the
invariants `noTraceExactlyForNoStackTrace`, `pekkoRaisedDecides` and `valueDecidesOtherwise`.
`leaves_out_refines` translates all three, for every failure kind and every value.
`is_no_stack_trace_refines` decides the membership in `NO_STACK_TRACE` for every byte slice, and
`a_path_is_no_class` shows that a Rust type path never is one of these names, and
`no_cause_is_an_ordinary_name` that `NoCause` is none either.
-/

namespace LogStackTrace.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_domain LogStackTrace.Spec
open event.stack_trace_decision

private theorem equal_refines (left right : Slice U8) :
    StackTraceDecision.equal left right ⦃ b => b = decide (left.val = right.val) ⦄ := by
  unfold StackTraceDecision.equal
  dsimp only
  split
  · rename_i hNe
    simp only [WP.spec_ok]
    symm
    rw [decide_eq_false_iff_not]
    intro h
    have := congrArg List.length h
    simp only [bne_iff_ne] at hNe
    scalar_tac
  · rename_i hNe
    have hLen : left.val.length = right.val.length := by
      simp only [bne_iff_ne, ne_eq, Decidable.not_not] at hNe
      scalar_tac
    unfold StackTraceDecision.equal_loop
    refine loop.spec_decr_nat (fun idx : Usize => right.length - idx.val)
      (fun idx => idx.val ≤ right.length ∧
        (left.val.drop idx.val = right.val.drop idx.val ↔ left.val = right.val)) _ _ _ ?_ ?_
    · rintro idx ⟨hIdx, hIff⟩
      unfold StackTraceDecision.equal_loop.body
      dsimp only
      split
      · have hLtRight : idx.val < right.val.length := by scalar_tac
        have hLtLeft : idx.val < left.val.length := by
          rw [hLen]
          exact hLtRight
        step as ⟨a, hA⟩
        step as ⟨b, hB⟩
        rw [← List.cons_getElem_drop_succ (h := hLtLeft),
          ← List.cons_getElem_drop_succ (h := hLtRight), ← hA, ← hB, List.cons.injEq] at hIff
        split
        · rename_i hDiff
          simp only [bne_iff_ne] at hDiff
          simp only [WP.spec_ok]
          symm
          rw [decide_eq_false_iff_not, ← hIff]
          exact fun h => hDiff h.1
        · rename_i hSame
          simp only [bne_iff_ne, ne_eq, Decidable.not_not] at hSame
          step as ⟨next, hNext⟩
          have hNextVal : next.val = idx.val + 1 := by scalar_tac
          refine ⟨by scalar_tac, ?_, by scalar_tac⟩
          rw [hNextVal, ← hIff]
          exact ⟨fun h => ⟨hSame, h⟩, fun h => h.2⟩
      · have hEnd : idx.val = right.val.length := by scalar_tac
        simp only [WP.spec_ok]
        symm
        rw [decide_eq_true_eq, ← hIff, List.drop_eq_nil_of_le (Nat.le_of_eq (hLen.trans hEnd.symm)),
          List.drop_eq_nil_of_le (Nat.le_of_eq hEnd.symm)]
    · exact ⟨by scalar_tac, by simp⟩

/-- Two byte strings are equal when their values are. -/
private theorem eq_iff_codes (left right : List U8) (text : String)
    (hText : right.map (·.val) = codes text) : left = right ↔ left.map (·.val) = codes text := by
  rw [← hText]
  refine ⟨fun h => by rw [h], fun h => ?_⟩
  exact List.map_injective_iff.mpr (fun _ _ => UScalar.eq_of_val_eq) h

/-- The extracted decision is `isNoStackTrace` for every name, and it never fails. -/
theorem is_no_stack_trace_refines (cause : Slice U8) :
    StackTraceDecision.is_no_stack_trace cause ⦃ b => b = isNoStackTrace cause.val ⦄ := by
  unfold StackTraceDecision.is_no_stack_trace
  have hNames (word : Slice U8) (text : String) (hText : word.val.map (·.val) = codes text) :
      StackTraceDecision.equal cause word
        ⦃ b => b = decide (cause.val.map (·.val) = codes text) ⦄ := by
    apply WP.spec_mono (equal_refines cause word)
    intro b hb
    rw [hb, decide_eq_decide.mpr (eq_iff_codes _ _ _ hText)]
  have hSpec : isNoStackTrace cause.val =
      (decide (cause.val.map (·.val) = codes "ActorKilledException") ||
        (decide (cause.val.map (·.val) = codes "DeathPactException") ||
          decide (cause.val.map (·.val) = codes "AskTimeoutException"))) := by
    simp only [isNoStackTrace, noStackTraceClasses, List.map_cons, List.map_nil,
      List.mem_cons, List.not_mem_nil, or_false, Bool.decide_or]
  rw [hSpec]
  simp only [lift, bind_ok]
  apply WP.spec_bind (hNames _ "ActorKilledException" (by decide))
  rintro b0 h0
  rw [← h0]
  cases b0
  · simp only [Bool.false_eq_true, ↓reduceIte, Bool.false_or]
    apply WP.spec_bind (hNames _ "DeathPactException" (by decide))
    rintro b1 h1
    rw [← h1]
    cases b1
    · simp only [Bool.false_eq_true, ↓reduceIte, Bool.false_or]
      exact hNames _ "AskTimeoutException" (by decide)
    · simp only [↓reduceIte, WP.spec_ok, Bool.true_or]
  · simp only [↓reduceIte, WP.spec_ok, Bool.true_or]

/-- `NoCause` is the name of no class without a stack trace: only the object `Error.NoCause` is left
out, and by its identity (`event/Logging.scala:1166`). -/
theorem no_cause_is_an_ordinary_name (cause : List U8) (hName : cause.map (·.val) = codes "NoCause") :
    isNoStackTrace cause = false := by
  unfold isNoStackTrace
  rw [hName]
  decide

/-- A name with a colon, which every path of a Rust type has, is no class without a stack trace,
whatever its last segment is. -/
theorem a_path_is_no_class (cause : List U8) (hColon : 58#u8 ∈ cause) :
    isNoStackTrace cause = false := by
  have hMem : 58 ∈ cause.map (·.val) := List.mem_map.mpr ⟨58#u8, hColon, rfl⟩
  have hNone : ∀ cls ∈ noStackTraceClasses.map codes, 58 ∉ cls := by decide
  unfold isNoStackTrace
  rw [decide_eq_false_iff_not]
  exact fun h => hNone _ h hMem

open event.cause_class event.cause_payload supervision.supervision_failure_kind

/-- The origin that a failure kind of the kernel stands for. -/
def originOf : SupervisionFailureKind → Origin
  | .Initialization => .initialization
  | .Killed => .kill
  | .DeathPact => .unhandledTerminated
  | .MessageHandling => .receive
  | .PostRestart => .restart
  | .NonException => .nonException

/-- The value that a payload of the kernel stands for. -/
def valueOf : CausePayload → Value
  | .ActorKilled => .actorKilled
  | .DeathPact => .deathPact
  | .AskTimeout => .askTimeout
  | .ApplicationNoStackTrace => .applicationNoStackTrace
  | .Other => .unknown

/-- The class of a failure is Pekko's, by name, for every kind and
every value, and there is none exactly when it is a class of the application. -/
theorem of_failure_refines (kind : SupervisionFailureKind) (payload : CausePayload) :
    CauseClass.of_failure kind payload
      ⦃ cls => match cls, (failureClass (originOf kind) (valueOf payload)).pekkoName with
        | some c, some text => CauseClass.name c ⦃ word => word.val.map (·.val) = codes text ⦄
        | none, none => True
        | _, _ => False ⦄ := by
  cases kind <;> cases payload <;>
    simp only [CauseClass.of_failure, CauseClass.name, originOf, valueOf, failureClass,
      raisedByPekko, classOfValue, Option.getD, Throwable.pekkoName, WP.spec_ok] <;> decide +kernel

/-- The extracted decision is `leavesOut` for every failure kind and every value, and it never
fails. -/
theorem leaves_out_refines (kind : SupervisionFailureKind) (payload : CausePayload) :
    StackTraceDecision.leaves_out kind payload
      ⦃ b => b = leavesOut (originOf kind) (valueOf payload) ⦄ := by
  cases kind <;> cases payload <;>
    simp only [StackTraceDecision.leaves_out, CauseClass.of_failure, CauseClass.is_no_stack_trace,
      bind_ok, WP.spec_ok] <;> decide

/-- An exception of the application that mixes in `NoStackTrace` is printed without a stack trace
exactly when the actor raised it itself, and with the one of the wrapper when Pekko raised
`ActorInitializationException` or `PostRestartException` around it
(`actor/Actor.scala:198-199,247-251`, `event/Logging.scala:1165-1174`). `Kill` and an unhandled
`Terminated` are a `NoStackTrace` of Pekko whatever the value is. -/
theorem application_no_stack_trace_leaves_out (kind : SupervisionFailureKind) :
    StackTraceDecision.leaves_out kind .ApplicationNoStackTrace
      ⦃ b => b = true ↔ kind ≠ .Initialization ∧ kind ≠ .PostRestart ⦄ := by
  apply WP.spec_mono (leaves_out_refines kind .ApplicationNoStackTrace)
  rintro b rfl
  cases kind <;> simp [leavesOut, failureClass, raisedByPekko, classOfValue, originOf, valueOf,
    Throwable.isNoStackTrace, noStackTraceClasses]

/-- The mark is the only difference that an exception of the application makes: without it, the same
failure is printed with a stack trace unless Pekko raised a `NoStackTrace` of its own. -/
theorem other_value_leaves_out (kind : SupervisionFailureKind) :
    StackTraceDecision.leaves_out kind .Other
      ⦃ b => b = true ↔ kind = .Killed ∨ kind = .DeathPact ⦄ := by
  apply WP.spec_mono (leaves_out_refines kind .Other)
  rintro b rfl
  cases kind <;> simp [leavesOut, failureClass, raisedByPekko, classOfValue, originOf, valueOf,
    Throwable.isNoStackTrace, noStackTraceClasses]

/-- The name of a class, read as text, decides as the class itself does. -/
theorem name_decides_as_the_class (cls : CauseClass) :
    (do
        let text ← CauseClass.name cls
        StackTraceDecision.is_no_stack_trace text)
      ⦃ b => CauseClass.is_no_stack_trace cls = ok b ⦄ := by
  cases cls <;>
    (simp only [CauseClass.name, CauseClass.is_no_stack_trace, bind_ok]
     apply WP.spec_mono (is_no_stack_trace_refines _)
     rintro b rfl
     refine congrArg ok ?_
     decide +kernel)

private theorem all_val :
    CauseClass.ALL.val = [.ActorInitialization, .PostRestart, .ActorKilled, .DeathPact, .AskTimeout] := by
  unfold CauseClass.ALL
  rfl

/-- `ALL` holds every class, and no class twice. -/
theorem all_holds_each_class_once :
    (∀ cls : CauseClass, cls ∈ CauseClass.ALL.val) ∧ CauseClass.ALL.val.Nodup := by
  rw [all_val]
  exact ⟨fun cls => by cases cls <;> simp, by simp⟩

/-- The classes of `ALL` that are a `NoStackTrace` have exactly the names of Pekko's. The built-in
hierarchy of the test kit takes its `NoStackTrace` classes from them. -/
theorem no_stack_trace_classes_of_all (text : String) :
    codes text ∈ noStackTraceClasses.map codes ↔
      ∃ cls ∈ CauseClass.ALL.val, CauseClass.is_no_stack_trace cls = ok true ∧
        CauseClass.name cls ⦃ word => word.val.map (·.val) = codes text ⦄ := by
  have hAll := all_holds_each_class_once.1
  constructor
  · intro h
    simp only [noStackTraceClasses, List.map_cons, List.map_nil, List.mem_cons, List.not_mem_nil, or_false] at h
    rcases h with h | h | h <;> rw [h]
    · exact ⟨.ActorKilled, hAll _, rfl, by simp only [CauseClass.name, WP.spec_ok]; decide +kernel⟩
    · exact ⟨.DeathPact, hAll _, rfl, by simp only [CauseClass.name, WP.spec_ok]; decide +kernel⟩
    · exact ⟨.AskTimeout, hAll _, rfl, by simp only [CauseClass.name, WP.spec_ok]; decide +kernel⟩
  · rintro ⟨cls, -, hNo, hName⟩
    cases cls <;> simp only [CauseClass.is_no_stack_trace, ok.injEq, Bool.false_eq_true] at hNo <;>
      (simp only [CauseClass.name, WP.spec_ok] at hName
       rw [← hName]
       decide +kernel)

end LogStackTrace.Proofs
