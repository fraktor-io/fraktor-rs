import LogStackTrace.Funs
import LogStackTrace.Spec
/-
Proofs that the extracted `StackTraceDecision::is_no_stack_trace` of `fraktor-actor-kernel-domain`
decides `LogStackTrace.Spec.isNoStackTrace` for every byte slice, and that the class of a cause
depends neither on the module before it nor on the text after it.

`StackTraceDecision::leaves_out` and `CauseClass` are proved against `LogStackTrace.Spec.leavesOut`
and `LogStackTrace.Spec.failureClass` for every recorded type name, with none as well, every failure
kind, and every value.
-/

namespace LogStackTrace.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_kernel_domain LogStackTrace.Spec
open event.stack_trace_decision

private theorem is_path_byte_refines (byte : U8) :
    StackTraceDecision.is_path_byte byte = ok (isPathByte byte) := by
  unfold StackTraceDecision.is_path_byte isPathByte
  repeat' split
  all_goals
    congr 1
    apply Bool.eq_iff_iff.mpr
    simp only [decide_eq_true_eq, true_iff]
    scalar_tac

private theorem path_end_refines (cause : Slice U8) :
    StackTraceDecision.path_end cause
      ⦃ r => r.val ≤ cause.length ∧ cause.val.take r.val = cause.val.takeWhile isPathByte ⦄ := by
  unfold StackTraceDecision.path_end StackTraceDecision.path_end_loop
  refine loop.spec_decr_nat (fun idx : Usize => cause.length - idx.val)
    (fun idx => idx.val ≤ cause.length ∧
      cause.val.take idx.val ++ (cause.val.drop idx.val).takeWhile isPathByte =
        cause.val.takeWhile isPathByte) _ _ _ ?_ ?_
  · rintro idx ⟨hIdx, hEq⟩
    unfold StackTraceDecision.path_end_loop.body
    dsimp only
    split
    · have hLt : idx.val < cause.val.length := by scalar_tac
      step as ⟨byte, hByte⟩
      have hDrop : cause.val.drop idx.val = byte :: cause.val.drop (idx.val + 1) := by
        rw [← List.cons_getElem_drop_succ (h := hLt), hByte]
      rw [is_path_byte_refines, bind_ok]
      cases hPath : isPathByte byte
      · simp only [Bool.false_eq_true, ↓reduceIte, WP.spec_ok]
        rw [hDrop] at hEq
        simp only [List.takeWhile_cons, hPath, Bool.false_eq_true, ↓reduceIte, List.append_nil] at hEq
        exact ⟨hIdx, hEq⟩
      · simp only [↓reduceIte]
        step as ⟨next, hNext⟩
        have hNextVal : next.val = idx.val + 1 := by scalar_tac
        refine ⟨by scalar_tac, ?_, by scalar_tac⟩
        rw [← hEq, hDrop, hNextVal, List.take_add_one, List.getElem?_eq_getElem hLt, ← hByte]
        simp [hPath]
    · have hNil : cause.val.drop idx.val = [] := List.drop_eq_nil_of_le (by scalar_tac)
      simp only [WP.spec_ok]
      rw [hNil] at hEq
      exact ⟨hIdx, by simpa using hEq⟩
  · exact ⟨by scalar_tac, by simp⟩

/-- The bytes before `n + 1`, from the last one. -/
private theorem reverse_take_succ (bytes : List U8) (n : Nat) (h : n < bytes.length) :
    (bytes.take (n + 1)).reverse = bytes[n] :: (bytes.take n).reverse := by
  rw [List.take_add_one, List.getElem?_eq_getElem h]
  simp

private theorem without_colons_refines (cause : Slice U8) (last : Usize)
    (hLast : last.val ≤ cause.length) :
    StackTraceDecision.without_colons cause last
      ⦃ r => r.val ≤ last.val ∧
        (cause.val.take r.val).reverse = (cause.val.take last.val).reverse.dropWhile isColon ⦄ := by
  unfold StackTraceDecision.without_colons StackTraceDecision.without_colons_loop
  refine loop.spec_decr_nat (fun idx : Usize => idx.val)
    (fun idx => idx.val ≤ last.val ∧
      (cause.val.take idx.val).reverse.dropWhile isColon =
        (cause.val.take last.val).reverse.dropWhile isColon) _ _ _ ?_ ?_
  · rintro idx ⟨hIdx, hEq⟩
    unfold StackTraceDecision.without_colons_loop.body
    split
    · step as ⟨prev, hPrev⟩
      have hLt : prev.val < cause.val.length := by scalar_tac
      have hIdxVal : idx.val = prev.val + 1 := by scalar_tac
      have hPrevIdx : prev.val < idx.val := by
        rw [hIdxVal]
        exact Nat.lt_succ_self _
      have hPrevLast : prev.val < last.val := Nat.lt_of_lt_of_le hPrevIdx hIdx
      step as ⟨byte, hByte⟩
      have hRev := reverse_take_succ cause.val prev.val hLt
      rw [← hIdxVal, ← hByte] at hRev
      split
      · rename_i hColon
        have hIs : isColon byte = true := by simp [isColon, hColon]
        simp only [WP.spec_ok]
        refine ⟨Nat.le_of_lt hPrevLast, ?_, hPrevIdx⟩
        rw [← hEq, hRev, List.dropWhile_cons, hIs]
        rfl
      · rename_i hColon
        have hIs : isColon byte = false := by
          simp only [isColon, decide_eq_false_iff_not]
          exact fun h => hColon (UScalar.eq_of_val_eq h)
        simp only [WP.spec_ok]
        refine ⟨hIdx, ?_⟩
        rw [← hEq, hRev, List.dropWhile_cons, hIs]
        rfl
    · have hZero : idx.val = 0 := by scalar_tac
      simp only [WP.spec_ok]
      refine ⟨hIdx, ?_⟩
      rw [← hEq, hZero]
      rfl
  · exact ⟨Nat.le_refl _, rfl⟩

private theorem class_start_refines (cause : Slice U8) (last : Usize)
    (hLast : last.val ≤ cause.length) :
    StackTraceDecision.class_start cause last
      ⦃ r => r.val ≤ last.val ∧
        ((cause.val.take last.val).drop r.val).reverse =
          (cause.val.take last.val).reverse.takeWhile (fun b => !isColon b) ⦄ := by
  unfold StackTraceDecision.class_start StackTraceDecision.class_start_loop
  refine loop.spec_decr_nat (fun idx : Usize => idx.val)
    (fun idx => idx.val ≤ last.val ∧
      ((cause.val.take last.val).drop idx.val).reverse ++
          (cause.val.take idx.val).reverse.takeWhile (fun b => !isColon b) =
        (cause.val.take last.val).reverse.takeWhile (fun b => !isColon b)) _ _ _ ?_ ?_
  · rintro idx ⟨hIdx, hEq⟩
    unfold StackTraceDecision.class_start_loop.body
    split
    · step as ⟨prev, hPrev⟩
      have hLt : prev.val < cause.val.length := by scalar_tac
      have hIdxVal : idx.val = prev.val + 1 := by scalar_tac
      have hPrevIdx : prev.val < idx.val := by
        rw [hIdxVal]
        exact Nat.lt_succ_self _
      have hPrevLast : prev.val < last.val := Nat.lt_of_lt_of_le hPrevIdx hIdx
      step as ⟨byte, hByte⟩
      have hRev := reverse_take_succ cause.val prev.val hLt
      rw [← hIdxVal, ← hByte] at hRev
      have hLtTake : prev.val < (cause.val.take last.val).length := by
        rw [List.length_take]
        exact Nat.lt_min.mpr ⟨hPrevLast, hLt⟩
      have hDrop : (cause.val.take last.val).drop prev.val =
          byte :: (cause.val.take last.val).drop idx.val := by
        rw [← List.cons_getElem_drop_succ (h := hLtTake), List.getElem_take, ← hByte, hIdxVal]
      split
      · rename_i hColon
        have hIs : isColon byte = false := by
          simp only [bne_iff_ne] at hColon
          simp only [isColon, decide_eq_false_iff_not]
          exact fun h => hColon (UScalar.eq_of_val_eq h)
        simp only [WP.spec_ok]
        refine ⟨Nat.le_of_lt hPrevLast, ?_, hPrevIdx⟩
        rw [← hEq, hRev, hDrop]
        simp [hIs]
      · rename_i hColon
        have hIs : isColon byte = true := by
          simp only [bne_iff_ne, ne_eq, Decidable.not_not] at hColon
          simp [isColon, hColon]
        simp only [WP.spec_ok]
        refine ⟨hIdx, ?_⟩
        rw [← hEq, hRev]
        simp [hIs]
    · have hZero : idx.val = 0 := by scalar_tac
      simp only [WP.spec_ok]
      refine ⟨hIdx, ?_⟩
      rw [← hEq, hZero]
      simp
  · refine ⟨Nat.le_refl _, ?_⟩
    simp

private theorem names_refines (cause : Slice U8) (start last : Usize) (word : Slice U8)
    (hStart : start.val ≤ last.val) (hLast : last.val ≤ cause.length) :
    StackTraceDecision.names cause start last word
      ⦃ b => b = decide ((cause.val.take last.val).drop start.val = word.val) ⦄ := by
  have hLen : ((cause.val.take last.val).drop start.val).length = last.val - start.val := by
    rw [List.length_drop, List.length_take]
    scalar_tac
  unfold StackTraceDecision.names
  step as ⟨size, hSize⟩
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
    have hWord : ((cause.val.take last.val).drop start.val).length = word.val.length := by
      simp only [bne_iff_ne, ne_eq, Decidable.not_not] at hNe
      scalar_tac
    unfold StackTraceDecision.names_loop
    refine loop.spec_decr_nat (fun idx : Usize => word.length - idx.val)
      (fun idx => idx.val ≤ word.length ∧
        (((cause.val.take last.val).drop start.val).drop idx.val = word.val.drop idx.val ↔
          (cause.val.take last.val).drop start.val = word.val)) _ _ _ ?_ ?_
    · rintro idx ⟨hIdx, hIff⟩
      unfold StackTraceDecision.names_loop.body
      dsimp only
      split
      · have hLtWord : idx.val < word.val.length := by scalar_tac
        have hLtClass : idx.val < ((cause.val.take last.val).drop start.val).length := by
          rw [hWord]
          exact hLtWord
        step as ⟨at_, hAt⟩
        step as ⟨left, hLeft⟩
        step as ⟨right, hRight⟩
        have hClass : ((cause.val.take last.val).drop start.val)[idx.val] = left := by
          rw [List.getElem_drop, List.getElem_take, hLeft]
          simp only [hAt]
        rw [← List.cons_getElem_drop_succ (h := hLtClass),
          ← List.cons_getElem_drop_succ (h := hLtWord), hClass, ← hRight, List.cons.injEq] at hIff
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
      · have hEnd : idx.val = word.val.length := by scalar_tac
        simp only [WP.spec_ok]
        symm
        rw [decide_eq_true_eq, ← hIff, List.drop_eq_nil_of_le (Nat.le_of_eq (hWord.trans hEnd.symm)),
          List.drop_eq_nil_of_le (Nat.le_of_eq hEnd.symm)]
    · exact ⟨by scalar_tac, by simp⟩

/-- Two byte strings are equal when their values are. -/
private theorem eq_iff_codes (left right : List U8) (text : String)
    (hText : right.map (·.val) = codes text) : left = right ↔ left.map (·.val) = codes text := by
  rw [← hText]
  refine ⟨fun h => by rw [h], fun h => ?_⟩
  exact List.map_injective_iff.mpr (fun _ _ => UScalar.eq_of_val_eq) h

/-- The extracted decision is `isNoStackTrace` for every text, and it never fails. -/
theorem is_no_stack_trace_refines (cause : Slice U8) :
    StackTraceDecision.is_no_stack_trace cause ⦃ b => b = isNoStackTrace cause.val ⦄ := by
  unfold StackTraceDecision.is_no_stack_trace
  apply WP.spec_bind (path_end_refines cause)
  rintro stop ⟨hStop, hPath⟩
  apply WP.spec_bind (without_colons_refines cause stop hStop)
  rintro last ⟨hLast, hCore⟩
  apply WP.spec_bind (class_start_refines cause last (by scalar_tac))
  rintro start ⟨hStart, hClass⟩
  have hName : (cause.val.take last.val).drop start.val = className cause.val := by
    unfold className
    rw [← hPath, ← hCore, ← hClass, List.reverse_reverse]
  have hNames (word : Slice U8) (text : String) (hText : word.val.map (·.val) = codes text) :
      StackTraceDecision.names cause start last word
        ⦃ b => b = decide ((className cause.val).map (·.val) = codes text) ⦄ := by
    apply WP.spec_mono (names_refines cause start last word hStart (Nat.le_trans hLast hStop))
    intro b hb
    rw [hb, hName, decide_eq_decide.mpr (eq_iff_codes _ _ _ hText)]
  have hSpec : isNoStackTrace cause.val =
      (decide ((className cause.val).map (·.val) = codes "NoCause") ||
        (decide ((className cause.val).map (·.val) = codes "ActorKilledException") ||
          (decide ((className cause.val).map (·.val) = codes "ActorKilledError") ||
            (decide ((className cause.val).map (·.val) = codes "DeathPactException") ||
              decide ((className cause.val).map (·.val) = codes "AskTimeoutException"))))) := by
    simp only [isNoStackTrace, noStackTraceClasses, List.map_cons, List.map_nil,
      List.mem_cons, List.not_mem_nil, or_false, Bool.decide_or]
  rw [hSpec]
  simp only [lift, bind_ok]
  apply WP.spec_bind (hNames _ "NoCause" (by decide))
  rintro b0 h0
  rw [← h0]
  cases b0
  · simp only [Bool.false_eq_true, ↓reduceIte, Bool.false_or]
    apply WP.spec_bind (hNames _ "ActorKilledException" (by decide))
    rintro b1 h1
    rw [← h1]
    cases b1
    · simp only [Bool.false_eq_true, ↓reduceIte, Bool.false_or]
      apply WP.spec_bind (hNames _ "ActorKilledError" (by decide))
      rintro b2 h2
      rw [← h2]
      cases b2
      · simp only [Bool.false_eq_true, ↓reduceIte, Bool.false_or]
        apply WP.spec_bind (hNames _ "DeathPactException" (by decide))
        rintro b3 h3
        rw [← h3]
        cases b3
        · simp only [Bool.false_eq_true, ↓reduceIte, Bool.false_or]
          exact hNames _ "AskTimeoutException" (by decide)
        · simp only [↓reduceIte, WP.spec_ok, Bool.true_or]
      · simp only [↓reduceIte, WP.spec_ok, Bool.true_or]
    · simp only [↓reduceIte, WP.spec_ok, Bool.true_or]
  · simp only [↓reduceIte, WP.spec_ok, Bool.true_or]

/-- The class of a cause depends neither on the module before it nor on the text after it:
`<module>:<class><rest>` names `<class>`, where `<class>` is not empty and has no colon, and
`<rest>` is empty or starts with a byte that no path has. -/
theorem class_of_a_path (modulePath cls rest : List U8)
    (hModule : ∀ b ∈ modulePath, isPathByte b = true)
    (hClass : ∀ b ∈ cls, isPathByte b = true ∧ isColon b = false) (hNonempty : cls ≠ [])
    (hRest : rest.head?.all (fun b => !isPathByte b)) :
    className (modulePath ++ 58#u8 :: cls ++ rest) = cls := by
  have hStop : rest.takeWhile isPathByte = [] := by
    cases rest with
    | nil => rfl
    | cons b tail =>
      have hHead : isPathByte b = false := by simpa using hRest
      simp [hHead]
  have hTake : (modulePath ++ 58#u8 :: cls ++ rest).takeWhile isPathByte =
      modulePath ++ 58#u8 :: cls := by
    rw [List.takeWhile_append_of_pos, hStop, List.append_nil]
    intro b hb
    rcases List.mem_append.mp hb with h | h
    · exact hModule b h
    · rcases List.mem_cons.mp h with h | h
      · rw [h]
        decide
      · exact (hClass b h).1
  have hRev : ∀ b ∈ cls.reverse, isColon b = false := fun b hb => (hClass b (by simpa using hb)).2
  unfold className
  rw [hTake]
  simp only [List.reverse_append, List.reverse_cons, List.append_assoc]
  obtain ⟨b, tail, hCons⟩ := List.exists_cons_of_ne_nil (l := cls.reverse) (by simpa using hNonempty)
  have hDrop (more : List U8) : (cls.reverse ++ more).dropWhile isColon = cls.reverse ++ more := by
    have hb : isColon b = false := hRev b (by simp [hCons])
    simp [hCons, hb]
  rw [hDrop, List.takeWhile_append_of_pos (fun c hc => by simp [hRev c hc])]
  simp [isColon]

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
  | .Other => .unknown

/-- The class of a failure without a recorded type name is Pekko's, by name, for every kind and
every value, and there is none exactly when Pekko's class is not known. -/
theorem of_failure_refines (kind : SupervisionFailureKind) (payload : CausePayload) :
    CauseClass.of_failure kind payload
      ⦃ cls => match cls, failureClass (originOf kind) (valueOf payload) with
        | some c, some text => CauseClass.name c ⦃ word => word.val.map (·.val) = codes text ⦄
        | none, none => True
        | _, _ => False ⦄ := by
  cases kind <;> cases payload <;>
    simp only [CauseClass.of_failure, CauseClass.name, originOf, valueOf, failureClass,
      raisedByPekko, classOfValue, Option.or, WP.spec_ok] <;> decide +kernel

/-- The extracted decision is `leavesOut` for every recorded type name, with none as well, every
failure kind, and every value, and it never fails. -/
theorem leaves_out_refines (typeName : Option (Slice U8)) (kind : SupervisionFailureKind)
    (payload : CausePayload) :
    StackTraceDecision.leaves_out typeName kind payload
      ⦃ b => b = leavesOut (typeName.map (·.val)) (originOf kind) (valueOf payload) ⦄ := by
  cases typeName with
  | some recorded => exact is_no_stack_trace_refines recorded
  | none =>
    cases kind <;> cases payload <;>
      simp only [StackTraceDecision.leaves_out, CauseClass.of_failure, CauseClass.is_no_stack_trace,
        bind_ok, WP.spec_ok] <;> decide

/-- The name of a class, read as a recorded type name, decides as the class itself does. -/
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

end LogStackTrace.Proofs
