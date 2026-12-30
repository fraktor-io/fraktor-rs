import DnsResolution.Generated
import DnsResolution.Spec
/-
Proofs about the extracted decisions of `fraktor-actor-domain` for the resolution of one name.

Source: `crates/actor/kernel/specs/interface/dns_resolution_contract.qnt`, the helpers `afterAnswer`,
`afterFailure` and `afterReply` and the invariants `isWithinPlan`, `isUndecided` and
`emptyOnlyForLastName`. Every theorem holds for every number of dots, `ndots`, search domains and servers,
negative `ndots` included, and for places outside of the plan.

Outline: each step is split into its cases, and the places are compared as natural numbers.
-/

namespace DnsResolution.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_domain DnsResolution.Spec
open dns.resolution.search_plan dns.resolution.search_candidate dns.resolution.resolution_cursor
open dns.resolution.resolution_state dns.resolution.question_reply dns.resolution.attempt_replies
open dns.resolution.attempt_verdict

/-- The name of the contract that a candidate stands for. -/
def nameOf : SearchCandidate → Name
  | .Given => .given
  | .WithSearchDomain place => .withDomain place.val

/-- The progress of the contract that a state stands for. -/
def progressOf : ResolutionState → Progress
  | .Resolving cursor => .asking cursor.candidate.val cursor.server.val
  | .Resolved => .resolved
  | .Failed => .failed

/-- The reply of the contract that a reply stands for. -/
def replyOf : QuestionReply → Reply
  | .NotAsked => .notAsked
  | .Pending => .pending
  | .Answered => .answered
  | .Failed => .failed

/-- The name at a place of the plan for these settings. -/
def planned (dots : Usize) (ndots : I32) (domains index : Usize) : Result (Option SearchCandidate) := do
  let plan ← SearchPlan.new dots ndots domains
  SearchPlan.candidate plan index

/-- The plan has the domains it was made for, and puts the given name first as `:357` says. -/
theorem new_spec (dots : Usize) (ndots : I32) (domains : Usize) :
    SearchPlan.new dots ndots domains
      ⦃ plan => plan.search_domains = domains ∧
        (plan.given_first = true ↔ (dots.val : Int) ≥ ndots.val) ⦄ := by
  unfold SearchPlan.new
  split
  · rename_i h
    simp only [WP.spec_ok, true_and, true_iff]
    scalar_tac
  · rename_i h
    simp only [lift, bind_ok, WP.spec_ok, true_and, decide_eq_true_eq]
    have hPos : 0 < ndots.val := by scalar_tac
    have hCast : ((IScalar.hcast .Usize ndots : Usize).val : Int) = ndots.val := by
      rw [IScalar.hcast_val_eq]
      have hMax : ndots.val < 2 ^ 31 := by scalar_tac
      have hBits : (2 : Int) ^ 31 ≤ 2 ^ UScalarTy.Usize.numBits := by
        rcases System.Platform.numBits_eq with h | h <;> simp [UScalarTy.numBits, h]
      rw [Int.emod_eq_of_lt (by scalar_tac) (Int.lt_of_lt_of_le hMax hBits)]
      scalar_tac
    rw [← hCast]
    scalar_tac

/-- `namesToResolve`: every place has the name that Pekko's list has there, and no other place has one. -/
theorem search_candidates_total_and_ordered (dots : Usize) (ndots : I32) (domains index : Usize) :
    planned dots ndots domains index
      ⦃ found => found.map nameOf = (names dots.val ndots.val domains.val)[index.val]? ⦄ := by
  unfold planned
  apply WP.spec_bind (new_spec dots ndots domains)
  rintro plan ⟨hDomains, hFirst⟩
  unfold SearchPlan.candidate names
  by_cases hGiven : (dots.val : Int) ≥ ndots.val
  · simp only [hFirst.mpr hGiven, hGiven, ↓reduceIte]
    split
    · rename_i h
      simp [WP.spec_ok, nameOf, h]
    · rename_i h
      obtain ⟨place, hPlace⟩ : ∃ place, index.val = place + 1 := ⟨index.val - 1, by scalar_tac⟩
      split
      · rename_i hIn
        apply WP.spec_bind (Usize.sub_spec (by scalar_tac))
        intro before hBefore
        have hEq : before.val = place := by scalar_tac
        have hLt : place < domains.val := by scalar_tac
        simp [WP.spec_ok, nameOf, hPlace, hEq, List.getElem?_range hLt]
      · rename_i hOut
        have hGe : domains.val ≤ place := by scalar_tac
        simp [WP.spec_ok, hPlace, hGe]
  · have hLast : ¬plan.given_first = true := fun h => hGiven (hFirst.mp h)
    simp only [hLast, hGiven, Bool.false_eq_true, ↓reduceIte]
    split
    · rename_i h
      have hLt : index.val < domains.val := by scalar_tac
      simp [WP.spec_ok, nameOf, List.getElem?_append_left, hLt]
    · split
      · rename_i h
        have hEq : index.val = domains.val := by scalar_tac
        simp [WP.spec_ok, nameOf, hEq]
      · have hGt : domains.val < index.val := by scalar_tac
        have hNone : ((List.range domains.val).map Name.withDomain ++ [Name.given])[index.val]? = none := by
          apply List.getElem?_eq_none
          simpa using hGt
        simp [WP.spec_ok, hNone]

/-- The plan always has a name, so the first attempt has one to ask for (`:408-420`). -/
theorem names_length (dots : Nat) (ndots : Int) (domains : Nat) :
    (names dots ndots domains).length = domains + 1 := by
  unfold names
  split <;> simp

/-- Without a server the resolution fails at once (`:125-126`, `:343-347`). With one, it starts with the
first name on the first server (`:369`). -/
theorem start_refines (plan : SearchPlan) (servers : Usize) :
    ResolutionState.start plan servers
      ⦃ state => match state with
        | .Resolving cursor => cursor.plan = plan ∧ cursor.last_server.val + 1 = servers.val ∧
            cursor.candidate.val = 0 ∧ cursor.server.val = 0
        | .Resolved => False
        | .Failed => servers.val = 0 ⦄ := by
  unfold ResolutionState.start
  split
  · rename_i h
    simp [WP.spec_ok, h]
  · apply WP.spec_bind (Usize.sub_spec (by scalar_tac))
    intro last hLast
    simp only [ResolutionCursor.first, bind_ok, WP.spec_ok]
    simp
    scalar_tac

/-- `afterAnswer`: the step of an answer is the one of the contract. -/
theorem after_answer_refines (cursor : ResolutionCursor) (isEmpty : Bool) :
    ResolutionState.after_answer (.Resolving cursor) isEmpty
      ⦃ next => progressOf next =
        afterAnswer (cursor.plan.search_domains.val + 1) isEmpty (progressOf (.Resolving cursor)) ⦄ := by
  unfold ResolutionState.after_answer ResolutionCursor.after_answer SearchPlan.has_name_after
  cases isEmpty
  · simp [WP.spec_ok, progressOf, afterAnswer]
  · simp only [↓reduceIte, bind_ok, decide_eq_true_eq]
    split
    · rename_i h
      apply WP.spec_bind (Usize.add_spec (by scalar_tac))
      intro after hAfter
      have hLt : cursor.candidate.val < cursor.plan.search_domains.val := by scalar_tac
      simp [WP.spec_ok, progressOf, afterAnswer, hLt, hAfter]
    · rename_i h
      have hGe : ¬cursor.candidate.val < cursor.plan.search_domains.val := by scalar_tac
      simp [WP.spec_ok, progressOf, afterAnswer, hGe]

/-- An empty answer with a name left changes the name and nothing else: neither the server nor the
servers that are left (`:384`). -/
theorem empty_answer_advances_only_candidate (cursor : ResolutionCursor)
    (hLeft : cursor.candidate.val + 1 < cursor.plan.search_domains.val + 1) :
    ResolutionState.after_answer (.Resolving cursor) true
      ⦃ next => ∃ place : Usize, place.val = cursor.candidate.val + 1 ∧
        next = .Resolving { cursor with candidate := place } ⦄ := by
  unfold ResolutionState.after_answer ResolutionCursor.after_answer SearchPlan.has_name_after
  have hLt : cursor.candidate < cursor.plan.search_domains := by scalar_tac
  simp only [hLt, bind_ok, decide_true, ↓reduceIte]
  apply WP.spec_bind (Usize.add_spec (by scalar_tac))
  intro after hAfter
  simp only [WP.spec_ok]
  exact ⟨after, by scalar_tac, rfl⟩

/-- `afterFailure`: a failure goes to the next server with the first name, or ends the resolution. -/
theorem failed_attempt_advances_server (cursor : ResolutionCursor) :
    ResolutionState.after_failure (.Resolving cursor)
      ⦃ next => progressOf next =
          afterFailure (cursor.last_server.val + 1) (progressOf (.Resolving cursor)) ∧
        ∀ later, next = .Resolving later →
          later.plan = cursor.plan ∧ later.last_server = cursor.last_server ⦄ := by
  unfold ResolutionState.after_failure ResolutionCursor.after_failure
  dsimp only
  split
  · rename_i h
    apply WP.spec_bind (Usize.add_spec (by scalar_tac))
    intro after hAfter
    have hLt : cursor.server.val < cursor.last_server.val := by scalar_tac
    simp only [WP.spec_ok, progressOf, afterFailure]
    refine ⟨?_, ?_⟩
    · simp [hLt, hAfter]
    · rintro later hLater
      cases hLater
      exact ⟨rfl, rfl⟩
  · rename_i h
    have hGe : ¬cursor.server.val < cursor.last_server.val := by scalar_tac
    simp [WP.spec_ok, progressOf, afterFailure, hGe]

/-- `toldOnlyAtTheEnd`: no reply changes a resolution that has ended (`:423-426`, `:337-340`). -/
theorem resolution_terminal_is_final (state : ResolutionState) (isEmpty : Bool)
    (hEnded : state = .Resolved ∨ state = .Failed) :
    ResolutionState.after_answer state isEmpty = ok state ∧
      ResolutionState.after_failure state = ok state := by
  rcases hEnded with h | h <;> subst h <;> exact ⟨rfl, rfl⟩

/-- The verdict on two replies. -/
def judged (first second : QuestionReply) : Result AttemptVerdict := do
  let replies ← AttemptReplies.new first second
  AttemptReplies.verdict replies

/-- `afterReply`: the attempt fails, hasAnswers or waits exactly when `flatMap` does, and a failure names the
question that Pekko's failure comes from. -/
theorem verdict_refines (first second : QuestionReply) :
    judged first second
      ⦃ verdict => (verdict = .Answered ↔ hasAnswers (replyOf first) (replyOf second)) ∧
        (verdict = .FirstFailed ∨ verdict = .SecondFailed ↔ fails (replyOf first) (replyOf second)) ∧
        (verdict = .FirstFailed ↔ replyOf first = .failed) ⦄ := by
  cases first <;> cases second <;>
    simp [judged, AttemptReplies.new, AttemptReplies.verdict, WP.spec_ok, hasAnswers, fails, isSettled, replyOf]

open dns.resolution.answer_cache dns.resolution.question_kind

/-- `asking` (`:437-446`), including either or both disabled families. -/
theorem address_questions (ipv4 ipv6 : Bool) :
    QuestionKind.addresses ipv4 ipv6
      ⦃ pair => (pair.1 = some .Ipv4 ↔ ipv4 = true) ∧ (pair.2 = some .Ipv6 ↔ ipv6 = true) ∧
        (pair.1 = none ↔ ipv4 = false) ∧ (pair.2 = none ↔ ipv6 = false) ⦄ := by
  cases ipv4 <;> cases ipv6 <;> simp [QuestionKind.addresses, WP.spec_ok]

/-- `keeps` and `afterAnswer` (`:138-143`). Only an empty answer with Never skips the write. -/
theorem cache_selection (empty negativeNever : Bool) :
    AnswerCache.for_answer empty negativeNever
      ⦃ choice => (choice = .Positive ↔ empty = false) ∧
        (choice = .Negative ↔ empty = true ∧ negativeNever = false) ∧
        (choice = .Skip ↔ empty = true ∧ negativeNever = true) ⦄ := by
  cases empty <;> cases negativeNever <;> simp [AnswerCache.for_answer, WP.spec_ok]

end DnsResolution.Proofs
