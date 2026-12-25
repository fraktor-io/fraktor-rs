-- SPDX-License-Identifier: Apache-2.0
import MergeLine.Funs

open Aeneas Aeneas.Std Result
namespace merge_line_domain

open check_rollup merge_state_status mergeable_state mode pull_decision pull_facts queue_removal
open review_gate_verdict review_status snapshot_evidence stage unread_pull_action

/-- `evidence_is_complete` is total and always returns `ok b`. -/
theorem evidence_is_complete_ok (evidence : SnapshotEvidence) :
    ∃ b : Bool, evidence_is_complete evidence = ok b := by
  unfold evidence_is_complete
  repeat (first | exact ⟨_, rfl⟩ | split)

/-- Exact characterization of when `evidence_is_complete` returns `ok true`. -/
theorem evidence_is_complete_iff (evidence : SnapshotEvidence) :
    evidence_is_complete evidence = ok true ↔
      evidence.readable = true ∧
      evidence.head_matches_list = true ∧
      evidence.head_matches_commit = true ∧
      evidence.head_stable_across_pages = true ∧
      evidence.checks_received = evidence.checks_total ∧
      evidence.checks_has_next_page = false ∧
      evidence.checks_ids_unique = true ∧
      evidence.threads_received = evidence.threads_total ∧
      evidence.threads_has_next_page = false ∧
      evidence.threads_ids_unique = true ∧
      evidence.threads_confirmed = true ∧
      evidence.labels_complete = true := by
  unfold evidence_is_complete
  constructor
  · intro h
    split at h; swap; · simp at h
    split at h; swap; · simp at h
    split at h; swap; · simp at h
    split at h; swap; · simp at h
    split at h; swap; · simp at h
    split at h; · simp at h
    split at h; swap; · simp at h
    split at h; swap; · simp at h
    split at h; · simp at h
    split at h; swap; · simp at h
    split at h; swap; · simp at h
    simp only [ok.injEq] at h
    refine ⟨?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, ?_, h⟩ <;> simp_all
  · rintro ⟨h1, h2, h3, h4, h5, h6, h7, h8, h9, h10, h11, h12⟩
    simp [h1, h2, h3, h4, h5, h6, h7, h8, h9, h10, h11, h12]

/-- Whenever `evidence_is_complete` does not return `ok true`, it returns `ok false`. -/
theorem evidence_is_complete_false_of_not (evidence : SnapshotEvidence)
    (h : evidence_is_complete evidence ≠ ok true) :
    evidence_is_complete evidence = ok false := by
  rcases evidence_is_complete_ok evidence with ⟨b, hb⟩
  cases b with
  | true => exact False.elim (h hb)
  | false => exact hb

/-- `owner_must_act` is total and always returns `ok b`. -/
theorem owner_must_act_ok
    (checks : CheckRollup) (unresolved : U32) (mergeable : MergeableState) (hold : Bool) :
    ∃ b : Bool, owner_must_act checks unresolved mergeable hold = ok b := by
  unfold owner_must_act
  cases checks <;> cases mergeable <;> by_cases hu : unresolved > 0#u32 <;>
    simp only [bind_ok, Bool.false_eq_true, ↓reduceIte, hu] <;>
    exact ⟨_, rfl⟩

/-- `is_ejected` is total and always returns `ok b`. -/
theorem is_ejected_ok (s : Stage) (ejected_head : Bool) :
    ∃ b : Bool, is_ejected s ejected_head = ok b := by
  unfold is_ejected
  cases s <;> simp only [bind_ok, Bool.false_eq_true, ↓reduceIte] <;> exact ⟨_, rfl⟩

/-- `is_skipped` is total and always returns `ok b`. -/
theorem is_skipped_ok
    (s : Stage) (checks : CheckRollup) (unresolved : U32)
    (mergeable : MergeableState) (hold ejected_head : Bool) :
    ∃ b : Bool, is_skipped s checks unresolved mergeable hold ejected_head = ok b := by
  unfold is_skipped
  rcases owner_must_act_ok checks unresolved mergeable hold with ⟨b1, hb1⟩
  rcases is_ejected_ok s ejected_head with ⟨b2, hb2⟩
  cases b1 <;> simp only [hb1, hb2, bind_ok, Bool.false_eq_true, ↓reduceIte] <;> exact ⟨_, rfl⟩

/-- `is_green` is total and always returns `ok b`. -/
theorem is_green_ok
    (s : Stage) (checks : CheckRollup) (unresolved : U32)
    (mergeable : MergeableState) (hold ejected_head in_queue : Bool) :
    ∃ b : Bool, is_green s checks unresolved mergeable hold ejected_head in_queue = ok b := by
  unfold is_green
  rcases is_skipped_ok s checks unresolved mergeable hold ejected_head with ⟨b1, hb1⟩
  cases b1 <;> cases checks <;> simp only [hb1, bind_ok, Bool.false_eq_true, ↓reduceIte] <;>
    exact ⟨_, rfl⟩

/-- `is_ready` is total and always returns `ok b`. -/
theorem is_ready_ok
    (s : Stage) (contains_main : Bool) (mergeable : MergeableState) (merge_state : MergeStateStatus) :
    ∃ b : Bool, is_ready s contains_main mergeable merge_state = ok b := by
  unfold is_ready
  cases s <;> cases contains_main <;> cases mergeable <;> cases merge_state <;>
    simp only [bind_ok, Bool.false_eq_true, ↓reduceIte, MergeStateStatus.is_ready] <;>
    exact ⟨_, rfl⟩

/-- `decide_pull` is total and never panics. -/
theorem decide_pull_ok (evidence : SnapshotEvidence) (facts : PullFacts) :
    ∃ pd : PullDecision, decide_pull evidence facts = ok pd := by
  unfold decide_pull
  rcases evidence_is_complete_ok evidence with ⟨ev, hev⟩
  cases ev with
  | false =>
    simp [hev, PullDecision.none]
  | true =>
    cases facts with
    | mk s checks unresolved mergeable merge_state hold contains_main auto_merge in_queue
        any_in_queue ejected_head ejected_label conflict_noted review_waiting =>
      rcases is_green_ok s checks unresolved mergeable hold ejected_head in_queue with ⟨g, hg⟩
      rcases is_ready_ok s contains_main mergeable merge_state with ⟨r, hr⟩
      cases s with
      | Serial =>
        cases any_in_queue with
        | true =>
          simp [hev, PullDecision.none]
        | false =>
          cases g <;> cases r <;> cases review_waiting <;>
            simp [hev, hg, hr]
      | Parallel =>
        cases g <;> cases r <;> cases review_waiting <;> cases ejected_head <;> cases mergeable <;>
          simp [hev, hg, hr]

/-- Fail-closed: incomplete evidence always produces `PullDecision.none` with every action false. -/
theorem incomplete_evidence_decide_none
    (evidence : SnapshotEvidence) (facts : PullFacts)
    (h : evidence_is_complete evidence = ok false) :
    decide_pull evidence facts = ok {
      eligible := false,
      should_arm := false,
      should_update_branch := false,
      should_label_ejected := false,
      should_unlabel_ejected := false,
      should_comment_conflict := false
    } := by
  unfold decide_pull
  rw [h]
  simp only [bind_ok, Bool.false_eq_true, ↓reduceIte, PullDecision.none]

/-- Fail-closed: incomplete evidence never authorizes enqueueing a PR. -/
theorem incomplete_evidence_never_authorizes_enqueue
    (m : Mode) (evidence : SnapshotEvidence) (facts : PullFacts) (revalidated : Bool)
    (h : evidence_is_complete evidence = ok false) :
    authorize_enqueue m evidence facts revalidated = ok false := by
  unfold authorize_enqueue
  cases m <;> cases revalidated <;>
    simp only [bind_ok, Bool.false_eq_true, ↓reduceIte, incomplete_evidence_decide_none evidence facts h]

/-- Fail-closed: incomplete evidence never authorizes any GitHub write mutation. -/
theorem incomplete_evidence_never_authorizes_write
    (m : Mode) (evidence : SnapshotEvidence) (requested revalidated : Bool)
    (h : evidence_is_complete evidence = ok false) :
    authorize_write m evidence requested revalidated = ok false := by
  unfold authorize_write
  cases m <;> simp only [bind_ok, Bool.false_eq_true, ↓reduceIte, h]

/-- Shadow mode never authorizes enqueueing or any other GitHub write. -/
theorem shadow_mode_never_authorizes
    (evidence : SnapshotEvidence) (facts : PullFacts) (requested revalidated : Bool) :
    authorize_enqueue .Shadow evidence facts revalidated = ok false ∧
    authorize_write .Shadow evidence requested revalidated = ok false := by
  constructor
  · unfold authorize_enqueue
    simp only [bind_ok, Bool.false_eq_true, ↓reduceIte]
  · unfold authorize_write
    simp only [bind_ok, Bool.false_eq_true, ↓reduceIte]

/-- Unrevalidated heads never authorize enqueueing or any other GitHub write. -/
theorem unrevalidated_head_never_authorizes
    (m : Mode) (evidence : SnapshotEvidence) (facts : PullFacts) (requested : Bool) :
    authorize_enqueue m evidence facts false = ok false ∧
    authorize_write m evidence requested false = ok false := by
  constructor
  · unfold authorize_enqueue
    cases m <;> simp only [bind_ok, Bool.false_eq_true, ↓reduceIte]
  · unfold authorize_write
    rcases evidence_is_complete_ok evidence with ⟨ev, hev⟩
    cases m <;> cases ev <;> cases requested <;>
      simp only [hev, bind_ok, Bool.false_eq_true, ↓reduceIte]

/-- Restricted or unreadable GraphQL / required-checks responses never authorize enqueueing. -/
theorem unreadable_never_authorizes
    (m : Mode) (evidence : SnapshotEvidence) (facts : PullFacts) (revalidated : Bool)
    (h : evidence.readable = false) :
    authorize_enqueue m evidence facts revalidated = ok false := by
  apply incomplete_evidence_never_authorizes_enqueue
  apply evidence_is_complete_false_of_not
  intro hc
  have hspec := (evidence_is_complete_iff evidence).mp hc
  rw [hspec.1] at h
  exact Bool.noConfusion h

/-- Truncated check contexts (e.g. 100 of 108), leftover pages, or duplicate IDs never authorize enqueueing. -/
theorem truncated_checks_never_authorizes
    (m : Mode) (evidence : SnapshotEvidence) (facts : PullFacts) (revalidated : Bool)
    (h : evidence.checks_received ≠ evidence.checks_total ∨
         evidence.checks_has_next_page = true ∨
         evidence.checks_ids_unique = false) :
    authorize_enqueue m evidence facts revalidated = ok false := by
  apply incomplete_evidence_never_authorizes_enqueue
  apply evidence_is_complete_false_of_not
  intro hc
  have hspec := (evidence_is_complete_iff evidence).mp hc
  rcases h with hne | hnext | hdup
  · exact hne hspec.2.2.2.2.1
  · rw [hspec.2.2.2.2.2.1] at hnext
    exact Bool.noConfusion hnext
  · rw [hspec.2.2.2.2.2.2.1] at hdup
    exact Bool.noConfusion hdup

/-- Truncated, unconfirmed, or duplicate review thread pages never authorize enqueueing. -/
theorem truncated_threads_never_authorizes
    (m : Mode) (evidence : SnapshotEvidence) (facts : PullFacts) (revalidated : Bool)
    (h : evidence.threads_received ≠ evidence.threads_total ∨
         evidence.threads_has_next_page = true ∨
         evidence.threads_ids_unique = false ∨
         evidence.threads_confirmed = false) :
    authorize_enqueue m evidence facts revalidated = ok false := by
  apply incomplete_evidence_never_authorizes_enqueue
  apply evidence_is_complete_false_of_not
  intro hc
  have hspec := (evidence_is_complete_iff evidence).mp hc
  rcases h with hne | hnext | hdup | hconf
  · exact hne hspec.2.2.2.2.2.2.2.1
  · rw [hspec.2.2.2.2.2.2.2.2.1] at hnext
    exact Bool.noConfusion hnext
  · rw [hspec.2.2.2.2.2.2.2.2.2.1] at hdup
    exact Bool.noConfusion hdup
  · rw [hspec.2.2.2.2.2.2.2.2.2.2.1] at hconf
    exact Bool.noConfusion hconf

/-- Any head mismatch between listing, commit, pagination pages, or pre-write check never authorizes enqueueing. -/
theorem head_mismatch_never_authorizes
    (m : Mode) (evidence : SnapshotEvidence) (facts : PullFacts) (revalidated : Bool)
    (h : evidence.head_matches_list = false ∨
         evidence.head_matches_commit = false ∨
         evidence.head_stable_across_pages = false ∨
         revalidated = false) :
    authorize_enqueue m evidence facts revalidated = ok false := by
  rcases h with hlist | hcommit | hpage | hreval
  · apply incomplete_evidence_never_authorizes_enqueue
    apply evidence_is_complete_false_of_not
    intro hc
    have hspec := (evidence_is_complete_iff evidence).mp hc
    rw [hspec.2.1] at hlist
    exact Bool.noConfusion hlist
  · apply incomplete_evidence_never_authorizes_enqueue
    apply evidence_is_complete_false_of_not
    intro hc
    have hspec := (evidence_is_complete_iff evidence).mp hc
    rw [hspec.2.2.1] at hcommit
    exact Bool.noConfusion hcommit
  · apply incomplete_evidence_never_authorizes_enqueue
    apply evidence_is_complete_false_of_not
    intro hc
    have hspec := (evidence_is_complete_iff evidence).mp hc
    rw [hspec.2.2.2.1] at hpage
    exact Bool.noConfusion hpage
  · subst hreval
    exact (unrevalidated_head_never_authorizes m evidence facts true).1

/-- Incomplete label connections never authorize enqueueing. -/
theorem incomplete_labels_never_authorizes
    (m : Mode) (evidence : SnapshotEvidence) (facts : PullFacts) (revalidated : Bool)
    (h : evidence.labels_complete = false) :
    authorize_enqueue m evidence facts revalidated = ok false := by
  apply incomplete_evidence_never_authorizes_enqueue
  apply evidence_is_complete_false_of_not
  intro hc
  have hspec := (evidence_is_complete_iff evidence).mp hc
  rw [hspec.2.2.2.2.2.2.2.2.2.2.2] at h
  exact Bool.noConfusion h

/-- Helper: whenever `decide_pull` proves `should_arm = false`, `authorize_enqueue` returns `ok false`. -/
theorem authorize_enqueue_false_of_decide
    (m : Mode) (evidence : SnapshotEvidence) (facts : PullFacts) (revalidated : Bool)
    (h : decide_pull evidence facts ⦃ pd => pd.should_arm = false ⦄) :
    authorize_enqueue m evidence facts revalidated = ok false := by
  unfold authorize_enqueue
  cases m with
  | Shadow => simp only [bind_ok, Bool.false_eq_true, ↓reduceIte]
  | Act =>
    cases revalidated with
    | false => simp only [bind_ok, Bool.false_eq_true, ↓reduceIte]
    | true =>
      simp only [bind_ok, ↓reduceIte]
      rcases decide_pull_ok evidence facts with ⟨pd, hpd⟩
      rw [hpd] at h ⊢
      rw [WP.spec_ok] at h
      simp only [bind_ok, h]

/-- Helper: whenever `is_green` returns `ok false`, `decide_pull` emits `should_arm = false`. -/
theorem decide_pull_not_arm_of_not_green
    (evidence : SnapshotEvidence) (facts : PullFacts)
    (hgreen : is_green facts.stage facts.checks facts.unresolved_threads facts.mergeable
      facts.hold_label facts.ejected_head facts.in_queue = ok false) :
    decide_pull evidence facts ⦃ pd => pd.should_arm = false ⦄ := by
  rcases evidence_is_complete_ok evidence with ⟨ev, hev⟩
  cases ev with
  | false =>
    rw [incomplete_evidence_decide_none evidence facts hev, WP.spec_ok]
  | true =>
    cases facts with
    | mk s checks unresolved mergeable merge_state hold contains_main auto_merge in_queue
        any_in_queue ejected_head ejected_label conflict_noted review_waiting =>
      dsimp only at hgreen
      unfold decide_pull
      cases s with
      | Serial =>
        cases any_in_queue <;>
          simp [hev, hgreen, PullDecision.none, WP.spec_ok]
      | Parallel =>
        cases ejected_head <;> cases mergeable <;>
          simp [hev, hgreen, WP.spec_ok]

/-- Helper: whenever `is_ready` returns `ok false`, `decide_pull` emits `should_arm = false`. -/
theorem decide_pull_not_arm_of_not_ready
    (evidence : SnapshotEvidence) (facts : PullFacts)
    (hready : is_ready facts.stage facts.contains_main facts.mergeable facts.merge_state = ok false) :
    decide_pull evidence facts ⦃ pd => pd.should_arm = false ⦄ := by
  rcases evidence_is_complete_ok evidence with ⟨ev, hev⟩
  cases ev with
  | false =>
    rw [incomplete_evidence_decide_none evidence facts hev, WP.spec_ok]
  | true =>
    cases facts with
    | mk s checks unresolved mergeable merge_state hold contains_main auto_merge in_queue
        any_in_queue ejected_head ejected_label conflict_noted review_waiting =>
      dsimp only at hready
      rcases is_green_ok s checks unresolved mergeable hold ejected_head in_queue with ⟨g, hg⟩
      unfold decide_pull
      cases s with
      | Serial =>
        cases any_in_queue <;> cases g <;>
          simp [hev, hg, hready, PullDecision.none, WP.spec_ok]
      | Parallel =>
        cases g <;> cases ejected_head <;> cases mergeable <;>
          simp [hev, hg, hready, WP.spec_ok]

/-- Non-green required checks (`Pending` or `Failure`) never authorize enqueueing. -/
theorem non_green_checks_never_authorizes
    (m : Mode) (evidence : SnapshotEvidence) (facts : PullFacts) (revalidated : Bool)
    (h : facts.checks ≠ .Success) :
    authorize_enqueue m evidence facts revalidated = ok false := by
  apply authorize_enqueue_false_of_decide
  apply decide_pull_not_arm_of_not_green
  cases facts with
  | mk s checks unresolved mergeable merge_state hold contains_main auto_merge in_queue
      any_in_queue ejected_head ejected_label conflict_noted review_waiting =>
    dsimp only at h ⊢
    unfold is_green
    rcases is_skipped_ok s checks unresolved mergeable hold ejected_head with ⟨sk, hsk⟩
    cases sk with
    | true => simp only [hsk, bind_ok, ↓reduceIte]
    | false =>
      cases checks with
      | Success => exact False.elim (h rfl)
      | Pending => simp only [hsk, bind_ok, Bool.false_eq_true, ↓reduceIte]
      | Failure => simp only [hsk, bind_ok, Bool.false_eq_true, ↓reduceIte]

/-- Any unresolved review thread (`unresolved_threads ≠ 0`) never authorizes enqueueing. -/
theorem unresolved_threads_never_authorizes
    (m : Mode) (evidence : SnapshotEvidence) (facts : PullFacts) (revalidated : Bool)
    (h : facts.unresolved_threads ≠ 0#u32) :
    authorize_enqueue m evidence facts revalidated = ok false := by
  apply authorize_enqueue_false_of_decide
  apply decide_pull_not_arm_of_not_green
  cases facts with
  | mk s checks unresolved mergeable merge_state hold contains_main auto_merge in_queue
      any_in_queue ejected_head ejected_label conflict_noted review_waiting =>
    dsimp only at h ⊢
    have hgt : unresolved > 0#u32 := by scalar_tac
    unfold is_green is_skipped owner_must_act
    cases checks <;> simp only [hgt, bind_ok, Bool.false_eq_true, ↓reduceIte]

/-- A conflicting or unknown-mergeable PR never authorizes enqueueing. -/
theorem non_mergeable_never_authorizes
    (m : Mode) (evidence : SnapshotEvidence) (facts : PullFacts) (revalidated : Bool)
    (h : facts.mergeable ≠ .Mergeable) :
    authorize_enqueue m evidence facts revalidated = ok false := by
  apply authorize_enqueue_false_of_decide
  apply decide_pull_not_arm_of_not_ready
  cases facts with
  | mk s checks unresolved mergeable merge_state hold contains_main auto_merge in_queue
      any_in_queue ejected_head ejected_label conflict_noted review_waiting =>
    dsimp only at h ⊢
    unfold is_ready
    cases s <;> cases contains_main <;> cases mergeable with
    | Mergeable => exact False.elim (h rfl)
    | Conflicting => simp only [bind_ok, Bool.false_eq_true, ↓reduceIte]
    | Unknown => simp only [bind_ok, Bool.false_eq_true, ↓reduceIte]

/-- A PR carrying the `merge-hold` label never authorizes enqueueing. -/
theorem hold_label_never_authorizes
    (m : Mode) (evidence : SnapshotEvidence) (facts : PullFacts) (revalidated : Bool)
    (h : facts.hold_label = true) :
    authorize_enqueue m evidence facts revalidated = ok false := by
  apply authorize_enqueue_false_of_decide
  apply decide_pull_not_arm_of_not_green
  cases facts with
  | mk s checks unresolved mergeable merge_state hold contains_main auto_merge in_queue
      any_in_queue ejected_head ejected_label conflict_noted review_waiting =>
    dsimp only at h ⊢
    subst h
    unfold is_green is_skipped owner_must_act
    cases checks <;> cases mergeable <;> by_cases hu : unresolved > 0#u32 <;>
      simp only [hu, bind_ok, Bool.false_eq_true, ↓reduceIte]

/-- An ejected head in Stage 2 never authorizes enqueueing until a new push clears `ejected_head`. -/
theorem ejected_head_stage2_never_authorizes
    (m : Mode) (evidence : SnapshotEvidence) (facts : PullFacts) (revalidated : Bool)
    (hs : facts.stage = .Parallel) (he : facts.ejected_head = true) :
    authorize_enqueue m evidence facts revalidated = ok false := by
  apply authorize_enqueue_false_of_decide
  apply decide_pull_not_arm_of_not_green
  cases facts with
  | mk s checks unresolved mergeable merge_state hold contains_main auto_merge in_queue
      any_in_queue ejected_head ejected_label conflict_noted review_waiting =>
    dsimp only at hs he ⊢
    subst hs
    subst he
    unfold is_green is_skipped is_ejected
    rcases owner_must_act_ok checks unresolved mergeable hold with ⟨b, hb⟩
    cases b <;> simp only [hb, bind_ok, Bool.false_eq_true, ↓reduceIte]

/-- A PR currently waiting on automated review bots never authorizes enqueueing. -/
theorem review_wait_never_authorizes
    (m : Mode) (evidence : SnapshotEvidence) (facts : PullFacts) (revalidated : Bool)
    (h : facts.review_waiting = true) :
    authorize_enqueue m evidence facts revalidated = ok false := by
  apply authorize_enqueue_false_of_decide
  rcases evidence_is_complete_ok evidence with ⟨ev, hev⟩
  cases ev with
  | false =>
    rw [incomplete_evidence_decide_none evidence facts hev, WP.spec_ok]
  | true =>
    cases facts with
    | mk s checks unresolved mergeable merge_state hold contains_main auto_merge in_queue
        any_in_queue ejected_head ejected_label conflict_noted review_waiting =>
      dsimp only at h
      subst h
      rcases is_green_ok s checks unresolved mergeable hold ejected_head in_queue with ⟨g, hg⟩
      rcases is_ready_ok s contains_main mergeable merge_state with ⟨r, hr⟩
      unfold decide_pull
      cases s with
      | Serial =>
        cases any_in_queue <;> cases g <;> cases r <;>
          simp [hev, hg, hr, PullDecision.none, WP.spec_ok]
      | Parallel =>
        cases g <;> cases r <;> cases ejected_head <;> cases mergeable <;>
          simp [hev, hg, hr, WP.spec_ok]

/-- In Stage 1, nothing moves while any PR is held in the merge queue. -/
theorem serial_queue_busy_decide_none
    (evidence : SnapshotEvidence) (facts : PullFacts)
    (hs : facts.stage = .Serial) (hq : facts.any_in_queue = true) :
    decide_pull evidence facts = ok {
      eligible := false,
      should_arm := false,
      should_update_branch := false,
      should_label_ejected := false,
      should_unlabel_ejected := false,
      should_comment_conflict := false
    } := by
  rcases evidence_is_complete_ok evidence with ⟨ev, hev⟩
  cases ev with
  | false => exact incomplete_evidence_decide_none evidence facts hev
  | true =>
    unfold decide_pull
    simp [hev, hs, hq, PullDecision.none]

/-- Idempotence (duplicate events): a PR already carrying auto-merge never arms again. -/
theorem arm_idempotent_when_already_armed
    (m : Mode) (evidence : SnapshotEvidence) (facts : PullFacts) (revalidated : Bool)
    (h : facts.auto_merge = true) :
    decide_pull evidence facts ⦃ pd => pd.should_arm = false ⦄ ∧
    authorize_enqueue m evidence facts revalidated = ok false := by
  have hdec : decide_pull evidence facts ⦃ pd => pd.should_arm = false ⦄ := by
    rcases evidence_is_complete_ok evidence with ⟨ev, hev⟩
    cases ev with
    | false =>
      rw [incomplete_evidence_decide_none evidence facts hev, WP.spec_ok]
    | true =>
      cases facts with
      | mk s checks unresolved mergeable merge_state hold contains_main auto_merge in_queue
          any_in_queue ejected_head ejected_label conflict_noted review_waiting =>
        dsimp only at h
        subst h
        rcases is_green_ok s checks unresolved mergeable hold ejected_head in_queue with ⟨g, hg⟩
        rcases is_ready_ok s contains_main mergeable merge_state with ⟨r, hr⟩
        unfold decide_pull
        cases s with
        | Serial =>
          cases any_in_queue <;> cases g <;> cases r <;> cases review_waiting <;>
            simp [hev, hg, hr, PullDecision.none, WP.spec_ok]
        | Parallel =>
          cases g <;> cases r <;> cases review_waiting <;> cases ejected_head <;> cases mergeable <;>
            simp [hev, hg, hr, WP.spec_ok]
  exact ⟨hdec, authorize_enqueue_false_of_decide m evidence facts revalidated hdec⟩

/-- Idempotence: a PR already in the merge queue never arms again. -/
theorem in_queue_never_authorizes
    (m : Mode) (evidence : SnapshotEvidence) (facts : PullFacts) (revalidated : Bool)
    (h : facts.in_queue = true) :
    authorize_enqueue m evidence facts revalidated = ok false := by
  apply authorize_enqueue_false_of_decide
  apply decide_pull_not_arm_of_not_green
  cases facts with
  | mk s checks unresolved mergeable merge_state hold contains_main auto_merge in_queue
      any_in_queue ejected_head ejected_label conflict_noted review_waiting =>
    dsimp only at h ⊢
    subst h
    unfold is_green
    rcases is_skipped_ok s checks unresolved mergeable hold ejected_head with ⟨sk, hsk⟩
    cases sk <;> cases checks <;> simp [hsk]

/-- Idempotence: once `queue:ejected` is present, `should_label_ejected` is false. -/
theorem label_ejected_idempotent
    (evidence : SnapshotEvidence) (facts : PullFacts)
    (h : facts.ejected_label = true) :
    decide_pull evidence facts ⦃ pd => pd.should_label_ejected = false ⦄ := by
  rcases evidence_is_complete_ok evidence with ⟨ev, hev⟩
  cases ev with
  | false =>
    rw [incomplete_evidence_decide_none evidence facts hev, WP.spec_ok]
  | true =>
    cases facts with
    | mk s checks unresolved mergeable merge_state hold contains_main auto_merge in_queue
        any_in_queue ejected_head ejected_label conflict_noted review_waiting =>
      dsimp only at h
      subst h
      rcases is_green_ok s checks unresolved mergeable hold ejected_head in_queue with ⟨g, hg⟩
      rcases is_ready_ok s contains_main mergeable merge_state with ⟨r, hr⟩
      unfold decide_pull
      cases s with
      | Serial =>
        cases any_in_queue <;> cases g <;> cases r <;> cases review_waiting <;>
          simp [hev, hg, hr, PullDecision.none, WP.spec_ok]
      | Parallel =>
        cases g <;> cases r <;> cases review_waiting <;> cases ejected_head <;> cases mergeable <;>
          simp [hev, hg, hr, WP.spec_ok]

/-- Idempotence: once `queue:ejected` is absent, `should_unlabel_ejected` is false. -/
theorem unlabel_ejected_idempotent
    (evidence : SnapshotEvidence) (facts : PullFacts)
    (h : facts.ejected_label = false) :
    decide_pull evidence facts ⦃ pd => pd.should_unlabel_ejected = false ⦄ := by
  rcases evidence_is_complete_ok evidence with ⟨ev, hev⟩
  cases ev with
  | false =>
    rw [incomplete_evidence_decide_none evidence facts hev, WP.spec_ok]
  | true =>
    cases facts with
    | mk s checks unresolved mergeable merge_state hold contains_main auto_merge in_queue
        any_in_queue ejected_head ejected_label conflict_noted review_waiting =>
      dsimp only at h
      subst h
      rcases is_green_ok s checks unresolved mergeable hold ejected_head in_queue with ⟨g, hg⟩
      rcases is_ready_ok s contains_main mergeable merge_state with ⟨r, hr⟩
      unfold decide_pull
      cases s with
      | Serial =>
        cases any_in_queue <;> cases g <;> cases r <;> cases review_waiting <;>
          simp [hev, hg, hr, PullDecision.none, WP.spec_ok]
      | Parallel =>
        cases g <;> cases r <;> cases review_waiting <;> cases ejected_head <;> cases mergeable <;>
          simp [hev, hg, hr, WP.spec_ok]

/-- Idempotence: once a conflict comment is noted for the current head, `should_comment_conflict` is false. -/
theorem conflict_comment_idempotent
    (evidence : SnapshotEvidence) (facts : PullFacts)
    (h : facts.conflict_noted = true) :
    decide_pull evidence facts ⦃ pd => pd.should_comment_conflict = false ⦄ := by
  rcases evidence_is_complete_ok evidence with ⟨ev, hev⟩
  cases ev with
  | false =>
    rw [incomplete_evidence_decide_none evidence facts hev, WP.spec_ok]
  | true =>
    cases facts with
    | mk s checks unresolved mergeable merge_state hold contains_main auto_merge in_queue
        any_in_queue ejected_head ejected_label conflict_noted review_waiting =>
      dsimp only at h
      subst h
      rcases is_green_ok s checks unresolved mergeable hold ejected_head in_queue with ⟨g, hg⟩
      rcases is_ready_ok s contains_main mergeable merge_state with ⟨r, hr⟩
      unfold decide_pull
      cases s with
      | Serial =>
        cases any_in_queue <;> cases g <;> cases r <;> cases review_waiting <;>
          simp [hev, hg, hr, PullDecision.none, WP.spec_ok]
      | Parallel =>
        cases g <;> cases r <;> cases review_waiting <;> cases ejected_head <;> cases mergeable <;>
          simp [hev, hg, hr, WP.spec_ok]

/-- Without a failure removal in a complete history, no head is ejected. -/
theorem no_removal_never_ejects (first_seen : Option U64) :
    is_head_ejected .None first_seen = ok false := by
  unfold is_head_ejected
  rfl

/-- After a failure removal, only a head first seen strictly later is released. -/
theorem failed_removal_ejects_iff (at1 : U64) (first_seen : Option U64) :
    is_head_ejected (.Failed at1) first_seen = ok false ↔
      ∃ seen, first_seen = some seen ∧ at1.val < seen.val := by
  unfold is_head_ejected is_first_seen_after
  cases first_seen <;> simp

/-- A cut-off history releases only a head first seen after its oldest readable entry. -/
theorem hidden_removal_ejects_iff (before : U64) (first_seen : Option U64) :
    is_head_ejected (.Hidden before) first_seen = ok false ↔
      ∃ seen, first_seen = some seen ∧ before.val < seen.val := by
  unfold is_head_ejected is_first_seen_after
  cases first_seen <;> simp

/-- The removed head was seen no later than its removal, so it stays ejected whatever follows. -/
theorem removed_head_stays_ejected (at1 seen : U64) (h : seen.val ≤ at1.val) :
    is_head_ejected (.Failed at1) (some seen) = ok true := by
  have hle : ¬ (seen > at1) := by scalar_tac
  unfold is_head_ejected is_first_seen_after
  simp [hle]

/-- A failure hidden by the cut-off is no later than `before`, so its head stays ejected too. -/
theorem hidden_removed_head_stays_ejected (before removed seen : U64)
    (hremoved : removed.val ≤ before.val) (hseen : seen.val ≤ removed.val) :
    is_head_ejected (.Hidden before) (some seen) = ok true := by
  have hle : ¬ (seen > before) := by scalar_tac
  unfold is_head_ejected is_first_seen_after
  simp [hle]

/-- A head of unknown age stays ejected after a failure removal. -/
theorem unknown_age_stays_ejected (at1 : U64) :
    is_head_ejected (.Failed at1) none = ok true := by
  unfold is_head_ejected is_first_seen_after
  simp

/-- Review gate grace period: before 15 minutes (900s), an absent CodeRabbit review waits. -/
theorem review_gate_absent_before_grace (elapsed : U64) (h : elapsed.val < 900) :
    evaluate_review_gate elapsed .Absent false = ok (.Wait true false) := by
  unfold evaluate_review_gate coderabbit_is_waiting
  have hlt : elapsed < REVIEW_GRACE_SECS := by unfold REVIEW_GRACE_SECS; scalar_tac
  have hncap : ¬ (elapsed >= REVIEW_CAP_SECS) := by unfold REVIEW_CAP_SECS; scalar_tac
  simp [hlt, hncap]

/-- Review gate grace expiry: at or after 15 minutes (900s) with no running Bugbot, absent CodeRabbit is ready. -/
theorem review_gate_absent_at_grace (elapsed : U64) (h : 900 ≤ elapsed.val) :
    evaluate_review_gate elapsed .Absent false = ok .Ready := by
  unfold evaluate_review_gate coderabbit_is_waiting
  have hnlt : ¬ (elapsed < REVIEW_GRACE_SECS) := by unfold REVIEW_GRACE_SECS; scalar_tac
  simp [hnlt]

/-- Review gate hour cap: at or after 60 minutes (3600s), pending CodeRabbit overrides the wait. -/
theorem review_gate_pending_override_at_cap (elapsed : U64) (bugbot : Bool) (h : 3600 ≤ elapsed.val) :
    evaluate_review_gate elapsed .Pending bugbot = ok (.Override true bugbot) := by
  unfold evaluate_review_gate coderabbit_is_waiting
  have hcap : elapsed >= REVIEW_CAP_SECS := by unfold REVIEW_CAP_SECS; scalar_tac
  simp [hcap]

/-- Review gate pending wait: before 60 minutes (3600s), pending CodeRabbit waits. -/
theorem review_gate_pending_waits_before_cap (elapsed : U64) (bugbot : Bool) (h : elapsed.val < 3600) :
    evaluate_review_gate elapsed .Pending bugbot = ok (.Wait true bugbot) := by
  unfold evaluate_review_gate coderabbit_is_waiting
  have hncap : ¬ (elapsed >= REVIEW_CAP_SECS) := by unfold REVIEW_CAP_SECS; scalar_tac
  simp [hncap]

/-- Review gate ready: succeeded CodeRabbit with no running Bugbot is immediately ready. -/
theorem review_gate_success_ready (elapsed : U64) :
    evaluate_review_gate elapsed .Success false = ok .Ready := by
  unfold evaluate_review_gate coderabbit_is_waiting
  simp

/-- `decide_unread_pull` is total over all stages and queue-listing flags. -/
theorem decide_unread_pull_ok (s : Stage) (listed_in_queue : Bool) :
    ∃ a : UnreadPullAction, decide_unread_pull s listed_in_queue = ok a := by
  unfold decide_unread_pull
  cases s <;> exact ⟨_, rfl⟩

/-- An unreadable PR stops the pass iff the line runs in Stage 1 (`Serial`), where only the first
    PR in the order may move (`tools/xtask/specs/merge_line_unread.qnt:43-50`, `stageOneKeepsTheOrder`). -/
theorem decide_unread_pull_stops_iff_serial (s : Stage) (listed_in_queue : Bool) :
    decide_unread_pull s listed_in_queue = ok .StopPass ↔ s = .Serial := by
  unfold decide_unread_pull
  cases s <;> simp

/-- In Stage 2 (`Parallel`), an unreadable PR is left out instead of stopping the pass and keeps
    its `listed_in_queue` membership intact (`tools/xtask/specs/merge_line_unread.qnt:43-50`, `othersMove`). -/
theorem parallel_unread_leaves_out_preserving_queue (listed_in_queue : Bool) :
    decide_unread_pull .Parallel listed_in_queue = ok (.LeaveOut listed_in_queue) := by
  rfl

/-- Safety (`neverArmsUnread` in `tools/xtask/specs/merge_line_unread.qnt:97`): even in Stage 2
    when `decide_unread_pull` leaves an unreadable PR out so the pass continues, an unreadable
    snapshot never authorizes enqueueing or any other GitHub write mutation. -/
theorem unread_pull_never_authorizes_even_when_pass_continues
    (m : Mode) (evidence : SnapshotEvidence) (facts : PullFacts)
    (requested revalidated listed_in_queue : Bool)
    (h : evidence.readable = false) :
    decide_unread_pull .Parallel listed_in_queue = ok (.LeaveOut listed_in_queue) ∧
    authorize_enqueue m evidence facts revalidated = ok false ∧
    authorize_write m evidence requested revalidated = ok false := by
  have hinc : evidence_is_complete evidence = ok false := by
    apply evidence_is_complete_false_of_not
    intro hc
    have hspec := (evidence_is_complete_iff evidence).mp hc
    rw [hspec.1] at h
    exact Bool.noConfusion h
  exact ⟨rfl,
    incomplete_evidence_never_authorizes_enqueue m evidence facts revalidated hinc,
    incomplete_evidence_never_authorizes_write m evidence requested revalidated hinc⟩

/-- Progress (`othersMove` in `tools/xtask/specs/merge_line_unread.qnt:102-106`): in Stage 2,
    a readable, green, ready, non-queued sibling PR with complete evidence and a revalidated head
    still authorizes enqueueing in `Act` mode regardless of `any_in_queue` (including when an
    unreadable PR left out of the pass was recorded in `queued_outside`) and `contains_main`. -/
theorem parallel_ready_sibling_authorizes_despite_left_out_queued
    (evidence : SnapshotEvidence) (facts : PullFacts)
    (hev : evidence_is_complete evidence = ok true)
    (hstage : facts.stage = .Parallel)
    (hchecks : facts.checks = .Success)
    (hthreads : facts.unresolved_threads = 0#u32)
    (hmergeable : facts.mergeable = .Mergeable)
    (hstate : facts.merge_state.is_ready = ok true)
    (hhold : facts.hold_label = false)
    (hejected : facts.ejected_head = false)
    (hinq : facts.in_queue = false)
    (hauto : facts.auto_merge = false)
    (hrev : facts.review_waiting = false) :
    authorize_enqueue .Act evidence facts true = ok true := by
  cases facts with
  | mk s checks unresolved mergeable merge_state hold contains_main auto_merge in_queue
      any_in_queue ejected_head ejected_label conflict_noted review_waiting =>
    dsimp only at hstage hchecks hthreads hmergeable hstate hhold hejected hinq hauto hrev
    subst hstage; subst hchecks; subst hthreads; subst hmergeable; subst hhold
    subst hejected; subst hinq; subst hauto; subst hrev
    unfold authorize_enqueue decide_pull is_green is_skipped owner_must_act is_ejected is_ready
    cases contains_main <;> simp [hev, hstate]

end merge_line_domain
