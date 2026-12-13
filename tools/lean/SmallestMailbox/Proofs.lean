import HeavyQueueGuard
/-
Proofs about the score and the scan step of a smallest-mailbox router
(`crates/fraktor-actor-kernel-domain/src/routing/mailbox_depth.rs`,
`crates/fraktor-actor-kernel-domain/src/routing/routee_mailbox_load.rs` and
`crates/fraktor-actor-kernel-domain/src/routing/smallest_mailbox_scan.rs`, #2671), against the
Spec translated from `crates/fraktor-actor/specs/smallest_mailbox_routing.qnt`:

| `smallest_mailbox_routing.qnt`           | theorem             |
|------------------------------------------|---------------------|
| `score(l, deep)`                         | `score_refines`     |
| a closed mailbox reads closed (#2671)    | `load_closed`       |
| the :74 choice after the scan            | `settle_spec`       |
| a stopped routee scores 0 (#2671)        | `closed_scores_zero`|
| the body of the fold in `scan`           | `offer_refines`     |
| `{ pick: -1, score: Big, hit: false }`   | `new_refines`       |

`loadOf` is what the kernel's `mailbox_load` reads of a model routee in one pass.
-/
import RestartHistory.Funs
import SmallestMailbox.Spec


namespace SmallestMailbox.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_kernel_domain
open SmallestMailbox.Spec

private theorem i64_max_val : core.num.I64.MAX.val = 9223372036854775807 := by decide

/-! ## The scores of the Rust code -/

/-- The score of a `MailboxDepth`. -/
def depthScore : routing.mailbox_depth.MailboxDepth → Int
  | .Empty => 0
  | .Uncounted => big - 3
  | .Counted c => if 0 < c.val ∧ c.val < big - 3 then c.val else big - 3

/-- The score of a `RouteeMailboxLoad`. -/
def loadScore : routing.routee_mailbox_load.RouteeMailboxLoad → Int
  | .Closed => 0
  | .Suspended => big - 1
  | .Open p d => (if p then 1 else 0) + depthScore d

theorem depth_score_bounds (d : routing.mailbox_depth.MailboxDepth) :
    0 ≤ depthScore d ∧ depthScore d ≤ big - 3 := by
  cases d with
  | Empty => norm_num [depthScore, big]
  | Uncounted => norm_num [depthScore, big]
  | Counted c =>
    simp only [depthScore]
    split_ifs with h
    · exact ⟨le_of_lt h.1, le_of_lt h.2⟩
    · norm_num [big]

theorem load_score_nonneg (x : routing.routee_mailbox_load.RouteeMailboxLoad) :
    0 ≤ loadScore x := by
  cases x with
  | Closed => simp [loadScore]
  | Suspended => norm_num [loadScore, big]
  | Open p d =>
    have := (depth_score_bounds d).1
    simp only [loadScore]
    split_ifs <;> linarith

@[step]
theorem uncounted_score_spec :
    routing.mailbox_depth.UNCOUNTED_SCORE ⦃ r => r.val = big - 3 ⦄ := by
  unfold routing.mailbox_depth.UNCOUNTED_SCORE
  have hm := i64_max_val
  step as ⟨r, hr⟩
  unfold big
  scalar_tac

@[step]
theorem suspended_score_spec :
    routing.routee_mailbox_load.SUSPENDED_SCORE ⦃ r => r.val = big - 1 ⦄ := by
  unfold routing.routee_mailbox_load.SUSPENDED_SCORE
  have hm := i64_max_val
  step as ⟨r, hr⟩
  unfold big
  scalar_tac

/- Informal: an empty mailbox adds 0 and an uncounted one `big - 3`; a count adds itself when it is
positive and below `big - 3`, and `big - 3` otherwise. -/
theorem depth_score_spec (d : routing.mailbox_depth.MailboxDepth) :
    d.score ⦃ r => r.val = depthScore d ⦄ := by
  cases d with
  | Empty => simp [routing.mailbox_depth.MailboxDepth.score, depthScore, WP.spec_ok]
  | Uncounted =>
    simp only [routing.mailbox_depth.MailboxDepth.score, depthScore]
    exact uncounted_score_spec
  | Counted c =>
    simp only [routing.mailbox_depth.MailboxDepth.score, depthScore]
    split
    · rename_i hpos
      step as ⟨i, hi⟩
      split
      · rename_i hlt
        simp only [WP.spec_ok]
        rw [if_pos ⟨by scalar_tac, by rw [← hi]; scalar_tac⟩]
      · rename_i hge
        simp only [WP.spec_ok]
        rw [if_neg (fun h => hge (by rw [← hi] at h; scalar_tac))]
        exact hi
    · rename_i hle
      apply WP.spec_mono uncounted_score_spec
      intro r hr
      rw [hr, if_neg (fun h => hle (by scalar_tac))]

/- Informal: a closed mailbox scores 0 and a suspended one `big - 1`; an open one adds 1 for a
message in process to its depth, which stays below `big - 3`, so the sum does not overflow. -/
theorem load_score_spec (x : routing.routee_mailbox_load.RouteeMailboxLoad) :
    x.score ⦃ r => r.val = loadScore x ⦄ := by
  cases x with
  | Closed => simp [routing.routee_mailbox_load.RouteeMailboxLoad.score, loadScore, WP.spec_ok]
  | Suspended =>
    simp only [routing.routee_mailbox_load.RouteeMailboxLoad.score, loadScore]
    exact suspended_score_spec
  | Open p d =>
    have hb := depth_score_bounds d
    unfold big at hb
    simp only [routing.routee_mailbox_load.RouteeMailboxLoad.score, loadScore]
    cases p <;> simp only [Bool.false_eq_true, ↓reduceIte, bind_tc_ok] <;>
      step with depth_score_spec as ⟨i, hi⟩ <;> step as ⟨r, hr⟩ <;> scalar_tac

/-- #2671: a stopped routee's mailbox reads as Pekko's empty dead-letter mailbox and scores 0,
whatever the closed mailbox still holds or its suspend count. -/
theorem closed_scores_zero :
    routing.routee_mailbox_load.RouteeMailboxLoad.Closed.score ⦃ r => r.val = 0 ⦄ := by
  simp [routing.routee_mailbox_load.RouteeMailboxLoad.score, WP.spec_ok]

/-! ## The kernel's reading of a model routee -/

/-- What `MailboxReading::load` returns, in Lean. -/
def readLoad (r : routing.mailbox_reading.MailboxReading) (deep : Bool) (count : Std.I64) :
    routing.routee_mailbox_load.RouteeMailboxLoad :=
  if r.closed then .Closed
  else if r.suspended then .Suspended
  else .Open r.processing (if r.has_messages then (if deep then .Counted count else .Uncounted) else .Empty)

theorem load_spec (r : routing.mailbox_reading.MailboxReading) (deep : Bool) (count : Std.I64) :
    r.load deep count ⦃ x => x = readLoad r deep count ⦄ := by
  unfold routing.mailbox_reading.MailboxReading.load readLoad
  split_ifs <;> simp [WP.spec_ok]

/-- #2671: a closed mailbox reads as closed whatever its suspend count, as the dead-letter mailbox
of a stopped Pekko actor is closed and not suspended. -/
theorem load_closed (r : routing.mailbox_reading.MailboxReading) (deep : Bool) (count : Std.I64)
    (h : r.closed = true) :
    r.load deep count ⦃ x => x = .Closed ⦄ := by
  apply WP.spec_mono (load_spec r deep count)
  intro x hx
  rw [hx]
  simp [readLoad, h]

/-- The scan counts the messages only in its second pass, of an open, not suspended mailbox that
holds messages. -/
theorem counts_messages_spec (r : routing.mailbox_reading.MailboxReading) (deep : Bool) :
    r.counts_messages deep ⦃ b =>
      b = (deep && !r.closed && !r.suspended && r.has_messages) ⦄ := by
  unfold routing.mailbox_reading.MailboxReading.counts_messages
  cases deep <;> cases hc : r.closed <;> cases hs : r.suspended <;> simp [WP.spec_ok, hc, hs]

/-- What the kernel reads of a model routee: its two flags, whether it processes a message, and
whether it holds messages. -/
def readingOf (l : Load) : routing.mailbox_reading.MailboxReading :=
  { closed := l.closed, suspended := l.suspended, processing := l.processing,
    has_messages := decide (l.queued ≠ 0) }

/- Informal: case on the flags. A closed routee reads closed and scores 0 in both; a suspended one
scores `big - 1`; an open one's count is its queue, positive and below `big - 3` when the queue is
not empty. -/
theorem load_of_score (l : Load) (deep : Bool) (count : Std.I64) (hc : count.val = l.queued)
    (hq : (l.queued : Int) < big - 3) :
    loadScore (readLoad (readingOf l) deep count) = score l deep := by
  rcases l with ⟨c, su, p, q⟩
  simp only at hc hq
  cases c
  · cases su
    · by_cases hz : q = 0
      · subst hz
        simp [readLoad, readingOf, loadScore, score, depthScore]
      · have hpos : (0 : Int) < q := by exact_mod_cast Nat.pos_of_ne_zero hz
        have hpos' : 0 < q := Nat.pos_of_ne_zero hz
        cases deep <;> simp [readLoad, readingOf, loadScore, score, depthScore, hz, hc, hpos, hpos', hq]
    · simp [readLoad, readingOf, loadScore, score]
  · simp [readLoad, readingOf, loadScore, score]

/-- The Rust score of what the kernel reads of a model routee is the model's `score(l, deep)`. -/
theorem score_refines (l : Load) (deep : Bool) (count : Std.I64) (hc : count.val = l.queued)
    (hq : (l.queued : Int) < big - 3) :
    (readLoad (readingOf l) deep count).score ⦃ r => r.val = score l deep ⦄ := by
  apply WP.spec_mono (load_score_spec (readLoad (readingOf l) deep count))
  intro r hr
  rw [hr, load_of_score l deep count hc hq]

/-! ## The scan step -/

/-- A Rust scan holds the model's pick (-1 for none) and score. -/
def Corr (s : routing.smallest_mailbox_scan.SmallestMailboxScan) (a : Scan) : Prop :=
  s.score.val = a.score ∧ a.pick = (match s.proposal with | none => -1 | some i => (i.val : Int))

/-- The scan before the first routee is the model's start. -/
theorem new_refines :
    routing.smallest_mailbox_scan.SmallestMailboxScan.new ⦃ s => Corr s start ⦄ := by
  simp only [routing.smallest_mailbox_scan.SmallestMailboxScan.new, WP.spec_ok, Corr, start]
  exact ⟨by rw [i64_max_val]; rfl, trivial⟩

/- Informal: the Rust step replaces the proposal exactly when the score is below the best, and
reports a hit exactly when the score is 0. Without a hit before, the best is positive, so a zero
replaces it, as the model's hit does; a score not below the best keeps it; a lower one replaces it.
-/
theorem offer_refines (self : routing.smallest_mailbox_scan.SmallestMailboxScan) (a : Scan)
    (ha : a.hit = false) (hpos : 0 < a.score) (hc : Corr self a) (index : Std.Usize)
    (x : routing.routee_mailbox_load.RouteeMailboxLoad) :
    routing.smallest_mailbox_scan.SmallestMailboxScan.offer self index x ⦃ r =>
      r.1 = (offer a index.val (loadScore x)).hit ∧ Corr r.2 (offer a index.val (loadScore x)) ⦄ := by
  obtain ⟨hsc, hpk⟩ := hc
  have hnn := load_score_nonneg x
  unfold routing.smallest_mailbox_scan.SmallestMailboxScan.offer
  step with load_score_spec as ⟨s, hs⟩
  unfold offer
  by_cases hz : loadScore x = 0
  · have hs0 : s = 0#i64 := by scalar_tac
    have hpos' : (0 : Int) < self.score.val := by rw [hsc]; exact hpos
    simp [hs0, WP.spec_ok, ha, hz, Corr, hpos']
  · have hs0 : s ≠ 0#i64 := by intro h; apply hz; rw [← hs, h]; rfl
    by_cases hge : loadScore x ≥ a.score
    · have hnlt : ¬ s < self.score := by scalar_tac
      simp [hnlt, hs0, WP.spec_ok, ha, hz, hge, Corr, hsc, hpk]
    · have hlt : s < self.score := by scalar_tac
      simp [hlt, hs0, WP.spec_ok, ha, hz, hge, Corr, hs]

/-! ## The choice after the scan -/

/-- `settle`: no proposal is no routee; a proposal that stopped after the scan falls back to any
routee (`SmallestMailbox.scala:74`); otherwise the proposal is the choice. -/
theorem settle_spec (self : routing.smallest_mailbox_scan.SmallestMailboxScan)
    (proposal_terminated : Bool) :
    self.settle proposal_terminated ⦃ c =>
      c = (match self.proposal with
        | none => .NoRoutee
        | some i => if proposal_terminated then .AnyRoutee else .Routee i) ⦄ := by
  unfold routing.smallest_mailbox_scan.SmallestMailboxScan.settle
  rcases self.proposal with _ | i
  · simp [WP.spec_ok]
  · cases proposal_terminated <;> simp [WP.spec_ok]

/-- A proposal that has not stopped is the choice. -/
theorem settle_keeps_live_proposal (self : routing.smallest_mailbox_scan.SmallestMailboxScan)
    (i : Std.Usize) (h : self.proposal = some i) :
    self.settle false ⦃ c => c = .Routee i ⦄ := by
  apply WP.spec_mono (settle_spec self false)
  intro c hc
  simp [hc, h]

end SmallestMailbox.Proofs
