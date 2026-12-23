-- SPDX-License-Identifier: Apache-2.0
import CiSpeed.Funs

/-!
# The CI speed watch (#2269)

The statements translate `tools/xtask/specs/ci_speed.qnt`: `ranksApart` and `judge` for the
comparison, `lookAt`, `ackNotice`, `closeNotice` and `replaceBaseline` for the watch, and its
invariants `oneOpenNotice`, `onlyPeopleReplaceTheBaseline`, `unsentNoticeStays`,
`sentAfterTwoVerdicts`, `otherVerdictEndsTheStreak` and `eachMetricReportedOnce`.

Outline: `judge_spec` unfolds the comparison once. `looked_eq`, `acked_eq`, `closed_eq` and
`rebaselined_eq` refine the transitions to the functions of the section "The transitions", and the
later theorems reason about those functions only.
-/

namespace CiSpeed
open Aeneas Aeneas.Std Result ci_speed_domain
open comparison.verdict comparison.reading comparison.evidence comparison.median_rise
open watch.action watch.event watch.metric watch.notice watch.open_notice watch.reported
open watch.streak watch.track watch.watch_state

/-! ## The comparison -/

/-- The Mann-Whitney test of two sides with 30 runs at `z ≥ 2.33`, for a doubled pair count. -/
def RanksApart (doubled : Nat) : Prop :=
  900 < doubled ∧ 543 * 900 * 61 ≤ 300 * (doubled - 900) * (doubled - 900)

theorem pairs_eq : comparison.pair_count.PairCount.PAIRS ⦃ n => n.val = 900 ⦄ := by
  unfold comparison.pair_count.PairCount.PAIRS
  simp only [comparison.sample_count.SampleCount.FULL]
  step*

/-- The rank test never overflows, whatever the count is. -/
theorem is_significant_spec (doubled : U16) :
    comparison.pair_count.PairCount.is_significant doubled ⦃ b =>
      b = true ↔ RanksApart doubled.val ⦄ := by
  unfold comparison.pair_count.PairCount.is_significant RanksApart
  step with pairs_eq as ⟨n, hn⟩
  split
  · simp only [WP.spec_ok]
    constructor
    · intro h; cases h
    · intro h; scalar_tac
  · have hle : doubled.val ≤ 65535 := by scalar_tac
    step as ⟨excess, hexcess⟩
    step as ⟨wide, hwide⟩
    have hw : wide.val = doubled.val - 900 := by scalar_tac
    have hb : wide.val ≤ 65535 := by scalar_tac
    step as ⟨a, ha⟩
    have hsq : a.val * wide.val ≤ 300 * 65535 * 65535 := by
      rw [ha]; exact Nat.mul_le_mul (Nat.mul_le_mul_left _ hb) hb
    step as ⟨b, hb'⟩
    simp only [comparison.sample_count.SampleCount.FULL]
    step*
    simp only [decide_eq_true_eq]
    have hlt : 900 < doubled.val := by scalar_tac
    have hsq' : b.val = 300 * (doubled.val - 900) * (doubled.val - 900) := by
      rw [hb', ha, hw]
    rw [← hsq']
    constructor
    · intro h; exact ⟨hlt, by scalar_tac⟩
    · intro h; have := h.2; scalar_tac

/-- Both sides have all 30 runs. -/
def BothFull (e : Evidence) : Prop := e.baseline.val = 30 ∧ e.latest.val = 30

/-- The median rose by the limit and the rank test puts the latest runs above the baseline. -/
def IsSlower (e : Evidence) : Prop :=
  e.median_rise = .AtLeastLimit ∧ RanksApart e.slower_pairs.val

theorem is_full_eq (runs : U8) :
    comparison.sample_count.SampleCount.is_full runs = ok (decide (runs.val = 30)) := by
  unfold comparison.sample_count.SampleCount.is_full
  simp only [comparison.sample_count.SampleCount.FULL]
  congr 1
  exact decide_eq_decide.mpr ⟨fun h => by scalar_tac, fun h => by scalar_tac⟩

/-- Records that could not be read are never judged. -/
theorem judge_unreadable : comparison.judge .Unreadable = ok .Unreadable := rfl

/-- The whole decision table, with no overflow for any evidence. -/
theorem judge_spec (e : Evidence) :
    comparison.judge (.Read e) ⦃ v =>
      (v = .Insufficient ∧ ¬ BothFull e) ∨
      (v = .Slower ∧ BothFull e ∧ IsSlower e) ∨
      (v = .WithinMargin ∧ BothFull e ∧ ¬ IsSlower e ∧ RanksApart e.within_pairs.val) ∨
      (v = .Inconclusive ∧ BothFull e ∧ ¬ IsSlower e ∧ ¬ RanksApart e.within_pairs.val) ⦄ := by
  unfold comparison.judge
  simp only [is_full_eq, bind_ok, decide_eq_true_eq]
  split
  · rename_i hbase
    split
    · rename_i hlatest
      have hfull : BothFull e := ⟨hbase, hlatest⟩
      cases hrise : e.median_rise with
      | AtLeastLimit =>
        simp only [comparison.median_rise.MedianRise.reaches_limit, bind_ok, ↓reduceIte]
        step with is_significant_spec as ⟨slower, hslower⟩
        split
        · rename_i h
          simp only [WP.spec_ok]
          exact Or.inr (Or.inl ⟨trivial, hfull, hrise, hslower.mp h⟩)
        · rename_i h
          have hnot : ¬ IsSlower e := fun hs => h (hslower.mpr hs.2)
          step with is_significant_spec as ⟨within, hwithin⟩
          split
          · rename_i hw
            simp only [WP.spec_ok]
            exact Or.inr (Or.inr (Or.inl ⟨trivial, hfull, hnot, hwithin.mp hw⟩))
          · rename_i hw
            simp only [WP.spec_ok]
            exact Or.inr (Or.inr (Or.inr ⟨trivial, hfull, hnot, fun hr => hw (hwithin.mpr hr)⟩))
      | BelowLimit =>
        have hnot : ¬ IsSlower e := fun hs => by rw [IsSlower, hrise] at hs; cases hs.1
        simp only [comparison.median_rise.MedianRise.reaches_limit, bind_ok, Bool.false_eq_true,
          ↓reduceIte]
        step with is_significant_spec as ⟨within, hwithin⟩
        split
        · rename_i hw
          simp only [WP.spec_ok]
          exact Or.inr (Or.inr (Or.inl ⟨trivial, hfull, hnot, hwithin.mp hw⟩))
        · rename_i hw
          simp only [WP.spec_ok]
          exact Or.inr (Or.inr (Or.inr ⟨trivial, hfull, hnot, fun hr => hw (hwithin.mpr hr)⟩))
    · rename_i h
      simp only [WP.spec_ok]
      exact Or.inl ⟨trivial, fun hf => h hf.2⟩
  · rename_i h
    simp only [WP.spec_ok]
    exact Or.inl ⟨trivial, fun hf => h hf.1⟩

/-- Fewer than 30 runs on either side always give `Insufficient`, and nothing else does. -/
theorem judge_insufficient_iff (e : Evidence) :
    comparison.judge (.Read e) ⦃ v => v = .Insufficient ↔ ¬ BothFull e ⦄ := by
  refine WP.spec_mono (judge_spec e) fun v h => ?_
  rcases h with h | h | h | h <;> simp [h.1, h.2]

/-- `Slower` needs the median rise and the rank test, and the two are enough. -/
theorem judge_slower_iff (e : Evidence) :
    comparison.judge (.Read e) ⦃ v => v = .Slower ↔ BothFull e ∧ IsSlower e ⦄ := by
  refine WP.spec_mono (judge_spec e) fun v h => ?_
  rcases h with h | h | h | h <;> simp [h.1, h.2]

/-- `WithinMargin` needs its own rank test and no `Slower`. -/
theorem judge_within_iff (e : Evidence) :
    comparison.judge (.Read e) ⦃ v =>
      v = .WithinMargin ↔ BothFull e ∧ ¬ IsSlower e ∧ RanksApart e.within_pairs.val ⦄ := by
  refine WP.spec_mono (judge_spec e) fun v h => ?_
  rcases h with h | h | h | h <;> simp [h.1, h.2]

/-- 1216 is the first doubled pair count the rank test accepts. -/
theorem ranks_apart_iff (doubled : Nat) : RanksApart doubled ↔ 1216 ≤ doubled := by
  unfold RanksApart
  constructor
  · intro ⟨h, hsq⟩
    apply Nat.le_of_not_lt
    intro hlt
    have hd : doubled - 900 ≤ 315 := by scalar_tac
    have := Nat.mul_le_mul (Nat.mul_le_mul_left 300 hd) hd
    exact absurd (Nat.le_trans hsq this) (by decide)
  · intro h
    have hd : 316 ≤ doubled - 900 := by scalar_tac
    exact ⟨by scalar_tac, Nat.le_trans (by decide) (Nat.mul_le_mul (Nat.mul_le_mul_left 300 hd) hd)⟩

/-- A side never holds more than 30 runs. -/
theorem sample_count_new_spec (runs : U8) :
    comparison.sample_count.SampleCount.new runs ⦃ count =>
      count = if runs.val ≤ 30 then some runs else none ⦄ := by
  unfold comparison.sample_count.SampleCount.new
  simp only [comparison.sample_count.SampleCount.FULL]
  split <;> simp only [WP.spec_ok] <;> split <;> first | rfl | scalar_tac

/-- A doubled pair count never exceeds the pairs of two full sides. -/
theorem pair_count_new_spec (doubled : U16) :
    comparison.pair_count.PairCount.new doubled ⦃ count =>
      count = if doubled.val ≤ 1800 then some doubled else none ⦄ := by
  unfold comparison.pair_count.PairCount.new comparison.pair_count.PairCount.MAX
  step with pairs_eq as ⟨n, hn⟩
  step as ⟨limit, hlimit⟩
  have : limit.val = 1800 := by rw [hlimit, hn]
  split <;> simp only [WP.spec_ok] <;> split <;> first | rfl | scalar_tac

/-! ## The transitions

These functions are `lookAt`, `ackNotice`, `closeNotice` and `replaceBaseline` of the `.qnt`. -/

/-- The verdict says something about speed. -/
def decisive : Verdict → Bool
  | .Unreadable | .Insufficient => false
  | .Inconclusive | .WithinMargin | .Slower => true

/-- At least 12 runs arrived since the last counted verdict, or none was counted yet. -/
def isNew (t : Track) (total : U32) : Bool :=
  match t.counted_at with
  | none => true
  | some earlier => decide (earlier.val + 12 ≤ total.val)

def isConfirmed : Streak → Bool
  | .Confirmed => true
  | .Clear | .SeenOnce => false

def nextStreak : Streak → Verdict → Streak
  | .Confirmed, _ => .Confirmed
  | .SeenOnce, .Slower => .Confirmed
  | .Clear, .Slower => .SeenOnce
  | _, _ => .Clear

def observed (t : Track) (total : U32) (v : Verdict) : Track :=
  if decisive v && isNew t total then
    { streak := nextStreak t.streak v, counted_at := some total }
  else t

def reminder : Notice → Action
  | .Pending _ => .Resend
  | .None _ | .Sent _ => .Nothing

def reports : Reported → Metric → Bool
  | .MergeQueue, .PullRequest | .PullRequest, .MergeQueue => false
  | _, _ => true

def onlyOf : Metric → Reported
  | .MergeQueue => .MergeQueue
  | .PullRequest => .PullRequest

def succ (n : U32) : U32 := core.num.U32.saturating_add n 1#u32

def report (n : Notice) (m : Metric) : Notice × Action :=
  match n with
  | .None last => (.Pending { id := succ last, metrics := onlyOf m }, .Open)
  | .Pending o | .Sent o =>
    if reports o.metrics m then (n, reminder n)
    else (.Pending { id := o.id, metrics := .Both }, .Append)

def trackOf (s : WatchState) : Metric → Track
  | .MergeQueue => s.mq
  | .PullRequest => s.pr

def withTrack (s : WatchState) (t : Track) : Metric → WatchState
  | .MergeQueue => { s with mq := t }
  | .PullRequest => { s with pr := t }

def confirms (s : WatchState) (m : Metric) (total : U32) (v : Verdict) : Bool :=
  !isConfirmed (trackOf s m).streak && isConfirmed (observed (trackOf s m) total v).streak

def lookAt (s : WatchState) (m : Metric) (total : U32) (v : Verdict) : WatchState × Action :=
  let sent := if confirms s m total v then report s.notice m else (s.notice, reminder s.notice)
  ({ withTrack s (observed (trackOf s m) total v) m with notice := sent.1 }, sent.2)

/-- The number and the metrics are the same. -/
def isSame (a b : OpenNotice) : Bool :=
  decide (a.id = b.id) &&
    match a.metrics, b.metrics with
    | .MergeQueue, .MergeQueue | .PullRequest, .PullRequest | .Both, .Both => true
    | _, _ => false

theorem isSame_iff (a b : OpenNotice) : isSame a b = true ↔ a = b := by
  rcases a with ⟨i, m⟩; rcases b with ⟨j, n⟩
  cases m <;> cases n <;> simp [isSame]

private theorem isSame_eq_false {a b : OpenNotice} (h : a ≠ b) : isSame a b = false :=
  Bool.eq_false_iff.mpr fun hs => h ((isSame_iff a b).mp hs)

def ackNotice (s : WatchState) (sent : OpenNotice) : WatchState :=
  match s.notice with
  | .Pending o => if isSame o sent then { s with notice := .Sent o } else s
  | .None _ | .Sent _ => s

def cleared (t : Track) : Track := { t with streak := .Clear }

def isOpen (n : Notice) (id : U32) : Bool :=
  match n with
  | .None _ => false
  | .Pending o | .Sent o => decide (o.id = id)

def closeNotice (s : WatchState) (id : U32) : WatchState :=
  if isOpen s.notice id then
    { s with mq := cleared s.mq, pr := cleared s.pr, notice := .None id }
  else s

def replaceBaseline (s : WatchState) : WatchState :=
  { s with mq := cleared s.mq, pr := cleared s.pr, baseline := succ s.baseline }

private theorem eq_ok_of_spec {α : Type} {x : Result α} {v : α} (h : x ⦃ r => r = v ⦄) :
    x = ok v := by
  cases x <;> simp_all

theorem is_new_since_eq (total earlier : U32) :
    watch.run_count.RunCount.is_new_since total earlier =
      ok (decide (earlier.val + 12 ≤ total.val)) := by
  apply eq_ok_of_spec
  unfold watch.run_count.RunCount.is_new_since
  simp only [watch.run_count.RunCount.MIN_NEW]
  split
  · step as ⟨added, hadded⟩
    exact decide_eq_decide.mpr ⟨fun h => by scalar_tac, fun h => by scalar_tac⟩
  · simp only [WP.spec_ok]
    exact (decide_eq_false (by scalar_tac)).symm

theorem observe_eq (t : Track) (total : U32) (v : Verdict) :
    watch.track.Track.observe t total v = ok (observed t total v) := by
  rcases t with ⟨streak, _ | earlier⟩
  · cases v <;> cases streak <;>
      simp [watch.track.Track.observe, observed, decisive, isNew, watch.streak.Streak.after,
        nextStreak]
  · by_cases h : earlier.val + 12 ≤ total.val <;> cases v <;> cases streak <;>
      simp [watch.track.Track.observe, observed, decisive, isNew, is_new_since_eq, h,
        watch.streak.Streak.after, nextStreak]

theorem report_eq (n : Notice) (m : Metric) :
    watch.notice.Notice.report n m = ok (report n m) := by
  rcases n with last | ⟨id, metrics⟩ | ⟨id, metrics⟩
  · cases m <;>
      simp [watch.notice.Notice.report, watch.notice_id.NoticeId.next, watch.reported.Reported.only,
        report, onlyOf, succ, lift]
  all_goals
    cases m <;> cases metrics <;>
      simp [watch.notice.Notice.report, watch.reported.Reported.with, watch.notice.Notice.reminder,
        report, reports, reminder]

theorem looked_eq (s : WatchState) (m : Metric) (total : U32) (v : Verdict) :
    watch.step s (.Looked m total v) = ok (lookAt s m total v) := by
  have hconfirms (a b : Track) :
      watch.track.Track.confirms a b = ok (!isConfirmed a.streak && isConfirmed b.streak) := by
    rcases a with ⟨sa, ca⟩; rcases b with ⟨sb, cb⟩
    cases sa <;> cases sb <;>
      simp [watch.track.Track.confirms, watch.streak.Streak.is_confirmed, isConfirmed]
  have hafter (n : Notice) (b : Bool) : watch.notice.Notice.after n m b =
      ok (if b then report n m else (n, reminder n)) := by
    cases b
    · cases n <;> simp [watch.notice.Notice.after, watch.notice.Notice.reminder, reminder]
    · simp [watch.notice.Notice.after, report_eq]
  cases hc : confirms s m total v <;> cases m <;> simp only [confirms, trackOf] at hc <;>
    simp only [watch.step, watch.watch_state.WatchState.look, observe_eq, hconfirms, hafter,
      bind_ok, lookAt, confirms, trackOf, withTrack, hc] <;> rfl

theorem acked_eq (s : WatchState) (sent : OpenNotice) :
    watch.step s (.Acked sent) = ok (ackNotice s sent, .Nothing) := by
  have hsame (a b : OpenNotice) :
      watch.open_notice.OpenNotice.is_same a b = ok (isSame a b) := by
    rcases a with ⟨i, m⟩; rcases b with ⟨j, n⟩
    by_cases h : i = j <;> cases m <;> cases n <;>
      simp [watch.open_notice.OpenNotice.is_same, watch.reported.Reported.is_same, isSame, h]
  rcases s with ⟨mq, pr, last | o | o, baseline⟩
  all_goals
    simp only [watch.step, watch.watch_state.WatchState.acknowledge,
      watch.notice.Notice.acknowledge, ackNotice, hsame, bind_ok]
  cases isSame o sent <;> simp

theorem closed_eq (s : WatchState) (id : U32) :
    watch.step s (.Closed id) = ok (closeNotice s id, .Nothing) := by
  have hopen : watch.notice.Notice.is_open s.notice id = ok (isOpen s.notice id) := by
    cases s.notice <;> rfl
  cases h : isOpen s.notice id <;>
    simp [watch.step, watch.watch_state.WatchState.close, hopen, h, watch.track.Track.clear,
      closeNotice, cleared]

theorem rebaselined_eq (s : WatchState) :
    watch.step s .Rebaselined = ok (replaceBaseline s, .Nothing) := by
  simp [watch.step, watch.watch_state.WatchState.rebaseline, watch.track.Track.clear,
    watch.generation.Generation.next, replaceBaseline, cleared, succ, lift]

/-- Every event gives a next state: no arithmetic of the watch fails. -/
theorem step_total (s : WatchState) (e : Event) : ∃ next, watch.step s e = ok next := by
  cases e with
  | Looked m total v => exact ⟨_, looked_eq s m total v⟩
  | Acked sent => exact ⟨_, acked_eq s sent⟩
  | Closed id => exact ⟨_, closed_eq s id⟩
  | Rebaselined => exact ⟨_, rebaselined_eq s⟩

/-! ## Looking at the records -/

theorem trackOf_lookAt (s : WatchState) (m : Metric) (total : U32) (v : Verdict) :
    trackOf (lookAt s m total v).1 m = observed (trackOf s m) total v := by
  cases m <;> rfl

/-- A look that counts nothing leaves the whole state as it is. -/
theorem lookAt_same (s : WatchState) (m : Metric) (total : U32) (v : Verdict)
    (h : observed (trackOf s m) total v = trackOf s m) : (lookAt s m total v).1 = s := by
  have hc : confirms s m total v = false := by
    unfold confirms; rw [h]; cases isConfirmed (trackOf s m).streak <;> rfl
  unfold lookAt
  rw [h, hc]
  cases m <;> rfl

/-- `Unreadable` and `Insufficient` neither advance nor end a streak. -/
theorem undecided_look_keeps_the_state (s : WatchState) (m : Metric) (total : U32) (v : Verdict)
    (h : v = .Unreadable ∨ v = .Insufficient) :
    watch.step s (.Looked m total v) ⦃ next => next.1 = s ⦄ := by
  rw [looked_eq, WP.spec_ok]
  apply lookAt_same
  rcases h with rfl | rfl <;> rfl

/-- Fewer than 12 new runs, or a total that went down, never change the state. -/
theorem look_without_new_runs_keeps_the_state (s : WatchState) (m : Metric) (total earlier : U32)
    (v : Verdict) (hcounted : (trackOf s m).counted_at = some earlier)
    (hfew : total.val < earlier.val + 12) :
    watch.step s (.Looked m total v) ⦃ next => next.1 = s ⦄ := by
  rw [looked_eq, WP.spec_ok]
  apply lookAt_same
  have hnew : isNew (trackOf s m) total = false := by
    unfold isNew; rw [hcounted]; exact decide_eq_false (Nat.not_le_of_lt hfew)
  simp [observed, hnew]

/-- Looking at the same records again ends in the state the first look reached. -/
theorem repeated_look_keeps_the_state (s : WatchState) (m : Metric) (total : U32) (v : Verdict) :
    (do let next ← watch.step s (.Looked m total v)
        watch.step next.1 (.Looked m total v)) ⦃ again =>
      watch.step s (.Looked m total v) ⦃ once => again.1 = once.1 ⦄ ⦄ := by
  simp only [looked_eq, bind_ok, WP.spec_ok]
  apply lookAt_same
  rw [trackOf_lookAt]
  unfold observed
  by_cases h : (decisive v && isNew (trackOf s m) total) = true
  · have hnew : isNew { streak := nextStreak (trackOf s m).streak v, counted_at := some total }
        total = false := decide_eq_false (by scalar_tac)
    simp [h, hnew]
  · simp [h]

/-- After one `Slower`, any other counted verdict ends the streak and sends no new notice. -/
theorem other_verdict_ends_the_streak (s : WatchState) (m : Metric) (total : U32) (v : Verdict)
    (hv : v = .Inconclusive ∨ v = .WithinMargin) (hnew : isNew (trackOf s m) total = true)
    (hstreak : (trackOf s m).streak ≠ .Confirmed) :
    watch.step s (.Looked m total v) ⦃ next =>
      trackOf next.1 m = { streak := .Clear, counted_at := some total } ∧
      next.1.notice = s.notice ∧ next.2 = reminder s.notice ⦄ := by
  have hobs : observed (trackOf s m) total v = { streak := .Clear, counted_at := some total } := by
    rcases hv with rfl | rfl <;> cases hs : (trackOf s m).streak <;>
      simp_all [observed, decisive, nextStreak]
  have hc : confirms s m total v = false := by simp [confirms, hobs, isConfirmed]
  rw [looked_eq, WP.spec_ok]
  exact ⟨by rw [trackOf_lookAt, hobs], by simp [lookAt, hc], by simp [lookAt, hc]⟩

/-- A confirmed metric stays confirmed whatever is judged, and its verdicts send nothing new. A
counted verdict still moves `counted_at`. -/
theorem confirmed_metric_stays (s : WatchState) (m : Metric) (total : U32) (v : Verdict)
    (hstreak : (trackOf s m).streak = .Confirmed) :
    watch.step s (.Looked m total v) ⦃ next =>
      (trackOf next.1 m).streak = .Confirmed ∧
      (decisive v = true → isNew (trackOf s m) total = true →
        (trackOf next.1 m).counted_at = some total) ∧
      next.1.notice = s.notice ∧ next.2 = reminder s.notice ⦄ := by
  have hc : confirms s m total v = false := by simp [confirms, hstreak, isConfirmed]
  rw [looked_eq, WP.spec_ok]
  refine ⟨?_, fun hd hn => ?_, by simp [lookAt, hc], by simp [lookAt, hc]⟩
  · rw [trackOf_lookAt]; unfold observed; split
    · simp [hstreak, nextStreak]
    · exact hstreak
  · rw [trackOf_lookAt]; simp [observed, hd, hn]

/-! ## The notice -/

/-- A metric becomes confirmed exactly on a counted `Slower` after another one. -/
theorem confirms_iff (s : WatchState) (m : Metric) (total : U32) (v : Verdict) :
    confirms s m total v = true ↔
      v = .Slower ∧ (trackOf s m).streak = .SeenOnce ∧ isNew (trackOf s m) total = true := by
  unfold confirms observed
  cases hs : (trackOf s m).streak <;> cases v <;> cases hn : isNew (trackOf s m) total <;>
    simp [hs, decisive, nextStreak, isConfirmed]

/-- A notice opens exactly when no notice is open and a metric gets its second counted `Slower`. -/
theorem opens_iff (s : WatchState) (e : Event) :
    watch.step s e ⦃ next => next.2 = .Open ↔
      ∃ m total last, e = .Looked m total .Slower ∧ (trackOf s m).streak = .SeenOnce ∧
        isNew (trackOf s m) total = true ∧ s.notice = .None last ⦄ := by
  cases e with
  | Looked m total v =>
    rw [looked_eq, WP.spec_ok]
    have hiff := confirms_iff s m total v
    cases hc : confirms s m total v
    · constructor
      · intro h
        cases hn : s.notice <;> simp [lookAt, hc, hn, reminder] at h
      · rintro ⟨m', total', last, he, hs, hnew, -⟩
        cases he
        rw [hiff.mpr ⟨rfl, hs, hnew⟩] at hc; cases hc
    · obtain ⟨rfl, hs, hnew⟩ := hiff.mp hc
      constructor
      · intro h
        cases hn : s.notice with
        | None last => exact ⟨m, total, last, rfl, hs, hnew, rfl⟩
        | Pending o => cases hr : reports o.metrics m <;> simp [lookAt, hc, hn, report, hr, reminder] at h
        | Sent o => cases hr : reports o.metrics m <;> simp [lookAt, hc, hn, report, hr, reminder] at h
      · rintro ⟨m', total', last, he, -, -, hn⟩
        simp [lookAt, hc, hn, report]
  | Acked sent => rw [acked_eq, WP.spec_ok]; simp
  | Closed id => rw [closed_eq, WP.spec_ok]; simp
  | Rebaselined => rw [rebaselined_eq, WP.spec_ok]; simp

/-- The metrics of the notice that is open, if one is. -/
def openNotice : Notice → Option OpenNotice
  | .None _ => none
  | .Pending o | .Sent o => some o

/-- `Append` adds a metric the open notice did not report. The same notice reports it afterwards. -/
theorem append_adds_a_new_metric (s : WatchState) (e : Event) :
    watch.step s e ⦃ next => next.2 = .Append →
      ∃ m total o, e = .Looked m total .Slower ∧ (trackOf s m).streak = .SeenOnce ∧
        isNew (trackOf s m) total = true ∧ openNotice s.notice = some o ∧
        reports o.metrics m = false ∧ next.1.notice = .Pending { id := o.id, metrics := .Both } ⦄ := by
  cases e with
  | Looked m total v =>
    rw [looked_eq, WP.spec_ok]
    intro h
    cases hc : confirms s m total v
    · cases hn : s.notice <;> simp [lookAt, hc, hn, reminder] at h
    · obtain ⟨rfl, hs, hnew⟩ := (confirms_iff s m total v).mp hc
      cases hn : s.notice with
      | None last => simp [lookAt, hc, hn, report] at h
      | Pending o =>
        cases hr : reports o.metrics m
        · exact ⟨m, total, o, rfl, hs, hnew, rfl, hr, by simp [lookAt, hc, hn, report, hr]⟩
        · simp [lookAt, hc, hn, report, hr, reminder] at h
      | Sent o =>
        cases hr : reports o.metrics m
        · exact ⟨m, total, o, rfl, hs, hnew, rfl, hr, by simp [lookAt, hc, hn, report, hr]⟩
        · simp [lookAt, hc, hn, report, hr, reminder] at h
  | Acked sent => rw [acked_eq, WP.spec_ok]; simp
  | Closed id => rw [closed_eq, WP.spec_ok]; simp
  | Rebaselined => rw [rebaselined_eq, WP.spec_ok]; simp

private theorem report_keeps (n : Notice) (m : Metric) (o : OpenNotice)
    (h : openNotice n = some o) :
    ∃ o', openNotice (report n m).1 = some o' ∧ o'.id = o.id ∧
      ∀ k, reports o.metrics k = true → reports o'.metrics k = true := by
  have hopen : openNotice (report n m).1 =
      some (if reports o.metrics m then o else { id := o.id, metrics := .Both }) := by
    cases n <;> simp only [openNotice, Option.some.injEq, reduceCtorEq] at h
    all_goals
      subst h
      rename_i o
      cases hr : reports o.metrics m <;> simp [report, openNotice, hr]
  refine ⟨_, hopen, ?_⟩
  split
  · exact ⟨rfl, fun _ h => h⟩
  · exact ⟨rfl, fun k _ => by cases k <;> rfl⟩

/-- An open notice keeps its number and its metrics until a person closes it. With
`append_adds_a_new_metric`, each metric is added to one notice at most once. -/
theorem open_notice_stays_until_closed (s : WatchState) (e : Event) (o : OpenNotice)
    (hopen : openNotice s.notice = some o) (hclose : e ≠ .Closed o.id) :
    watch.step s e ⦃ next => ∃ o', openNotice next.1.notice = some o' ∧ o'.id = o.id ∧
      ∀ m, reports o.metrics m = true → reports o'.metrics m = true ⦄ := by
  cases e with
  | Looked m total v =>
    rw [looked_eq, WP.spec_ok]
    cases hc : confirms s m total v
    · exact ⟨o, by simp [lookAt, hc, hopen], rfl, fun _ h => h⟩
    · have hkept := report_keeps s.notice m o hopen
      simp only [lookAt, hc, ↓reduceIte]
      exact hkept
  | Acked sent =>
    rw [acked_eq, WP.spec_ok]
    cases hn : s.notice <;> rw [hn] at hopen <;> simp only [openNotice, Option.some.injEq, reduceCtorEq] at hopen
    · subst hopen
      unfold ackNotice; rw [hn]; dsimp only
      split
      · exact ⟨_, rfl, rfl, fun _ h => h⟩
      · exact ⟨_, by rw [hn]; rfl, rfl, fun _ h => h⟩
    · subst hopen
      exact ⟨_, by unfold ackNotice; rw [hn]; dsimp only; rw [hn]; rfl, rfl, fun _ h => h⟩
  | Closed id =>
    have hid : isOpen s.notice id = false := by
      cases hn : s.notice <;> rw [hn] at hopen <;> simp only [openNotice, Option.some.injEq, reduceCtorEq] at hopen
      all_goals
        subst hopen
        exact decide_eq_false fun h => hclose (by rw [h])
    rw [closed_eq, WP.spec_ok]
    exact ⟨o, by simp [closeNotice, hid, hopen], rfl, fun _ h => h⟩
  | Rebaselined =>
    rw [rebaselined_eq, WP.spec_ok]
    exact ⟨o, hopen, rfl, fun _ h => h⟩

/-- An acknowledgement with another number or other metrics than the unsent notice changes nothing. -/
theorem other_ack_keeps_the_state (s : WatchState) (sent : OpenNotice)
    (h : s.notice ≠ .Pending sent) :
    watch.step s (.Acked sent) ⦃ next => next = (s, .Nothing) ⦄ := by
  rw [acked_eq, WP.spec_ok]
  unfold ackNotice
  cases hn : s.notice with
  | None last => rfl
  | Sent o => rfl
  | Pending o =>
    have hid : isSame o sent = false := isSame_eq_false fun ho => h (by rw [hn, ho])
    simp [hid]

/-- An acknowledgement of what the notice says now marks it sent. -/
theorem own_ack_marks_the_notice_sent (s : WatchState) (o : OpenNotice)
    (h : s.notice = .Pending o) :
    watch.step s (.Acked o) ⦃ next => next.1 = { s with notice := .Sent o } ⦄ := by
  rw [acked_eq, WP.spec_ok]
  simp [ackNotice, h, (isSame_iff o o).mpr rfl]

/-- An unsent notice stays unsent until it is closed or what it says now is acknowledged, and every
look sends it again. -/
theorem unsent_notice_stays (s : WatchState) (e : Event) (o : OpenNotice)
    (hpending : s.notice = .Pending o) (hack : e ≠ .Acked o) (hclose : e ≠ .Closed o.id) :
    watch.step s e ⦃ next => (∃ metrics, next.1.notice = .Pending { id := o.id, metrics }) ∧
      (∀ m total v, e = .Looked m total v → next.2 = .Resend ∨ next.2 = .Append) ⦄ := by
  cases e with
  | Looked m total v =>
    rw [looked_eq, WP.spec_ok]
    cases hc : confirms s m total v <;> cases hr : reports o.metrics m <;>
      simp [lookAt, hc, hpending, report, hr, reminder] <;> exact ⟨o.metrics, rfl⟩
  | Acked sent =>
    have hid : isSame o sent = false := isSame_eq_false fun h => hack (by rw [h])
    rw [acked_eq, WP.spec_ok]
    exact ⟨⟨o.metrics, by simp [ackNotice, hpending, hid]⟩, by simp⟩
  | Closed id =>
    have hid : o.id ≠ id := fun h => hclose (by rw [h])
    rw [closed_eq, WP.spec_ok]
    exact ⟨⟨o.metrics, by simp [closeNotice, isOpen, hpending, hid]⟩, by simp⟩
  | Rebaselined =>
    rw [rebaselined_eq, WP.spec_ok]
    exact ⟨⟨o.metrics, hpending⟩, by simp⟩

private theorem full_notice_stays (s : WatchState) (e : Event) (id : U32)
    (hpending : s.notice = .Pending { id, metrics := .Both })
    (hack : e ≠ .Acked { id, metrics := .Both }) (hclose : e ≠ .Closed id) :
    watch.step s e ⦃ next => next.1.notice = s.notice ⦄ := by
  have hall (m : Metric) : reports .Both m = true := by cases m <;> rfl
  cases e with
  | Looked m total v =>
    rw [looked_eq, WP.spec_ok]
    cases hc : confirms s m total v <;> simp [lookAt, hc, hpending, report, hall]
  | Acked sent =>
    have hid : isSame { id, metrics := .Both } sent = false :=
      isSame_eq_false fun h => hack (by rw [h])
    rw [acked_eq, WP.spec_ok]
    simp [ackNotice, hpending, hid]
  | Closed closed =>
    have hid : id ≠ closed := fun h => hclose (by rw [h])
    rw [closed_eq, WP.spec_ok]
    simp [closeNotice, isOpen, hpending, hid]
  | Rebaselined => rw [rebaselined_eq, WP.spec_ok]; rfl

/-- Closing the open notice starts both metrics over and keeps the counted runs and the baseline. -/
theorem close_starts_over (s : WatchState) (o : OpenNotice) (hopen : openNotice s.notice = some o) :
    watch.step s (.Closed o.id) ⦃ next =>
      next.1 = { mq := cleared s.mq, pr := cleared s.pr, notice := .None o.id,
                 baseline := s.baseline } ⦄ := by
  have hid : isOpen s.notice o.id = true := by
    cases hn : s.notice <;> rw [hn] at hopen <;> simp only [openNotice, Option.some.injEq, reduceCtorEq] at hopen
    all_goals subst hopen; exact decide_eq_true rfl
  rw [closed_eq, WP.spec_ok]
  simp [closeNotice, hid]

/-- Only `Rebaselined` changes the baseline. -/
theorem baseline_changes_only_when_replaced (s : WatchState) (e : Event) (h : e ≠ .Rebaselined) :
    watch.step s e ⦃ next => next.1.baseline = s.baseline ⦄ := by
  cases e with
  | Looked m total v => rw [looked_eq, WP.spec_ok]; cases m <;> rfl
  | Acked sent =>
    rw [acked_eq, WP.spec_ok]; unfold ackNotice; split
    · split <;> rfl
    all_goals rfl
  | Closed id => rw [closed_eq, WP.spec_ok]; unfold closeNotice; split <;> rfl
  | Rebaselined => exact absurd rfl h

/-! ## Whole histories -/

/-- The states the watch reaches from `origin`, with the events since then, the latest first. -/
inductive Reaches (origin : WatchState) : List Event → WatchState → Prop
  | start : Reaches origin [] origin
  | next {past s e s' a} :
    Reaches origin past s → watch.step s e = ok (s', a) → Reaches origin (e :: past) s'

/-- A streak of one rests on a `Slower` in the history, at the total it was counted. -/
theorem seen_once_rests_on_slower {past : List Event} {s : WatchState}
    (h : Reaches watch.watch_state.WatchState.NEW past s)
    (m : Metric) (hs : (trackOf s m).streak = .SeenOnce) :
    ∃ first, (trackOf s m).counted_at = some first ∧ .Looked m first .Slower ∈ past := by
  induction h with
  | start =>
    cases m <;> simp [trackOf, watch.watch_state.WatchState.NEW, watch.track.Track.NEW] at hs
  | @next past s e s' a _ hstep ih =>
    have keep (ht : trackOf s' m = trackOf s m) :
        ∃ first, (trackOf s' m).counted_at = some first ∧ .Looked m first .Slower ∈ e :: past := by
      rw [ht] at hs ⊢
      obtain ⟨first, hc, hin⟩ := ih hs
      exact ⟨first, hc, List.mem_cons_of_mem _ hin⟩
    cases e with
    | Looked m' total v =>
      rw [looked_eq] at hstep
      have hs' : s' = (lookAt s m' total v).1 := congrArg Prod.fst (Result.ok_injective hstep).symm
      subst hs'
      by_cases hm : m' = m
      · subst hm
        rw [trackOf_lookAt] at hs ⊢
        unfold observed at hs ⊢
        split at hs
        · rename_i hcount
          rw [ite_eq_left hcount]
          refine ⟨total, rfl, ?_⟩
          have hv : v = .Slower := by
            cases hstr : (trackOf s m').streak <;> cases v <;> simp [hstr, nextStreak] at hs
            rfl
          rw [hv]; exact List.mem_cons_self
        · rename_i hcount
          rw [ite_eq_right hcount]
          obtain ⟨first, hc, hin⟩ := ih hs
          exact ⟨first, hc, List.mem_cons_of_mem _ hin⟩
      · apply keep
        cases m' <;> cases m <;> first | rfl | exact absurd rfl hm
    | Acked sent =>
      rw [acked_eq] at hstep
      obtain ⟨rfl, -⟩ := Prod.mk.inj (Result.ok_injective hstep)
      apply keep
      unfold ackNotice; split
      · split <;> cases m <;> rfl
      all_goals rfl
    | Closed id =>
      rw [closed_eq] at hstep
      obtain ⟨rfl, -⟩ := Prod.mk.inj (Result.ok_injective hstep)
      by_cases hid : isOpen s.notice id = true
      · exfalso
        unfold closeNotice at hs; rw [ite_eq_left hid] at hs
        cases m <;> simp [trackOf, cleared] at hs
      · apply keep
        unfold closeNotice; rw [ite_eq_right hid]
    | Rebaselined =>
      rw [rebaselined_eq] at hstep
      obtain ⟨rfl, -⟩ := Prod.mk.inj (Result.ok_injective hstep)
      exfalso
      cases m <;> simp [trackOf, replaceBaseline, cleared] at hs

/-- A new notice, or one more metric in the open one, is sent only after two `Slower` verdicts of the
metric that are at least 12 runs apart. -/
theorem notice_needs_two_slower_verdicts {past : List Event} {s s' : WatchState} {e : Event}
    {a : Action} (h : Reaches watch.watch_state.WatchState.NEW past s) (ha : a = .Open ∨ a = .Append)
    (hsent : watch.step s e = ok (s', a)) :
    ∃ m first second, .Looked m first .Slower ∈ past ∧ e = .Looked m second .Slower ∧
      first.val + 12 ≤ second.val := by
  have hsecond : ∃ m second, e = .Looked m second .Slower ∧ (trackOf s m).streak = .SeenOnce ∧
      isNew (trackOf s m) second = true := by
    rcases ha with rfl | rfl
    · have hopen := opens_iff s e
      rw [hsent, WP.spec_ok] at hopen
      obtain ⟨m, second, _, he, hs, hnew, -⟩ := hopen.mp rfl
      exact ⟨m, second, he, hs, hnew⟩
    · have happend := append_adds_a_new_metric s e
      rw [hsent, WP.spec_ok] at happend
      obtain ⟨m, second, _, he, hs, hnew, -⟩ := happend rfl
      exact ⟨m, second, he, hs, hnew⟩
  obtain ⟨m, second, he, hs, hnew⟩ := hsecond
  obtain ⟨first, hc, hin⟩ := seen_once_rests_on_slower h m hs
  refine ⟨m, first, second, hin, he, ?_⟩
  unfold isNew at hnew
  rw [hc] at hnew
  exact of_decide_eq_true hnew

/-- After a metric was added, the notice stays unsent through any events until an acknowledgement
that lists both metrics arrives or a person closes it. -/
theorem appended_notice_waits_for_its_own_ack {s s' t : WatchState} {e : Event}
    {later : List Event} (happend : watch.step s e = ok (s', .Append)) (h : Reaches s' later t) :
    ∃ id, s'.notice = .Pending { id, metrics := .Both } ∧
      (.Acked { id, metrics := .Both } ∉ later → .Closed id ∉ later →
        t.notice = .Pending { id, metrics := .Both }) := by
  have hadded := append_adds_a_new_metric s e
  rw [happend, WP.spec_ok] at hadded
  obtain ⟨_, _, o, -, -, -, -, -, hn⟩ := hadded rfl
  refine ⟨o.id, hn, ?_⟩
  induction h with
  | start => exact fun _ _ => hn
  | @next _ u ev _ _ _ hstep ih =>
    intro hack hclose
    have hbefore := ih (fun hin => hack (List.mem_cons_of_mem _ hin))
      (fun hin => hclose (List.mem_cons_of_mem _ hin))
    have hkept := full_notice_stays u ev _ hbefore
      (fun he => hack (by rw [he]; exact List.mem_cons_self))
      (fun he => hclose (by rw [he]; exact List.mem_cons_self))
    rw [hstep, WP.spec_ok] at hkept
    exact hkept.trans hbefore

end CiSpeed
