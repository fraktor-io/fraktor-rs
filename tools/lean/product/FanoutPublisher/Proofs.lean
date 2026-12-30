/-
The decisions of a publisher with several subscribers over every input, for the definitions
`moreWanted`, `served` and `completedIfDone` and the invariants `theStageWantsWhatIsMissing` and
`theBufferHasRoomForWhatIsWanted` of
crates/stream/kernel/specs/interface/fanout_publisher_sink_contract.qnt.
Line numbers refer to stream/src/main/scala/org/apache/pekko/stream/impl/SubscriberManagement.scala
of Apache Pekko v2.0.0. The demand of one subscriber is proven in StreamDomain/Proofs.lean.
-/
import FanoutPublisher.Funs

namespace FanoutPublisher.Proofs

open Aeneas Aeneas.Std Result
open fraktor_stream_domain.fanout_publisher.reader_step
open fraktor_stream_domain.fanout_publisher.upstream_demand

/-- `Int.MaxValue`. -/
def intMax : Int := 2147483647

/-- SubscriberManagement.scala:179-180, over the integers. -/
def desired (highest room pending : Int) : Int := min intMax (min highest room - pending)

/-- SubscriberManagement.scala:133-157. What a subscriber gets that still wants `requested` elements while
the buffer has `count` for it. `ended` is `eos ne NotReached`. -/
def dispatchStep (requested count : Nat) (ended : Bool) : ReaderStep :=
  if requested = 0 then (if ended && count == 0 then .Finish else .Wait)
  else if 0 < count then .Dispatch
  else if ended then .Finish
  else .Wait

/-- SubscriberManagement.scala:133-157. A demand below zero counts as none. -/
theorem step_follows_the_dispatch_loop (demand : I64) (unread : Usize) (completed : Bool) :
    ReaderStep.of demand unread completed =
      ok (dispatchStep demand.val.toNat unread.val completed) := by
  unfold ReaderStep.of dispatchStep
  by_cases hu : unread = 0#usize
  · subst hu
    cases completed <;> simp
  · have hn : unread.val ≠ 0 := by scalar_tac
    have hp : 0 < unread.val := by scalar_tac
    by_cases hd : demand > 0#i64
    · have : ¬ demand.val.toNat = 0 := by scalar_tac
      simp only [hu, hd, this, hp, ↓reduceIte]
    · have : demand.val.toNat = 0 := by scalar_tac
      simp [hu, hd, this, hn]

theorem difference (a b : U32) (h : b.val ≤ a.val) : ∃ c, a - b = ok c ∧ c.val = a.val - b.val := by
  have spec : a - b ⦃ c => c.val = a.val - b.val ⦄ := by
    step as ⟨ c, hc ⟩
    scalar_tac
  cases d : a - b <;> simp_all

theorem total (a b : U32) (h : a.val + b.val ≤ U32.max) : ∃ c, a + b = ok c ∧ c.val = a.val + b.val := by
  have spec : a + b ⦃ c => c.val = a.val + b.val ⦄ := by
    step as ⟨ c, hc ⟩
    exact hc
  cases d : a + b <;> simp_all

/-- SubscriberManagement.scala:172-187. A request adds what is desired when that is more than nothing, for
every demand and every room, and it never overflows. -/
theorem request_adds_what_is_desired (s : UpstreamDemand) (highest : I64) (room : U32) :
    ∃ s', UpstreamDemand.after_request s highest room = ok s' ∧
      (s'.pending.val : Int) =
        s.pending.val + max 0 (desired highest.val room.val s.pending.val) := by
  have wanted : ∃ w : U32,
      (if highest ≤ 0#i64 then ok 0#u32
        else do
          let i ← lift (UScalar.hcast .I64 room)
          if highest < i then ok (IScalar.hcast .U32 highest) else ok room) = ok w ∧
      (w.val : Int) = max 0 (min highest.val room.val) := by
    by_cases h0 : highest ≤ 0#i64
    · exact ⟨0#u32, by simp [h0], by scalar_tac⟩
    · have cast : (UScalar.hcast .I64 room).val = (room.val : Int) := by
        have h := UScalar.hcast_inBounds_spec .I64 room (by scalar_tac)
        simp only [lift, WP.spec_ok] at h
        exact h
      generalize UScalar.hcast .I64 room = limit at cast ⊢
      by_cases hr : highest.val < room.val
      · have hlt : highest.val < limit.val := by scalar_tac
        have back : ((IScalar.hcast .U32 highest).val : Int) = highest.val := by
          have h := IScalar.hcast_inBounds_spec .U32 highest (by scalar_tac)
          simp only [lift, WP.spec_ok] at h
          exact h
        refine ⟨IScalar.hcast .U32 highest, ?_, by scalar_tac⟩
        simp [h0, lift, hlt]
      · have hge : ¬ highest.val < limit.val := by scalar_tac
        refine ⟨room, ?_, by scalar_tac⟩
        simp [h0, lift, hge]
  obtain ⟨w, hw, hv⟩ := wanted
  unfold UpstreamDemand.after_request UpstreamDemand.MAX_REQUEST
  rw [hw]
  by_cases hle : w.val ≤ s.pending.val
  · refine ⟨s, by simp [hle], ?_⟩
    simp only [desired, intMax]
    scalar_tac
  · obtain ⟨m, hm, hmv⟩ := difference w s.pending (Nat.le_of_not_le hle)
    by_cases hcap : 2147483647 < m.val
    · obtain ⟨t, ht, htv⟩ := total s.pending 2147483647#u32 (by scalar_tac)
      refine ⟨⟨t⟩, by simp [hle, hm, hcap, ht], ?_⟩
      simp only [desired, intMax]
      scalar_tac
    · obtain ⟨t, ht, htv⟩ := total s.pending m (by scalar_tac)
      refine ⟨⟨t⟩, by simp [hle, hm, hcap, ht], ?_⟩
      simp only [desired, intMax]
      scalar_tac

/-- SubscriberManagement.scala:207 and FanoutPublisherBridgeStage.scala:141-144. An element counts as one
less, and one that nobody requested is refused. -/
theorem element_was_requested (s : UpstreamDemand) :
    (s.pending.val = 0 → UpstreamDemand.after_element s = ok none) ∧
    (0 < s.pending.val →
      ∃ s', UpstreamDemand.after_element s = ok (some s') ∧ s'.pending.val + 1 = s.pending.val) := by
  unfold UpstreamDemand.after_element
  constructor
  · intro h
    have : s.pending = 0#u32 := by scalar_tac
    simp [this]
  · intro h
    have hne : ¬ s.pending = 0#u32 := by scalar_tac
    obtain ⟨p, hp, hv⟩ := difference s.pending 1#u32 (by scalar_tac)
    exact ⟨⟨p⟩, by simp [hne, hp], by scalar_tac⟩

/-- FanoutPublisherBridgeStage.scala:166-167. The stage pulls exactly while an element is missing. -/
theorem pulls_iff_an_element_is_missing (s : UpstreamDemand) :
    UpstreamDemand.is_pending s = ok (decide (0 < s.pending.val)) := by
  simp [UpstreamDemand.is_pending]

/-- The demands that a stage can reach whose buffer has `room` free places
(SubscriberManagement.scala:172-218). -/
inductive Reaches : UpstreamDemand → Nat → Prop
  | new {s room} (h : UpstreamDemand.new = ok s) : Reaches s room
  | request {s s' highest} {room : U32} (r : Reaches s room.val)
      (h : UpstreamDemand.after_request s highest room = ok s') : Reaches s' room.val
  | element {s s' room} (r : Reaches s room)
      (h : UpstreamDemand.after_element s = ok (some s')) : Reaches s' (room - 1)
  | read {s room} (r : Reaches s room) : Reaches s (room + 1)

/-- SubscriberManagement.scala:180,208. The buffer has a place for every element that is on its way. -/
theorem every_requested_element_has_a_place {s : UpstreamDemand} {room : Nat} (r : Reaches s room) :
    s.pending.val ≤ room := by
  induction r with
  | new h =>
    simp only [UpstreamDemand.new, ok.injEq] at h
    subst h
    simp
  | @request s s' highest room _ h ih =>
    obtain ⟨t, ht, hv⟩ := request_adds_what_is_desired s highest room
    rw [ht] at h
    simp only [ok.injEq] at h
    subst h
    simp only [desired, intMax] at hv
    scalar_tac
  | @element s s' room _ h ih =>
    by_cases hz : s.pending.val = 0
    · rw [(element_was_requested s).1 hz] at h
      simp at h
    · obtain ⟨t, ht, hv⟩ := (element_was_requested s).2 (Nat.pos_of_ne_zero hz)
      rw [ht] at h
      simp only [ok.injEq, Option.some.injEq] at h
      subst h
      scalar_tac
  | read _ ih => exact Nat.le_succ_of_le ih

/-- SubscriberManagement.scala:208. An element that arrives never overflows the buffer. -/
theorem an_element_never_overflows {s s' : UpstreamDemand} {room : Nat} (r : Reaches s room)
    (h : UpstreamDemand.after_element s = ok (some s')) : 0 < room := by
  have bound := every_requested_element_has_a_place r
  by_cases hz : s.pending.val = 0
  · rw [(element_was_requested s).1 hz] at h
    simp at h
  · scalar_tac

end FanoutPublisher.Proofs
