/-
Proofs about `crates/actor/domain/src/io/udp/` against `Spec.lean`, which translates
`crates/actor/domain/specs/interface/udp_limits_contract.qnt` (`checked`, `inRange`, `channelsPerSelector`,
`afterDatagram` and `carriedBytes`). The replay checks the invariants of the contract.

Every theorem holds for every input of its function: negative numbers, 0, and the greatest ones. So no
operation panics.
-/
import UdpLimits.Funs
import UdpLimits.Spec

namespace UdpLimits.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_domain UdpLimits.Spec
open io.udp.datagram_buffer io.udp.receive_budget io.udp.udp_limits io.udp.udp_limits_config
open io.udp.udp_setting

/-- The setting that an error names. -/
def nameOf : UdpSetting → Setting
  | .MaxChannels => .maxChannels
  | .SelectorAssociationRetries => .associationRetries
  | .NrOfSelectors => .nrOfSelectors
  | .DirectBufferSize => .directBufferSize
  | .DirectBufferPoolLimit => .directBufferPoolLimit

/-- The configuration as unbounded numbers. -/
def numbersOf (c : UdpLimitsConfig) : Spec.Config where
  maxChannels := c.max_channels.map (·.val)
  associationRetries := c.selector_association_retries.val
  nrOfSelectors := c.nr_of_selectors.val
  directBufferSize := c.direct_buffer_size.val
  directBufferPoolLimit := c.direct_buffer_pool_limit.val
  receiveThroughput := c.receive_throughput.val

/-- What an accepted configuration gives: nothing is out of its range, no number is changed, and the
selectors share the channels. -/
def Keeps (c : Spec.Config) (l : UdpLimits) : Prop :=
  (∀ setting, InRange c setting) ∧
  (l.nr_of_selectors.val : Int) = c.nrOfSelectors ∧
  (l.selector_association_retries.val : Int) = c.associationRetries ∧
  (l.direct_buffer.val : Int) = c.directBufferSize ∧
  (l.direct_buffer_pool_limit.val : Int) = c.directBufferPoolLimit ∧
  l.receive_throughput.val = c.receiveThroughput ∧
  (c.maxChannels = none ↔ l.max_channels_per_selector = none) ∧
  ∀ channels share, c.maxChannels = some channels → l.max_channels_per_selector = some share →
    Share channels c.nrOfSelectors share.val

/- A size is accepted below `Int.MaxValue`, and then it is unchanged (`io/Udp.scala:224-228`). -/
@[step]
theorem buffer_new_refines (bytes : U64) :
    DatagramBuffer.new bytes ⦃ buffer =>
      (∀ b, buffer = some b → (b.val : Int) = bytes.val ∧ (bytes.val : Int) < intMax) ∧
      (buffer = none → intMax ≤ (bytes.val : Int)) ⦄ := by
  have hmax : (IScalar.hcast .U64 core.num.I32.MAX : U64).val = 2147483647 := by decide
  unfold DatagramBuffer.new
  simp only [lift, bind_ok]
  split
  · have hlt : bytes.val < 2147483647 := by scalar_tac
    have hcast : (UScalar.cast .U32 bytes : U32).val = bytes.val := by
      simp only [UScalar.cast_val_eq]
      exact Nat.mod_eq_of_lt (by simp; scalar_tac)
    simp only [WP.spec_ok, Option.some.injEq, reduceCtorEq, false_implies, and_true]
    rintro b rfl
    exact ⟨by rw [hcast], by simp only [intMax]; scalar_tac⟩
  · simp only [WP.spec_ok, reduceCtorEq, false_implies, implies_true, true_and, intMax, true_implies]
    scalar_tac

/- A buffer takes the first bytes of a datagram, as many as it has room for
   (`util/ByteString.scala:451-456`, `io/UdpListener.scala:104`). -/
theorem carried_refines (buffer : DatagramBuffer) (bytes : Usize) :
    DatagramBuffer.carried buffer bytes ⦃ carried => Carries buffer.val bytes.val carried.val ⦄ := by
  have hcast : (UScalar.cast .Usize buffer : Usize).val = buffer.val := by
    simp
  unfold DatagramBuffer.carried
  simp only [lift, bind_ok]
  split <;> simp only [WP.spec_ok, Carries] <;> scalar_tac

/-- `Follows budget n`: after the first read of a batch that never runs dry, exactly `n` reads follow. -/
inductive Follows : ReceiveBudget → Nat → Prop where
  | ends {budget next} : ReceiveBudget.read_again budget = ok (false, next) → Follows budget 0
  | reads {budget next n} : ReceiveBudget.read_again budget = ok (true, next) → Follows next n →
      Follows budget (n + 1)

/- One turn of a listener: it reads again when its count is positive, and counts down by 1
   (`io/UdpListener.scala:108`). -/
theorem read_again_refines (left : I32) :
    ReceiveBudget.read_again (.Listener left) ⦃ again next =>
      (again = true ↔ 0 < left.val) ∧
      ∃ after : I32, next = .Listener after ∧ after.val = (if 0 < left.val then left.val - 1 else left.val) ⦄ := by
  unfold ReceiveBudget.read_again
  dsimp only
  split
  · have hpos : 0 < left.val := by scalar_tac
    step as ⟨after, hafter⟩
    simp [hpos, hafter]
  · have hnot : ¬ 0 < left.val := by scalar_tac
    simp [WP.spec_ok, hnot]

private theorem returns_of_spec {α : Type} {call : Result α} {post : α → Prop} (h : WP.spec call post) :
    ∃ value, call = ok value ∧ post value := by
  cases call <;> simp_all

private theorem listener_turn (left : I32) :
    ∃ again next, ReceiveBudget.read_again (.Listener left) = ok (again, .Listener next) ∧
      (again = true ↔ 0 < left.val) ∧ (0 < left.val → next.val = left.val - 1) := by
  obtain ⟨⟨again, budget⟩, heq, hagain, next, rfl, hnext⟩ := returns_of_spec (read_again_refines left)
  exact ⟨again, next, heq, hagain, fun hpos => by simpa [hpos] using hnext⟩

/- A batch of a listener reads once, and then as often as `receive-throughput` says. A count that is not
   positive adds no read (`io/UdpListener.scala:103-116`). -/
theorem listener_follows (left : I32) (n : Nat) :
    Follows (.Listener left) n ↔ n = followUps left.val := by
  induction n generalizing left with
  | zero =>
    obtain ⟨again, next, heq, hagain, -⟩ := listener_turn left
    constructor
    · rintro (h | -)
      rw [heq] at h
      simp only [ok.injEq, Prod.mk.injEq] at h
      simp only [h.1, Bool.false_eq_true, false_iff] at hagain
      simp only [followUps]; scalar_tac
    · intro h
      have hnot : again = false := by
        cases again
        · rfl
        · have := hagain.mp rfl
          simp only [followUps] at h; scalar_tac
      exact .ends (hnot ▸ heq)
  | succ n ih =>
    obtain ⟨again, next, heq, hagain, hnext⟩ := listener_turn left
    constructor
    · rintro (- | ⟨h, hrest⟩)
      rw [heq] at h
      simp only [ok.injEq, Prod.mk.injEq] at h
      obtain ⟨rfl, rfl⟩ := h
      have hpos := hagain.mp rfl
      have hcount := (ih next).mp hrest
      have hval := hnext hpos
      simp only [followUps] at *; scalar_tac
    · intro h
      have hpos : 0 < left.val := by simp only [followUps] at h; scalar_tac
      have hval := hnext hpos
      refine .reads (next := .Listener next) (by rw [heq, hagain.mpr hpos]) ((ih next).mpr ?_)
      simp only [followUps] at *; scalar_tac

/- No number of reads ends a batch of a connection whose peer keeps sending
   (`io/UdpConnection.scala:132-138`). -/
theorem connection_follows_without_end (n : Nat) : ¬ Follows .Connection n := by
  induction n with
  | zero =>
    rintro (h | -)
    simp [ReceiveBudget.read_again] at h
  | succ n ih =>
    rintro (- | ⟨h, hrest⟩)
    simp only [ReceiveBudget.read_again, ok.injEq, Prod.mk.injEq, true_and] at h
    exact ih (h ▸ hrest)

/- The budgets that the limits give are those of `receive-throughput` and of no limit
   (`io/UdpListener.scala:116`, `io/UdpConnection.scala:140`). -/
theorem budgets_refine (l : UdpLimits) :
    UdpLimits.listener_budget l ⦃ b => ∀ n, Follows b n ↔ n = followUps l.receive_throughput.val ⦄ ∧
    UdpLimits.connection_budget l ⦃ b => ∀ n, ¬ Follows b n ⦄ := by
  constructor
  · simpa [UdpLimits.listener_budget, WP.spec_ok] using listener_follows l.receive_throughput
  · simpa [UdpLimits.connection_budget, WP.spec_ok] using connection_follows_without_end

private theorem hcast_u32_val (x : I32) (h : 0 ≤ x.val) :
    ((IScalar.hcast .U32 x : U32).val : Int) = x.val := by
  scalar_tac

private theorem share_of_div (channels selectors share : Nat) (hs : 0 < selectors)
    (h : share = if 1 < channels / selectors then channels / selectors else 1) :
    Share channels selectors share := by
  have hle := Nat.div_mul_le_self channels selectors
  have hlt := Nat.lt_mul_div_succ channels hs
  rw [Nat.mul_comm] at hlt
  split at h
  · subst h
    exact ⟨by exact_mod_cast Nat.le_of_lt ‹_›, by exact_mod_cast hlt, .inl (by exact_mod_cast hle)⟩
  · subst h
    have hmost : (channels / selectors + 1) * selectors ≤ (1 + 1) * selectors :=
      Nat.mul_le_mul_right _ (Nat.succ_le_succ (Nat.le_of_not_lt ‹_›))
    exact ⟨by simp, by exact_mod_cast Nat.lt_of_lt_of_le hlt hmost, .inr rfl⟩

private theorem greater_than_one (share : U32) :
    (if share > 1#u32 then share else 1#u32).val = if 1 < share.val then share.val else 1 := by
  by_cases h : share > 1#u32
  · rw [ite_eq_left h, ite_eq_left (by scalar_tac)]
  · rw [ite_eq_right h, ite_eq_right (by scalar_tac)]
    rfl

/-- What `UdpLimits::new` answers. -/
def Decides (c : UdpLimitsConfig) : core.result.Result UdpLimits UdpSetting → Prop
  | .Ok limits => Keeps (numbersOf c) limits
  | .Err setting => Refuses (numbersOf c) (nameOf setting)

private theorem new_unlimited (retries selectors : I32) (size : U64) (pool throughput : I32) :
    UdpLimits.new ⟨none, retries, selectors, size, pool, throughput⟩ ⦃ Decides ⟨none, retries, selectors, size, pool, throughput⟩ ⦄ := by
  have refused : ∀ (bad : Setting), ¬ InRange (numbersOf ⟨none, retries, selectors, size, pool, throughput⟩) bad →
      (∀ earlier : Setting, earlier.place < bad.place → InRange (numbersOf ⟨none, retries, selectors, size, pool, throughput⟩) earlier) →
      Refuses (numbersOf ⟨none, retries, selectors, size, pool, throughput⟩) bad :=
    fun _ h1 h2 => ⟨h1, h2⟩
  unfold UdpLimits.new
  dsimp only
  split
  · simp only [WP.spec_ok, Decides]
    refine refused _ ?_ ?_
    · simp only [nameOf, InRange, numbersOf]; scalar_tac
    · rintro (_ | _ | _ | _ | _) h <;> simp_all [nameOf, InRange, numbersOf, Setting.place]
  split
  · simp only [WP.spec_ok, Decides]
    refine refused _ ?_ ?_
    · simp only [nameOf, InRange, numbersOf]; scalar_tac
    · rintro (_ | _ | _ | _ | _) h <;> simp_all [nameOf, InRange, numbersOf, Setting.place]
  step with buffer_new_refines as ⟨buffer, hsome, hnone⟩
  cases buffer with
  | none =>
    simp only [WP.spec_ok, Decides]
    refine refused _ ?_ ?_
    · have := hnone rfl
      simp only [nameOf, InRange, numbersOf]; scalar_tac
    · rintro (_ | _ | _ | _ | _) h <;> simp_all [nameOf, InRange, numbersOf, Setting.place]
  | some b =>
    obtain ⟨hb, hlt⟩ := hsome b rfl
    dsimp only
    split
    · simp only [WP.spec_ok, Decides]
      refine refused _ ?_ ?_
      · simp only [nameOf, InRange, numbersOf]; scalar_tac
      · rintro (_ | _ | _ | _ | _) h <;> simp_all [nameOf, InRange, numbersOf, Setting.place]
    · have hr := hcast_u32_val retries (by scalar_tac)
      have hs := hcast_u32_val selectors (by scalar_tac)
      have hp := hcast_u32_val pool (by scalar_tac)
      simp only [lift, bind_ok, WP.spec_ok, Decides]
      refine ⟨?_, hs, hr, hb, hp, rfl, by simp [numbersOf], by simp [numbersOf]⟩
      rintro (_ | _ | _ | _ | _) <;> simp only [InRange, numbersOf] <;> first | simp | scalar_tac

private theorem new_limited (channels retries selectors : I32) (size : U64) (pool throughput : I32) :
    UdpLimits.new ⟨some channels, retries, selectors, size, pool, throughput⟩ ⦃ Decides ⟨some channels, retries, selectors, size, pool, throughput⟩ ⦄ := by
  have refused : ∀ (bad : Setting), ¬ InRange (numbersOf ⟨some channels, retries, selectors, size, pool, throughput⟩) bad →
      (∀ earlier : Setting, earlier.place < bad.place → InRange (numbersOf ⟨some channels, retries, selectors, size, pool, throughput⟩) earlier) →
      Refuses (numbersOf ⟨some channels, retries, selectors, size, pool, throughput⟩) bad :=
    fun _ h1 h2 => ⟨h1, h2⟩
  unfold UdpLimits.new
  dsimp only
  split
  · simp only [WP.spec_ok, Decides]
    refine refused _ ?_ ?_
    · simp only [nameOf, InRange, numbersOf, Option.map_some, Option.some.injEq, forall_eq']; scalar_tac
    · rintro (_ | _ | _ | _ | _) h <;> simp_all [nameOf, Setting.place]
  split
  · simp only [WP.spec_ok, Decides]
    refine refused _ ?_ ?_
    · simp only [nameOf, InRange, numbersOf]; scalar_tac
    · rintro (_ | _ | _ | _ | _) h <;> simp_all [nameOf, InRange, numbersOf, Setting.place]
  split
  · simp only [WP.spec_ok, Decides]
    refine refused _ ?_ ?_
    · simp only [nameOf, InRange, numbersOf]; scalar_tac
    · rintro (_ | _ | _ | _ | _) h <;> simp_all [nameOf, InRange, numbersOf, Setting.place]
  step with buffer_new_refines as ⟨buffer, hsome, hnone⟩
  cases buffer with
  | none =>
    simp only [WP.spec_ok, Decides]
    refine refused _ ?_ ?_
    · have := hnone rfl
      simp only [nameOf, InRange, numbersOf]; scalar_tac
    · rintro (_ | _ | _ | _ | _) h <;> simp_all [nameOf, InRange, numbersOf, Setting.place]
  | some b =>
    obtain ⟨hb, hlt⟩ := hsome b rfl
    dsimp only
    split
    · simp only [WP.spec_ok, Decides]
      refine refused _ ?_ ?_
      · simp only [nameOf, InRange, numbersOf]; scalar_tac
      · rintro (_ | _ | _ | _ | _) h <;> simp_all [nameOf, InRange, numbersOf, Setting.place]
    · have hr := hcast_u32_val retries (by scalar_tac)
      have hs := hcast_u32_val selectors (by scalar_tac)
      have hp := hcast_u32_val pool (by scalar_tac)
      have hc := hcast_u32_val channels (by scalar_tac)
      have hall : ∀ setting, InRange (numbersOf ⟨some channels, retries, selectors, size, pool, throughput⟩)
          setting := by
        rintro (_ | _ | _ | _ | _) <;>
          simp only [InRange, numbersOf, Option.map_some, Option.some.injEq, forall_eq'] <;> scalar_tac
      simp only [lift, bind_ok]
      have hpos : (IScalar.hcast .U32 selectors : U32).val ≠ 0 := by scalar_tac
      step as ⟨share, hshare⟩
      have hshared := share_of_div (IScalar.hcast .U32 channels : U32).val (IScalar.hcast .U32 selectors : U32).val
        (if share > 1#u32 then share else 1#u32).val (Nat.pos_of_ne_zero hpos)
        (by rw [greater_than_one, hshare])
      rw [hc, hs] at hshared
      have hkept : ∀ places : U32, Share channels.val selectors.val places.val →
          Keeps (numbersOf ⟨some channels, retries, selectors, size, pool, throughput⟩)
            ⟨IScalar.hcast .U32 selectors, some places, IScalar.hcast .U32 retries, b,
              IScalar.hcast .U32 pool, throughput⟩ := by
        intro places hplaces
        refine ⟨hall, hs, hr, hb, hp, rfl, by simp [numbersOf], fun _ _ h1 h2 => ?_⟩
        obtain rfl := Option.some.inj (show some channels.val = some _ from h1)
        obtain rfl := Option.some.inj h2
        exact hplaces
      split
      · rw [ite_eq_left ‹_›] at hshared
        simp only [bind_ok, WP.spec_ok, Decides]
        exact hkept _ hshared
      · rw [ite_eq_right ‹_›] at hshared
        simp only [bind_ok, WP.spec_ok, Decides]
        exact hkept _ hshared

/- A configuration is refused for the first setting that is out of its range. When there is none, the
   limits have its numbers (`io/SelectionHandler.scala:42-47`, `io/Udp.scala:212-228,252-253`). -/
theorem new_refines (c : UdpLimitsConfig) : UdpLimits.new c ⦃ Decides c ⦄ := by
  obtain ⟨_ | channels, retries, selectors, size, pool, throughput⟩ := c
  · exact new_unlimited retries selectors size pool throughput
  · exact new_limited channels retries selectors size pool throughput

end UdpLimits.Proofs
