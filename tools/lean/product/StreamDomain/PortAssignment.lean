import StreamDomain.Funs

/-
The order in which the ports of a traversal get their connections, proved over the extracted `PortAssignment`
for every number of ports, every wiring, and every list of modules. A port without a handler fails the
materialization when it gets its connection, so this order decides which stage is reported.

Line numbers refer to stream/src/main/scala/org/apache/pekko/stream/impl/PhasedFusingActorMaterializer.scala of
Apache Pekko v2.0.0. `Tracking`, `wireIn`, `wireOut` and `wireModule` state what that file does: it keeps the wires
that lead forward in a table and takes each out when the visit reaches its inlet. The Rust code has no such
table. It looks up both ends of a wire instead.

Runs of stage_handler_check_contract.qnt that show the same on one graph:
- `connects_the_ports_as_pekko_does`: `anInletIsConnectedBeforeTheOutletThatLeadsThereTest`,
  `aMissingHandlerOfTheLastWireIsNamedTest`
- `an_outlet_connects_when_both_ends_are_visited`: `aMissingOutHandlerIsNamedTest`,
  `aMissingOutHandlerAtABoundaryIsNamedTest`
- `an_inlet_connects_when_it_is_visited`: `aMissingInHandlerIsNamedTest`,
  `theFirstMissingHandlerOfAStageIsNamedTest`
-/

namespace StreamDomain.Proofs.PortAssignment

open Aeneas Aeneas.Std Result fraktor_stream_domain

abbrev Order := traversal.port_assignment.PortAssignment
abbrev AssignedPort := traversal.assigned_port.AssignedPort
abbrev Ends := Slice (Option Std.Usize)

/-- A port by its number in the order of the visit. -/
inductive Port where
  | inlet (slot : Nat)
  | outlet (slot : Nat)

def portOf : AssignedPort → Port
  | .Inlet slot => .inlet slot.val
  | .Outlet slot => .outlet slot.val

def ports (assigned : alloc.vec.Vec AssignedPort) : List Port := assigned.val.map portOf

/-- The other end of the wire at `slot`, and nothing for a port without a wire or beyond the last one. -/
def far (ends : Ends) (slot : Nat) : Option Nat := (ends.val[slot]?.join).map (·.val)

/-- Inlets from `start`, each followed by the outlet that leads to it if that is one of the first `outlets`. -/
def inletPorts (source : Nat → Option Nat) (outlets start count : Nat) : List Port :=
  (List.range' start count).flatMap fun slot =>
    .inlet slot :: (((source slot).filter (· < outlets)).map Port.outlet).toList

/-- The outlets from `start` that lead to one of the first `inlets` inlets. -/
def outletPorts (target : Nat → Option Nat) (inlets start count : Nat) : List Port :=
  (List.range' start count).flatMap fun slot =>
    (((target slot).filter (· < inlets)).map fun _ => Port.outlet slot).toList

/-! What the Rust code does -/

private theorem ok_of_spec {α : Type} {m : Result α} {p : α → Prop} (h : WP.spec m p) : ∃ v, m = ok v ∧ p v := by
  cases m <;> simp_all

private theorem bound {α β : Type} {m : Result α} {f : α → Result β} {r : β} (h : (m >>= f) = ok r) :
    ∃ a, m = ok a ∧ f a = ok r := by
  cases m with
  | ret a => exact ⟨a, rfl, by simpa using h⟩
  | vis e k => simp at h
  | div => simp at h

private theorem pushed {v w : alloc.vec.Vec AssignedPort} {x : AssignedPort}
    (h : alloc.vec.Vec.push v x = ok w) : ports w = ports v ++ [portOf x] := by
  unfold alloc.vec.Vec.push at h
  dsimp only at h
  split at h
  · rw [ok.injEq] at h
    subst h
    simp [ports]
  · simp at h

private theorem if_visited_filters (port : Option Std.Usize) (count : Std.Usize) :
    ∃ r, traversal.port_assignment.PortAssignment.if_visited port count = ok r ∧
      r.map (·.val) = (port.map (·.val)).filter (· < count.val) := by
  unfold traversal.port_assignment.PortAssignment.if_visited
  cases port with
  | none => exact ⟨none, rfl, rfl⟩
  | some slot =>
    by_cases h : slot < count
    · have hv : slot.val < count.val := by scalar_tac
      exact ⟨some slot, by simp [h], by simp [Option.filter, hv]⟩
    · have hv : ¬ slot.val < count.val := by scalar_tac
      exact ⟨none, by simp [h], by simp [Option.filter, hv]⟩

private theorem lookup (ends : Ends) (slot : Std.Usize) (h : slot.val < ends.val.length) :
    ∃ e, Slice.index_usize ends slot = ok e ∧ e.map (·.val) = far ends slot.val := by
  obtain ⟨e, he, hv⟩ := ok_of_spec (Slice.index_usize_spec ends slot (by simpa using h))
  refine ⟨e, he, ?_⟩
  simp [far, hv, List.getElem?_eq_getElem h]

private theorem next (slot left : Std.Usize) (ends : Ends) (h : slot.val < ends.val.length) (hl : 0 < left.val) :
    (∃ s, slot + 1#usize = ok s ∧ s.val = slot.val + 1) ∧
      ∃ l, left - 1#usize = ok l ∧ l.val = left.val - 1 := by
  have := ends.property
  constructor
  · obtain ⟨s, hs, hv⟩ := ok_of_spec (Usize.add_spec (x := slot) (y := 1#usize) (by scalar_tac))
    exact ⟨s, hs, by scalar_tac⟩
  · obtain ⟨l, hl, hv⟩ := ok_of_spec (Usize.sub_spec (x := left) (y := 1#usize) (by scalar_tac))
    exact ⟨l, hl, by scalar_tac⟩

private theorem inlets_step (outlets : Std.Usize) (sources : Ends) (assigned : alloc.vec.Vec AssignedPort)
    (inlet left : Std.Usize) (h : inlet.val < sources.val.length) (hl : 0 < left.val) :
    ∃ (s l : Std.Usize) (o : Option Std.Usize), s.val = inlet.val + 1 ∧ l.val = left.val - 1 ∧
      o.map (·.val) = (far sources inlet.val).filter (· < outlets.val) ∧
      traversal.port_assignment.PortAssignment.assign_inlets_loop outlets sources assigned inlet left = (do
        let a ← alloc.vec.Vec.push assigned (.Inlet inlet)
        let a ← match o with
          | none => ok a
          | some outlet => alloc.vec.Vec.push a (.Outlet outlet)
        traversal.port_assignment.PortAssignment.assign_inlets_loop outlets sources a s l) := by
  obtain ⟨⟨s, hs, sv⟩, l, hl', lv⟩ := next inlet left sources h hl
  obtain ⟨e, he, ev⟩ := lookup sources inlet h
  obtain ⟨o, ho, ov⟩ := if_visited_filters e outlets
  refine ⟨s, l, o, sv, lv, by rw [ov, ev], ?_⟩
  rw [traversal.port_assignment.PortAssignment.assign_inlets_loop]
  have c1 : left > 0#usize := by scalar_tac
  have c2 : inlet < Slice.len sources := by scalar_tac
  simp [c1, c2, he, ho, hs, hl']
  cases o <;> rfl

private theorem outlets_step (targets : Ends) (inlets : Std.Usize) (assigned : alloc.vec.Vec AssignedPort)
    (outlet left : Std.Usize) (h : outlet.val < targets.val.length) (hl : 0 < left.val) :
    ∃ (s l : Std.Usize) (o : Option Std.Usize), s.val = outlet.val + 1 ∧ l.val = left.val - 1 ∧
      o.map (·.val) = (far targets outlet.val).filter (· < inlets.val) ∧
      traversal.port_assignment.PortAssignment.assign_outlets_loop targets inlets assigned outlet left = (do
        let a ← if core.option.Option.is_some o then alloc.vec.Vec.push assigned (.Outlet outlet) else ok assigned
        traversal.port_assignment.PortAssignment.assign_outlets_loop targets inlets a s l) := by
  obtain ⟨⟨s, hs, sv⟩, l, hl', lv⟩ := next outlet left targets h hl
  obtain ⟨e, he, ev⟩ := lookup targets outlet h
  obtain ⟨o, ho, ov⟩ := if_visited_filters e inlets
  refine ⟨s, l, o, sv, lv, by rw [ov, ev], ?_⟩
  rw [traversal.port_assignment.PortAssignment.assign_outlets_loop]
  have c1 : left > 0#usize := by scalar_tac
  have c2 : outlet < Slice.len targets := by scalar_tac
  simp [c1, c2, he, ho, hs, hl']

private theorem inlets_stop (outlets : Std.Usize) (sources : Ends) (assigned : alloc.vec.Vec AssignedPort)
    (inlet left : Std.Usize) (h : ¬ (inlet.val < sources.val.length ∧ 0 < left.val)) :
    traversal.port_assignment.PortAssignment.assign_inlets_loop outlets sources assigned inlet left =
      ok (inlet, assigned) := by
  rw [traversal.port_assignment.PortAssignment.assign_inlets_loop]
  by_cases c1 : left > 0#usize
  · have c2 : ¬ inlet < Slice.len sources := by scalar_tac
    simp [c1, c2]
  · simp [c1]

private theorem outlets_stop (targets : Ends) (inlets : Std.Usize) (assigned : alloc.vec.Vec AssignedPort)
    (outlet left : Std.Usize) (h : ¬ (outlet.val < targets.val.length ∧ 0 < left.val)) :
    traversal.port_assignment.PortAssignment.assign_outlets_loop targets inlets assigned outlet left =
      ok (assigned, outlet) := by
  rw [traversal.port_assignment.PortAssignment.assign_outlets_loop]
  by_cases c1 : left > 0#usize
  · have c2 : ¬ outlet < Slice.len targets := by scalar_tac
    simp [c1, c2]
  · simp [c1]

private theorem inlets_loop (outlets : Std.Usize) (sources : Ends) (count : Nat) :
    ∀ (assigned : alloc.vec.Vec AssignedPort) (inlet left : Std.Usize) (r : Std.Usize × alloc.vec.Vec AssignedPort),
      min left.val (sources.val.length - inlet.val) = count →
      traversal.port_assignment.PortAssignment.assign_inlets_loop outlets sources assigned inlet left = ok r →
      r.1.val = inlet.val + count ∧
        ports r.2 = ports assigned ++ inletPorts (far sources) outlets.val inlet.val count := by
  induction count with
  | zero =>
    intro assigned inlet left r hc h
    rw [inlets_stop _ _ _ _ _ (by scalar_tac), ok.injEq] at h
    subst h
    simp [inletPorts]
  | succ count ih =>
    intro assigned inlet left r hc h
    obtain ⟨s, l, o, sv, lv, ov, e⟩ := inlets_step outlets sources assigned inlet left (by scalar_tac) (by scalar_tac)
    rw [e] at h
    obtain ⟨a, p, h⟩ := bound h
    have pa := pushed p
    rw [inletPorts, List.range'_succ, List.flatMap_cons, ← ov]
    obtain ⟨b, q, h⟩ := bound h
    obtain ⟨hv, hp⟩ := ih b s l r (by scalar_tac) h
    refine ⟨by scalar_tac, ?_⟩
    cases o with
    | none =>
      rw [ok.injEq] at q
      subst q
      simp [hp, pa, portOf, inletPorts, sv]
    | some outlet => simp [hp, pushed q, pa, portOf, inletPorts, sv]

private theorem outlets_loop (targets : Ends) (inlets : Std.Usize) (count : Nat) :
    ∀ (assigned : alloc.vec.Vec AssignedPort) (outlet left : Std.Usize)
      (r : alloc.vec.Vec AssignedPort × Std.Usize),
      min left.val (targets.val.length - outlet.val) = count →
      traversal.port_assignment.PortAssignment.assign_outlets_loop targets inlets assigned outlet left = ok r →
      r.2.val = outlet.val + count ∧
        ports r.1 = ports assigned ++ outletPorts (far targets) inlets.val outlet.val count := by
  induction count with
  | zero =>
    intro assigned outlet left r hc h
    rw [outlets_stop _ _ _ _ _ (by scalar_tac), ok.injEq] at h
    subst h
    simp [outletPorts]
  | succ count ih =>
    intro assigned outlet left r hc h
    obtain ⟨s, l, o, sv, lv, ov, e⟩ := outlets_step targets inlets assigned outlet left (by scalar_tac) (by scalar_tac)
    rw [e] at h
    rw [outletPorts, List.range'_succ, List.flatMap_cons, ← ov]
    obtain ⟨a, p, h⟩ := bound h
    obtain ⟨hv, hp⟩ := ih a s l r (by scalar_tac) h
    refine ⟨by scalar_tac, ?_⟩
    cases o with
    | none =>
      simp only [core.option.Option.is_some, Option.isSome_none, Bool.false_eq_true, ite_false, ok.injEq] at p
      subst p
      simp [hp, outletPorts, sv]
    | some inlet =>
      simp only [core.option.Option.is_some, Option.isSome_some, ite_true] at p
      simp [hp, pushed p, portOf, outletPorts, sv]

/-- Every visit, whatever the numbers and the wires are: the inlets of the module, each with the outlet behind it
that an earlier module leads to it, and then its outlets that lead to a visited inlet. The numbers never pass the
ports that the traversal has. -/
theorem a_visit_lists_inlets_then_outlets (order : Order) (inlets outlets : Std.Usize) (sources targets : Ends)
    (r : Order × alloc.vec.Vec AssignedPort)
    (h : traversal.port_assignment.PortAssignment.visit order inlets outlets sources targets = ok r) :
    r.1.inlets.val = order.inlets.val + min inlets.val (sources.val.length - order.inlets.val) ∧
    r.1.outlets.val = order.outlets.val + min outlets.val (targets.val.length - order.outlets.val) ∧
    ports r.2 =
      inletPorts (far sources) order.outlets.val order.inlets.val
        (min inlets.val (sources.val.length - order.inlets.val)) ++
      outletPorts (far targets) r.1.inlets.val order.outlets.val
        (min outlets.val (targets.val.length - order.outlets.val)) := by
  unfold traversal.port_assignment.PortAssignment.visit traversal.port_assignment.PortAssignment.assign_inlets
    traversal.port_assignment.PortAssignment.assign_outlets at h
  obtain ⟨a, p, h⟩ := bound h
  obtain ⟨av, ap⟩ := inlets_loop _ _ _ _ _ _ _ rfl p
  obtain ⟨b, q, h⟩ := bound h
  obtain ⟨bv, bp⟩ := outlets_loop _ _ _ _ _ _ _ rfl q
  have h := Result.ok_injective h
  subst h
  exact ⟨av, bv, bp.trans (by rw [ap]; simp [ports])⟩

/-! What Pekko does -/

/-- The part of `IslandTracking` that decides the order: the slot of the next inlet (`currentGlobalOffset`), the
number of the outlets so far, the wires that lead forward by the slot of their inlet (`forwardWires`), and the
ports that got their connection, in order. -/
structure Tracking where
  offset : Nat
  outlets : Nat
  forward : Nat → Option Nat
  connected : List Port

/-- `wireIn` (`:275-322`): the inlet, and then the outlet of the forward wire that waits for this slot. -/
def wireIn (t : Tracking) : Tracking :=
  { t with
    offset := t.offset + 1
    connected := t.connected ++ .inlet t.offset :: ((t.forward t.offset).map Port.outlet).toList }

/-- `wireOut` (`:324-406`): a wire to a slot that the visit has passed connects the outlet at once. Any other wire
waits in the table of the forward wires. Every outlet of a Pekko traversal has a wire; one without connects nothing
here. -/
def wireOut (target : Nat → Option Nat) (t : Tracking) : Tracking :=
  match target t.outlets with
  | none => { t with outlets := t.outlets + 1 }
  | some slot =>
    if slot < t.offset then
      { t with outlets := t.outlets + 1, connected := t.connected ++ [.outlet t.outlets] }
    else
      { t with outlets := t.outlets + 1, forward := fun s => if s = slot then some t.outlets else t.forward s }

/-- The visit of an atomic module (`:535-543`): all its inlets (`:598-615`) and then all its outlets
(`:617-641`). -/
def wireModule (target : Nat → Option Nat) (t : Tracking) (module : Std.Usize × Std.Usize) : Tracking :=
  (wireOut target)^[module.2.val] (wireIn^[module.1.val] t)

def tracking : Tracking := ⟨0, 0, fun _ => none, []⟩

/-- `sources` and `targets` are the two views of one set of wires: the kernel fills both from each wire. -/
def OneWiring (source target : Nat → Option Nat) : Prop :=
  ∀ inlet outlet, source inlet = some outlet ↔ target outlet = some inlet

/-- The table holds the wires that wait: those from a visited outlet to an inlet that is still to come. -/
private def Waiting (source : Nat → Option Nat) (t : Tracking) : Prop :=
  ∀ slot, t.offset ≤ slot → t.forward slot = (source slot).filter (· < t.outlets)

private theorem wire_inlets (source : Nat → Option Nat) (count : Nat) : ∀ t : Tracking, Waiting source t →
    wireIn^[count] t = { t with
      offset := t.offset + count
      connected := t.connected ++ inletPorts source t.outlets t.offset count } := by
  induction count with
  | zero => intro t _; simp [inletPorts]
  | succ count ih =>
    intro t w
    have next : Waiting source (wireIn t) := fun slot h => w slot (Nat.le_of_succ_le h)
    rw [Function.iterate_succ_apply, ih _ next]
    simp [wireIn, w t.offset (Nat.le_refl _), inletPorts, List.range'_succ, Nat.add_assoc, Nat.add_comm 1 count]

private theorem filter_next (port : Option Nat) (count : Nat) :
    port.filter (· < count + 1) = if port = some count then some count else port.filter (· < count) := by
  cases port with
  | none => simp
  | some slot =>
    rcases Nat.lt_trichotomy slot count with h | h | h
    · simp [Option.filter, h, Nat.lt_succ_of_lt h, Nat.ne_of_lt h]
    · simp [Option.filter, h]
    · simp [Option.filter, Nat.not_lt_of_gt h, Nat.not_lt.mpr h, Nat.ne_of_gt h]

private theorem wire_outlets (source target : Nat → Option Nat) (one : OneWiring source target) (count : Nat) :
    ∀ t : Tracking, Waiting source t →
      Waiting source ((wireOut target)^[count] t) ∧
      ((wireOut target)^[count] t).offset = t.offset ∧
      ((wireOut target)^[count] t).outlets = t.outlets + count ∧
      ((wireOut target)^[count] t).connected = t.connected ++ outletPorts target t.offset t.outlets count := by
  induction count with
  | zero => intro t w; simp [outletPorts, w]
  | succ count ih =>
    intro t w
    have step : Waiting source (wireOut target t) ∧ (wireOut target t).offset = t.offset ∧
        (wireOut target t).outlets = t.outlets + 1 ∧
        (wireOut target t).connected = t.connected ++
          (((target t.outlets).filter (· < t.offset)).map fun _ => Port.outlet t.outlets).toList := by
      cases e : target t.outlets with
      | none =>
        simp only [wireOut, e]
        refine ⟨fun slot h => ?_, trivial, trivial, by simp⟩
        have : source slot ≠ some t.outlets := by simp [one slot t.outlets, e]
        change t.forward slot = (source slot).filter (· < t.outlets + 1)
        rw [filter_next, w slot h, ite_eq_right this]
      | some inlet =>
        by_cases c : inlet < t.offset
        · simp only [wireOut, e, c, ite_true]
          refine ⟨fun slot h => ?_, trivial, trivial, by simp [Option.filter, c]⟩
          have : source slot ≠ some t.outlets := by
            simp only [ne_eq, one slot t.outlets, e, Option.some.injEq]
            exact Nat.ne_of_lt (Nat.lt_of_lt_of_le c h)
          change t.forward slot = (source slot).filter (· < t.outlets + 1)
          rw [filter_next, w slot h, ite_eq_right this]
        · simp only [wireOut, e, c, ite_false]
          refine ⟨fun slot h => ?_, trivial, trivial, by simp [Option.filter, c]⟩
          have : source slot = some t.outlets ↔ slot = inlet := by
            simp [one slot t.outlets, e, eq_comm]
          change (if slot = inlet then some t.outlets else t.forward slot) = (source slot).filter (· < t.outlets + 1)
          rw [filter_next, w slot h]
          simp [this]
    obtain ⟨sw, so, sn, sc⟩ := step
    obtain ⟨iw, io, iu, ic⟩ := ih _ sw
    rw [Function.iterate_succ_apply]
    refine ⟨iw, by rw [io, so], by rw [iu, sn, Nat.add_assoc, Nat.add_comm 1 count], ?_⟩
    rw [ic, sc, so, sn]
    simp [outletPorts, List.range'_succ]

/-! Every visit returns -/

private theorem push_returns (v : alloc.vec.Vec AssignedPort) (x : AssignedPort) (h : v.val.length < Usize.max) :
    ∃ w, alloc.vec.Vec.push v x = ok w ∧ w.val.length = v.val.length + 1 := by
  obtain ⟨w, hw, hv⟩ := ok_of_spec (alloc.vec.Vec.push_spec v x h)
  exact ⟨w, hw, by simp [hv]⟩

private theorem inlets_return (outlets : Std.Usize) (sources : Ends) (count : Nat) :
    ∀ (assigned : alloc.vec.Vec AssignedPort) (inlet left : Std.Usize),
      min left.val (sources.val.length - inlet.val) = count → assigned.val.length + 2 * count ≤ Usize.max →
      ∃ r, traversal.port_assignment.PortAssignment.assign_inlets_loop outlets sources assigned inlet left = ok r ∧
        r.2.val.length ≤ assigned.val.length + 2 * count := by
  induction count with
  | zero =>
    intro assigned inlet left hc _
    exact ⟨_, inlets_stop _ _ _ _ _ (by scalar_tac), by simp⟩
  | succ count ih =>
    intro assigned inlet left hc room
    obtain ⟨s, l, o, sv, lv, _, e⟩ := inlets_step outlets sources assigned inlet left (by scalar_tac) (by scalar_tac)
    obtain ⟨a, ha, la⟩ := push_returns assigned (.Inlet inlet) (by scalar_tac)
    rw [e, ha]
    cases o with
    | none =>
      obtain ⟨r, hr, lr⟩ := ih a s l (by scalar_tac) (by scalar_tac)
      exact ⟨r, by simpa using hr, by scalar_tac⟩
    | some outlet =>
      obtain ⟨b, hb, lb⟩ := push_returns a (.Outlet outlet) (by scalar_tac)
      obtain ⟨r, hr, lr⟩ := ih b s l (by scalar_tac) (by scalar_tac)
      exact ⟨r, by simpa [hb] using hr, by scalar_tac⟩

private theorem outlets_return (targets : Ends) (inlets : Std.Usize) (count : Nat) :
    ∀ (assigned : alloc.vec.Vec AssignedPort) (outlet left : Std.Usize),
      min left.val (targets.val.length - outlet.val) = count → assigned.val.length + count ≤ Usize.max →
      ∃ r, traversal.port_assignment.PortAssignment.assign_outlets_loop targets inlets assigned outlet left = ok r := by
  induction count with
  | zero =>
    intro assigned outlet left hc _
    exact ⟨_, outlets_stop _ _ _ _ _ (by scalar_tac)⟩
  | succ count ih =>
    intro assigned outlet left hc room
    obtain ⟨s, l, o, sv, lv, _, e⟩ := outlets_step targets inlets assigned outlet left (by scalar_tac) (by scalar_tac)
    rw [e]
    cases o with
    | none =>
      obtain ⟨r, hr⟩ := ih assigned s l (by scalar_tac) (by scalar_tac)
      exact ⟨r, by simpa [core.option.Option.is_some] using hr⟩
    | some inlet =>
      obtain ⟨a, ha, la⟩ := push_returns assigned (.Outlet outlet) (by scalar_tac)
      obtain ⟨r, hr⟩ := ih a s l (by scalar_tac) (by scalar_tac)
      exact ⟨r, by simpa [core.option.Option.is_some, ha] using hr⟩

/-- A visit returns for all numbers and wires of slices that exist: an end takes 16 bytes and a slice at most half
of the address space, so `Room` holds for each pair of them. -/
def Room (sources targets : Ends) : Prop := 2 * sources.val.length + targets.val.length ≤ Usize.max

theorem a_visit_returns (order : Order) (inlets outlets : Std.Usize) (sources targets : Ends)
    (room : Room sources targets) :
    ∃ r, traversal.port_assignment.PortAssignment.visit order inlets outlets sources targets = ok r := by
  unfold Room at room
  obtain ⟨⟨inlet, listed⟩, ha, la⟩ := inlets_return order.outlets sources _ (alloc.vec.Vec.new AssignedPort)
    order.inlets inlets rfl (by simp; scalar_tac)
  change listed.val.length ≤ 0 + _ at la
  obtain ⟨⟨all, outlet⟩, hb⟩ := outlets_return targets inlet _ listed order.outlets outlets rfl (by scalar_tac)
  unfold traversal.port_assignment.PortAssignment.visit traversal.port_assignment.PortAssignment.assign_inlets
    traversal.port_assignment.PortAssignment.assign_outlets
  exact ⟨(⟨inlet, outlet⟩, all), by simp [ha, hb]⟩

/-! The two together -/

/-- The visits of the kernel, one for each atomic module, and the ports that they list one after another. -/
def visits (sources targets : Ends) : Order → List (Std.Usize × Std.Usize) → Result (List Port)
  | _, [] => ok []
  | order, module :: modules => do
    let r ← traversal.port_assignment.PortAssignment.visit order module.1 module.2 sources targets
    let later ← visits sources targets r.1 modules
    ok (ports r.2 ++ later)

private theorem visits_follow (sources targets : Ends) (one : OneWiring (far sources) (far targets))
    (room : Room sources targets) (modules : List (Std.Usize × Std.Usize)) :
    ∀ (order : Order) (t : Tracking), Waiting (far sources) t → t.offset = order.inlets.val →
      t.outlets = order.outlets.val →
      order.inlets.val + (modules.map (·.1.val)).sum ≤ sources.val.length →
      order.outlets.val + (modules.map (·.2.val)).sum ≤ targets.val.length →
      ∃ later, visits sources targets order modules = ok later ∧
        (modules.foldl (wireModule (far targets)) t).connected = t.connected ++ later := by
  induction modules with
  | nil => intro order t _ _ _ _ _; exact ⟨[], rfl, by simp⟩
  | cons module modules ih =>
    intro order t w ho hu hi hl
    simp only [List.map_cons, List.sum_cons] at hi hl
    obtain ⟨r, hr⟩ := a_visit_returns order module.1 module.2 sources targets room
    obtain ⟨ri, ru, rp⟩ := a_visit_lists_inlets_then_outlets order module.1 module.2 sources targets r hr
    have mi : min module.1.val (sources.val.length - order.inlets.val) = module.1.val := by scalar_tac
    have mu : min module.2.val (targets.val.length - order.outlets.val) = module.2.val := by scalar_tac
    rw [mi] at ri rp
    rw [mu] at ru rp
    have a := wire_inlets (far sources) module.1.val t w
    have b := wire_outlets _ _ one module.2.val { t with
      offset := t.offset + module.1.val
      connected := t.connected ++ inletPorts (far sources) t.outlets t.offset module.1.val }
      fun slot h => w slot (Nat.le_trans (Nat.le_add_right _ _) h)
    rw [← a, ← wireModule, a] at b
    obtain ⟨bw, bo, bu, bc⟩ := b
    obtain ⟨later, hv, hc⟩ := ih r.1 (wireModule (far targets) t module) bw
      (by simp [bo, ri, ho]) (by simp [bu, ru, hu]) (by scalar_tac) (by scalar_tac)
    refine ⟨ports r.2 ++ later, by simp [visits, hr, hv], ?_⟩
    rw [List.foldl_cons, hc]
    simp [bc, rp, ri, ho, hu]

/-- For every list of modules and every wiring between their ports, the visits list the ports in the order in which
Pekko connects them. The first port without a handler is therefore the one that Pekko reports (`:777-820`). -/
theorem connects_the_ports_as_pekko_does (sources targets : Ends) (modules : List (Std.Usize × Std.Usize))
    (one : OneWiring (far sources) (far targets)) (room : Room sources targets)
    (inlets : (modules.map (·.1.val)).sum = sources.val.length)
    (outlets : (modules.map (·.2.val)).sum = targets.val.length) :
    (do let start ← traversal.port_assignment.PortAssignment.new; visits sources targets start modules) =
      ok (modules.foldl (wireModule (far targets)) tracking).connected := by
  obtain ⟨later, hv, hc⟩ := visits_follow sources targets one room modules ⟨0#usize, 0#usize⟩ tracking
    (fun slot _ => by cases h : far sources slot <;> simp [tracking, Option.filter]) rfl rfl
    (by simp [inlets]) (by simp [outlets])
  rw [hc]
  simp [traversal.port_assignment.PortAssignment.new, hv, tracking]

/-- An inlet gets its connection in the visit of its own module, whatever the wires are (`:598-615`). -/
theorem an_inlet_connects_when_it_is_visited (order : Order) (inlets outlets : Std.Usize) (sources targets : Ends)
    (r : Order × alloc.vec.Vec AssignedPort) (inlet : Nat)
    (h : traversal.port_assignment.PortAssignment.visit order inlets outlets sources targets = ok r) :
    .inlet inlet ∈ ports r.2 ↔ order.inlets.val ≤ inlet ∧ inlet < r.1.inlets.val := by
  obtain ⟨ri, -, rp⟩ := a_visit_lists_inlets_then_outlets order inlets outlets sources targets r h
  rw [rp, ri]
  simp [inletPorts, outletPorts, List.mem_range'_1]

/-- An outlet gets its connection in the visit after which both ends of its wire are visited, and in no other. An
outlet without a wire never gets one. -/
theorem an_outlet_connects_when_both_ends_are_visited (order : Order) (inlets outlets : Std.Usize)
    (sources targets : Ends) (r : Order × alloc.vec.Vec AssignedPort) (outlet : Nat)
    (one : OneWiring (far sources) (far targets))
    (h : traversal.port_assignment.PortAssignment.visit order inlets outlets sources targets = ok r) :
    .outlet outlet ∈ ports r.2 ↔ ∃ inlet, far targets outlet = some inlet ∧
      (inlet < r.1.inlets.val ∧ outlet < r.1.outlets.val) ∧
      ¬ (inlet < order.inlets.val ∧ outlet < order.outlets.val) := by
  obtain ⟨ri, ru, rp⟩ := a_visit_lists_inlets_then_outlets order inlets outlets sources targets r h
  have mem : .outlet outlet ∈ ports r.2 ↔
      (∃ inlet, (order.inlets.val ≤ inlet ∧ inlet < r.1.inlets.val) ∧ far targets outlet = some inlet ∧
        outlet < order.outlets.val) ∨
      ((order.outlets.val ≤ outlet ∧ outlet < r.1.outlets.val) ∧
        ∃ inlet, far targets outlet = some inlet ∧ inlet < r.1.inlets.val) := by
    rw [rp, ru]
    simp [inletPorts, outletPorts, List.mem_range'_1, Option.filter_eq_some_iff, one _ outlet, ri]
  rw [mem]
  constructor
  · rintro (⟨inlet, ⟨h1, h2⟩, h3, h4⟩ | ⟨⟨h1, h2⟩, inlet, h3, h4⟩)
    · exact ⟨inlet, h3, ⟨h2, by scalar_tac⟩, fun c => Nat.not_lt.mpr h1 c.1⟩
    · exact ⟨inlet, h3, ⟨h4, h2⟩, fun c => Nat.not_lt.mpr h1 c.2⟩
  · rintro ⟨inlet, h1, ⟨h2, h3⟩, h4⟩
    by_cases c : outlet < order.outlets.val
    · exact .inl ⟨inlet, ⟨Nat.not_lt.mp fun d => h4 ⟨d, c⟩, h2⟩, h1, c⟩
    · exact .inr ⟨⟨Nat.not_lt.mp c, h3⟩, inlet, h1, h2⟩

/-- A module without ports connects nothing and leaves the numbers as they are. -/
theorem a_module_without_ports_connects_nothing (order : Order) (sources targets : Ends) :
    traversal.port_assignment.PortAssignment.visit order 0#usize 0#usize sources targets =
      ok (order, alloc.vec.Vec.new AssignedPort) := by
  unfold traversal.port_assignment.PortAssignment.visit traversal.port_assignment.PortAssignment.assign_inlets
    traversal.port_assignment.PortAssignment.assign_outlets
  have first := inlets_stop order.outlets sources (alloc.vec.Vec.new AssignedPort) order.inlets 0#usize (by simp)
  have second := outlets_stop targets order.inlets (alloc.vec.Vec.new AssignedPort) order.outlets 0#usize (by simp)
  simp [first, second]

end StreamDomain.Proofs.PortAssignment
