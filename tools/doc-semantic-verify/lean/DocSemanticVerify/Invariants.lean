import DocSemanticVerify.Syntax

namespace DocSemanticVerify

def deonticConflict (m1 : DeonticModality) (p1 : Polarity) (m2 : DeonticModality) (p2 : Polarity) : Bool :=
  match m1, p1, m2, p2 with
  | .ASSERT, .AFF, .ASSERT, .NEG => true
  | .ASSERT, .NEG, .ASSERT, .AFF => true
  | .MUST, _, .MUST_NOT, _ => true
  | .MUST_NOT, _, .MUST, _ => true
  | .MUST, _, .NOT_DUTY, _ => true
  | .NOT_DUTY, _, .MUST, _ => true
  | .MUST_NOT, _, .MAY, _ => true
  | .MAY, _, .MUST_NOT, _ => true
  | .MUST, _, .ASSERT, .NEG => true
  | .ASSERT, .NEG, .MUST, _ => true
  | .MUST_NOT, _, .ASSERT, .AFF => true
  | .ASSERT, .AFF, .MUST_NOT, _ => true
  | _, _, _, _ => false

def isDutyBridgePair (m1 : DeonticModality) (p1 : Polarity) (m2 : DeonticModality) (p2 : Polarity) : Bool :=
  match m1, p1, m2, p2 with
  | .MUST, _, .ASSERT, .NEG => true
  | .ASSERT, .NEG, .MUST, _ => true
  | .MUST_NOT, _, .ASSERT, .AFF => true
  | .ASSERT, .AFF, .MUST_NOT, _ => true
  | _, _, _, _ => false

def isFactOrDuty (c : SemanticClaim) : Bool :=
  c.polarity == .AFF && (c.modality == .ASSERT || c.modality == .MUST)

def isPermissiveOrFact (c : SemanticClaim) : Bool :=
  c.polarity == .AFF && (c.modality == .ASSERT || c.modality == .MUST || c.modality == .MAY)

def isProhibitionOrNeg (c : SemanticClaim) : Bool :=
  c.modality == .MUST_NOT || (c.modality == .ASSERT && c.polarity == .NEG)

def domainAxiomConflict (c1 c2 : SemanticClaim) : Option String :=
  if c1.subject != c2.subject || c1.object != c2.object then
    none
  else if c1.predicate == .permits && c2.predicate == .forbids && isPermissiveOrFact c1 && isFactOrDuty c2 then
    some "permits_vs_forbids"
  else if c1.predicate == .forbids && c2.predicate == .permits && isFactOrDuty c1 && isPermissiveOrFact c2 then
    some "permits_vs_forbids"
  else if c1.predicate == .uses && c2.predicate == .depends_on && isFactOrDuty c1 && isProhibitionOrNeg c2 then
    some "uses_implies_depends_on"
  else if c1.predicate == .depends_on && c2.predicate == .uses && isProhibitionOrNeg c1 && isFactOrDuty c2 then
    some "uses_implies_depends_on"
  else if c1.predicate == .forbids && (c2.predicate == .uses || c2.predicate == .depends_on)
      && isFactOrDuty c1 && isFactOrDuty c2 then
    some "forbids_excludes_usage"
  else if (c1.predicate == .uses || c1.predicate == .depends_on) && c2.predicate == .forbids
      && isFactOrDuty c1 && isFactOrDuty c2 then
    some "forbids_excludes_usage"
  else
    none

def isInheritanceEdge (e : HierarchyEdge) : Bool :=
  match e.relation with
  | .is_a => true
  | .equiv => true
  | .part_of => false
  | .disjoint => false

def stepInheritanceNeighbors (edges : List HierarchyEdge) (node : String) : List String :=
  edges.foldr
    (fun e acc =>
      match e.relation with
      | .is_a => if e.source == node then e.target :: acc else acc
      | .equiv =>
          if e.source == node then e.target :: acc
          else if e.target == node then e.source :: acc
          else acc
      | .part_of => acc
      | .disjoint => acc)
    []

def stepIsANeighbors (edges : List HierarchyEdge) (node : String) : List String :=
  edges.foldr
    (fun e acc =>
      match e.relation with
      | .is_a => if e.source == node then e.target :: acc else acc
      | _ => acc)
    []

def reachableFuel (step : String → List String) : Nat → List String → List String → String → Bool
  | 0, _, _, _ => false
  | _ + 1, [], _, _ => false
  | n + 1, frontier, visited, target =>
      if frontier.contains target then
        true
      else
        let nextVisited := visited ++ frontier
        let nextFrontier :=
          frontier.foldr
            (fun node acc =>
              let nbrs := (step node).filter (fun m => !(nextVisited.contains m) && !(acc.contains m))
              nbrs ++ acc)
            []
        reachableFuel step n nextFrontier nextVisited target

def strictlyReachableInheritance (edges : List HierarchyEdge) (src dst : String) : Bool :=
  let start := stepInheritanceNeighbors edges src
  reachableFuel (stepInheritanceNeighbors edges) (edges.length + 1) start [src] dst

def strictlyReachableIsA (edges : List HierarchyEdge) (src dst : String) : Bool :=
  let start := stepIsANeighbors edges src
  reachableFuel (stepIsANeighbors edges) (edges.length + 1) start [src] dst

def stepInheritanceEdgeNeighbors (edges : List HierarchyEdge) (node : String) : List (String × HierarchyEdge) :=
  edges.foldr
    (fun e acc =>
      match e.relation with
      | .is_a => if e.source == node then (e.target, e) :: acc else acc
      | .equiv =>
          if e.source == node then (e.target, e) :: acc
          else if e.target == node then (e.source, e) :: acc
          else acc
      | .part_of => acc
      | .disjoint => acc)
    []

def stepIsAEdgeNeighbors (edges : List HierarchyEdge) (node : String) : List (String × HierarchyEdge) :=
  edges.foldr
    (fun e acc =>
      match e.relation with
      | .is_a => if e.source == node then (e.target, e) :: acc else acc
      | _ => acc)
    []

def findReachableEdgeFuel (step : String → List (String × HierarchyEdge)) :
    Nat → List (String × HierarchyEdge) → List String → String → Option HierarchyEdge
  | 0, _, _, _ => none
  | _ + 1, [], _, _ => none
  | n + 1, frontier, visited, target =>
      match frontier.find? (fun p => p.1 == target) with
      | some (_, witness) => some witness
      | none =>
          let nextVisited := visited ++ frontier.map Prod.fst
          let nextFrontier :=
            frontier.foldr
              (fun (node, firstEdge) acc =>
                let nbrs :=
                  (step node).filter (fun p => !(nextVisited.contains p.1) && !(acc.any (fun q => q.1 == p.1)))
                nbrs.map (fun p => (p.1, firstEdge)) ++ acc)
              []
          findReachableEdgeFuel step n nextFrontier nextVisited target

def findReachableInheritanceEdge (edges : List HierarchyEdge) (src dst : String) : Option HierarchyEdge :=
  let start := stepInheritanceEdgeNeighbors edges src
  findReachableEdgeFuel (stepInheritanceEdgeNeighbors edges) (edges.length + 1) start [src] dst

def findReachableIsAEdge (edges : List HierarchyEdge) (src dst : String) : Option HierarchyEdge :=
  let start := stepIsAEdgeNeighbors edges src
  findReachableEdgeFuel (stepIsAEdgeNeighbors edges) (edges.length + 1) start [src] dst

def verdictOf (contradictions : List Contradiction) : VerdictStatus :=
  if contradictions.isEmpty then .SAT else .UNSAT

theorem deonticConflict_symm (m1 : DeonticModality) (p1 : Polarity) (m2 : DeonticModality) (p2 : Polarity) :
    deonticConflict m1 p1 m2 p2 = deonticConflict m2 p2 m1 p1 := by
  cases m1 <;> cases p1 <;> cases m2 <;> cases p2 <;> rfl

theorem should_never_conflicts_left (p1 : Polarity) (m2 : DeonticModality) (p2 : Polarity) :
    deonticConflict .SHOULD p1 m2 p2 = false := by
  cases p1 <;> cases m2 <;> cases p2 <;> rfl

theorem should_never_conflicts_right (m1 : DeonticModality) (p1 : Polarity) (p2 : Polarity) :
    deonticConflict m1 p1 .SHOULD p2 = false := by
  cases m1 <;> cases p1 <;> cases p2 <;> rfl

theorem notDuty_may_compatible (p1 p2 : Polarity) :
    deonticConflict .NOT_DUTY p1 .MAY p2 = false := by
  cases p1 <;> cases p2 <;> rfl

theorem may_assert_compatible (p1 p2 : Polarity) :
    deonticConflict .MAY p1 .ASSERT p2 = false := by
  cases p1 <;> cases p2 <;> rfl

theorem assert_same_polarity_consistent (p : Polarity) :
    deonticConflict .ASSERT p .ASSERT p = false := by
  cases p <;> rfl

theorem assert_opposite_polarity_conflict :
    deonticConflict .ASSERT .AFF .ASSERT .NEG = true := by
  rfl

theorem dutyBridge_must_assertNeg (p : Polarity) :
    deonticConflict .MUST p .ASSERT .NEG = true := by
  cases p <;> rfl

theorem dutyBridge_mustNot_assertAff (p : Polarity) :
    deonticConflict .MUST_NOT p .ASSERT .AFF = true := by
  cases p <;> rfl

theorem partOf_excluded_from_inheritance (e : HierarchyEdge) (h : e.relation = .part_of) :
    isInheritanceEdge e = false := by
  simp [isInheritanceEdge, h]

theorem disjoint_excluded_from_inheritance (e : HierarchyEdge) (h : e.relation = .disjoint) :
    isInheritanceEdge e = false := by
  simp [isInheritanceEdge, h]

theorem partOf_adds_no_inheritance_neighbors (e : HierarchyEdge) (rest : List HierarchyEdge) (node : String)
    (h : e.relation = .part_of) :
    stepInheritanceNeighbors (e :: rest) node = stepInheritanceNeighbors rest node := by
  simp [stepInheritanceNeighbors, h]

theorem verdict_sat_when_no_contradictions :
    verdictOf [] = .SAT := by
  rfl

theorem verdict_unsat_when_contradiction (c : Contradiction) (rest : List Contradiction) :
    verdictOf (c :: rest) = .UNSAT := by
  rfl

end DocSemanticVerify
