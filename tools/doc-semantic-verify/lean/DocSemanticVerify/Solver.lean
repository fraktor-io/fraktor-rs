import Lean.Data.Json
import DocSemanticVerify.Syntax
import DocSemanticVerify.Invariants

namespace DocSemanticVerify

open Lean

private def unorderedPairs : List α → List (α × α)
  | [] => []
  | x :: xs => (xs.map (fun y => (x, y))) ++ unorderedPairs xs

private def checkDirectPair (c1 c2 : SemanticClaim) : List Contradiction :=
  let cross := c1.lang != c2.lang
  let directConflicts :=
    if c1.subject == c2.subject && c1.predicate == c2.predicate && c1.object == c2.object
        && deonticConflict c1.modality c1.polarity c2.modality c2.polarity then
      let kind :=
        if isDutyBridgePair c1.modality c1.polarity c2.modality c2.polarity then
          if cross then "CROSS_LINGUAL_DUTY_BRIDGE" else "DUTY_BRIDGE_CONFLICT"
        else
          if cross then "CROSS_LINGUAL_CONFLICT" else "SAME_LANG_CONFLICT"
      let msg :=
        s!"{kind}: ({c1.subject}, {c1.predicate.toWire}, {c1.object}) " ++
        s!"[{c1.lang.toWire} {c1.modality.toWire}/{c1.polarity.toWire} at {c1.evidence.location}] " ++
        s!"conflicts with [{c2.lang.toWire} {c2.modality.toWire}/{c2.polarity.toWire} at {c2.evidence.location}]"
      [{
        kind
        message := msg
        claim1Id := c1.id
        lang1 := c1.lang
        evidence1 := c1.evidence
        claim2Id := c2.id
        lang2 := c2.lang
        evidence2 := c2.evidence
      }]
    else
      []
  let axiomConflicts :=
    match domainAxiomConflict c1 c2 with
    | none => []
    | some ruleName =>
        let kind := if cross then "CROSS_LINGUAL_DOMAIN_AXIOM" else "DOMAIN_AXIOM_CONFLICT"
        let msg :=
          s!"{kind} ({ruleName}): {c1.id} [{c1.lang.toWire} at {c1.evidence.location}] " ++
          s!"conflicts with {c2.id} [{c2.lang.toWire} at {c2.evidence.location}]"
        [{
          kind
          message := msg
          claim1Id := c1.id
          lang1 := c1.lang
          evidence1 := c1.evidence
          claim2Id := c2.id
          lang2 := c2.lang
          evidence2 := c2.evidence
        }]
  directConflicts ++ axiomConflicts

private def checkHierarchyPair (edges : List HierarchyEdge) (c1 c2 : SemanticClaim) : List Contradiction :=
  if c1.subject == c2.subject || c1.predicate != c2.predicate || c1.object != c2.object then
    []
  else if !deonticConflict c1.modality c1.polarity c2.modality c2.polarity then
    []
  else
    let subToSup := strictlyReachableInheritance edges c1.subject c2.subject
    let supToSub := strictlyReachableInheritance edges c2.subject c1.subject
    if subToSup || supToSub then
      let kind := if c1.lang != c2.lang then "CROSS_LINGUAL_HIERARCHY" else "HIERARCHY_CONFLICT"
      let msg :=
        s!"{kind}: inherited conflict between {c1.subject} [{c1.evidence.location}] " ++
        s!"and {c2.subject} [{c2.evidence.location}] on {c1.predicate.toWire} {c1.object}"
      [{
        kind
        message := msg
        claim1Id := c1.id
        lang1 := c1.lang
        evidence1 := c1.evidence
        claim2Id := c2.id
        lang2 := c2.lang
        evidence2 := c2.evidence
      }]
    else
      []

private def checkCircularHierarchy (edges : List HierarchyEdge) : List Contradiction :=
  edges.foldr
    (fun e acc =>
      match e.relation with
      | .is_a =>
          let witness? : Option HierarchyEdge :=
            if e.source == e.target then
              some e
            else
              findReachableIsAEdge edges e.target e.source
          match witness? with
          | some w =>
              let msg :=
                if w.id == e.id then
                  s!"CIRCULAR_HIERARCHY: self-cycle {e.source} is_a {e.target} at {e.evidence.location}"
                else
                  s!"CIRCULAR_HIERARCHY: cycle through {e.source} is_a {e.target} [{e.evidence.location}] " ++
                  s!"and {w.source} is_a {w.target} [{w.evidence.location}]"
              {
                kind := "CIRCULAR_HIERARCHY"
                message := msg
                claim1Id := e.id
                lang1 := e.lang
                evidence1 := e.evidence
                claim2Id := w.id
                lang2 := w.lang
                evidence2 := w.evidence
              } :: acc
          | none => acc
      | _ => acc)
    []

private def checkDisjointEdges (edges : List HierarchyEdge) : List Contradiction :=
  edges.foldr
    (fun e acc =>
      match e.relation with
      | .disjoint =>
          let witness? : Option HierarchyEdge :=
            if e.source == e.target then
              some e
            else
              match findReachableInheritanceEdge edges e.source e.target with
              | some w => some w
              | none => findReachableInheritanceEdge edges e.target e.source
          match witness? with
          | some w =>
              let msg :=
                if w.id == e.id then
                  s!"DISJOINT_CONFLICT: {e.source} and {e.target} are disjoint at {e.evidence.location}"
                else
                  s!"DISJOINT_CONFLICT: {e.source} and {e.target} are disjoint [{e.evidence.location}] " ++
                  s!"but connected via {w.id} [{w.evidence.location}]"
              {
                kind := "DISJOINT_CONFLICT"
                message := msg
                claim1Id := e.id
                lang1 := e.lang
                evidence1 := e.evidence
                claim2Id := w.id
                lang2 := w.lang
                evidence2 := w.evidence
              } :: acc
          | none => acc
      | _ => acc)
    []

private def hasCounterpart (claims : List SemanticClaim) (c : SemanticClaim) : Bool :=
  claims.any (fun other =>
    other.lang == c.lang.other
      && other.subject == c.subject
      && other.predicate == c.predicate
      && other.object == c.object
      && other.polarity == c.polarity
      && other.modality == c.modality)

private def isClaimContradiction (ct : Contradiction) : Bool :=
  ct.kind != "CIRCULAR_HIERARCHY" && ct.kind != "DISJOINT_CONFLICT"

private def isInvolvedInContradiction (contradictions : List Contradiction) (claimId : String) : Bool :=
  contradictions.any (fun ct => isClaimContradiction ct && (ct.claim1Id == claimId || ct.claim2Id == claimId))

def computeParityWarnings (ir : DocumentPairIR) (contradictions : List Contradiction) : List ParityWarning :=
  let hasEn := ir.sources.any (fun s => s.lang == .en)
  let hasJa := ir.sources.any (fun s => s.lang == .ja)
  if !(hasEn && hasJa) then
    ir.parityWarnings
  else
    ir.claims.foldl
      (fun acc c =>
        let alreadyWarned := acc.any (fun w => w.claimId == c.id)
        if alreadyWarned || hasCounterpart ir.claims c || isInvolvedInContradiction contradictions c.id then
          acc
        else
          let warning : ParityWarning := {
            id := s!"parity_{c.id}"
            presentLang := c.lang
            missingLang := c.lang.other
            claimId := c.id
            message :=
              s!"PARITY_WARNING: claim '{c.id}' ({c.subject} {c.predicate.toWire} {c.object}) " ++
              s!"in {c.lang.toWire} ({c.evidence.location}) has no matching {c.lang.other.toWire} counterpart"
            evidence := c.evidence
          }
          acc ++ [warning])
      ir.parityWarnings

def solve (ir : DocumentPairIR) : SolverReport :=
  let pairs := unorderedPairs ir.claims
  let direct := pairs.foldr (fun (c1, c2) acc => checkDirectPair c1 c2 ++ acc) []
  let hierarchy := pairs.foldr (fun (c1, c2) acc => checkHierarchyPair ir.hierarchyEdges c1 c2 ++ acc) []
  let cycles := checkCircularHierarchy ir.hierarchyEdges
  let disjoints := checkDisjointEdges ir.hierarchyEdges
  let contradictions := direct ++ hierarchy ++ cycles ++ disjoints
  let parityWarnings := computeParityWarnings ir contradictions
  {
    status := verdictOf contradictions
    contradictions
    parityWarnings
  }

theorem solve_status_sat_iff_no_contradictions (ir : DocumentPairIR) :
    (solve ir).status = .SAT ↔ (solve ir).contradictions = [] := by
  unfold solve verdictOf
  cases h : ((unorderedPairs ir.claims).foldr (fun x acc => checkDirectPair x.1 x.2 ++ acc) [] ++
      (unorderedPairs ir.claims).foldr (fun x acc => checkHierarchyPair ir.hierarchyEdges x.1 x.2 ++ acc) [] ++
      checkCircularHierarchy ir.hierarchyEdges ++
      checkDisjointEdges ir.hierarchyEdges) with
  | nil => simp
  | cons _ _ => simp

private def evidenceToJson (e : Evidence) : Json :=
  Json.mkObj [
    ("file", Json.str e.file),
    ("line", Json.num e.line),
    ("quote", Json.str e.quote),
    ("location", Json.str e.location)
  ]

private def contradictionToJson (c : Contradiction) : Json :=
  Json.mkObj [
    ("kind", Json.str c.kind),
    ("message", Json.str c.message),
    ("claim1_id", Json.str c.claim1Id),
    ("lang1", Json.str c.lang1.toWire),
    ("location1", Json.str c.evidence1.location),
    ("evidence1", evidenceToJson c.evidence1),
    ("claim2_id", Json.str c.claim2Id),
    ("lang2", Json.str c.lang2.toWire),
    ("location2", Json.str c.evidence2.location),
    ("evidence2", evidenceToJson c.evidence2)
  ]

private def parityWarningToJson (w : ParityWarning) : Json :=
  Json.mkObj [
    ("id", Json.str w.id),
    ("present_lang", Json.str w.presentLang.toWire),
    ("missing_lang", Json.str w.missingLang.toWire),
    ("claim_id", Json.str w.claimId),
    ("message", Json.str w.message),
    ("location", Json.str w.evidence.location),
    ("evidence", evidenceToJson w.evidence)
  ]

def reportToJson (report : SolverReport) : Json :=
  Json.mkObj [
    ("status", Json.str report.status.toWire),
    ("contradictions", Json.arr (report.contradictions.map contradictionToJson).toArray),
    ("parity_warnings", Json.arr (report.parityWarnings.map parityWarningToJson).toArray)
  ]

end DocSemanticVerify
