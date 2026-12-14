import Lean.Data.Json
import DocSemanticVerify.Syntax

namespace DocSemanticVerify

open Lean

private def requireNonEmptyString (obj : Json) (field : String) : Except String String := do
  let val ← obj.getObjValAs? String field
  if val.isEmpty then
    .error s!"field '{field}' must be a non-empty string"
  else
    .ok val

private def checkAllowedKeys (obj : Json) (allowed : List String) (ctx : String) : Except String Unit := do
  match obj with
  | .obj kv =>
      for (k, _) in kv.toList do
        if !(allowed.contains k) then
          throw s!"{ctx}: unexpected property '{k}'"
      .ok ()
  | _ => .error s!"{ctx}: expected JSON object"

private def getOptionalList [FromJson α] (obj : Json) (field : String) : Except String (List α) := do
  match obj.getObjVal? field with
  | .error _ => .ok []
  | .ok val =>
      let arr ← fromJson? (α := Array α) val
      .ok arr.toList

instance : FromJson Lang where
  fromJson? j := do
    let s ← fromJson? (α := String) j
    match s with
    | "en" => .ok .en
    | "ja" => .ok .ja
    | other => .error s!"unknown Lang: '{other}'"

instance : FromJson Provenance where
  fromJson? j := do
    let s ← fromJson? (α := String) j
    match s with
    | "proved" => .ok .proved
    | "mechanical" => .ok .mechanical
    | "ledger" => .ok .ledger
    | other => .error s!"unknown Provenance: '{other}'"

instance : FromJson Polarity where
  fromJson? j := do
    let s ← fromJson? (α := String) j
    match s with
    | "AFF" => .ok .AFF
    | "NEG" => .ok .NEG
    | other => .error s!"unknown Polarity: '{other}'"

instance : FromJson DeonticModality where
  fromJson? j := do
    let s ← fromJson? (α := String) j
    match s with
    | "ASSERT" => .ok .ASSERT
    | "MUST" => .ok .MUST
    | "MUST_NOT" => .ok .MUST_NOT
    | "NOT_DUTY" => .ok .NOT_DUTY
    | "MAY" => .ok .MAY
    | "SHOULD" => .ok .SHOULD
    | other => .error s!"unknown DeonticModality: '{other}'"

instance : FromJson AllowedPredicate where
  fromJson? j := do
    let s ← fromJson? (α := String) j
    match s with
    | "depends_on" => .ok .depends_on
    | "uses" => .ok .uses
    | "enforces" => .ok .enforces
    | "preserves" => .ok .preserves
    | "resets" => .ok .resets
    | "drops" => .ok .drops
    | "holds_lock" => .ok .holds_lock
    | "executes" => .ok .executes
    | "produces" => .ok .produces
    | "contains" => .ok .contains
    | "supports" => .ok .supports
    | "requires" => .ok .requires
    | "permits" => .ok .permits
    | "forbids" => .ok .forbids
    | "is_a" => .ok .is_a
    | "equiv" => .ok .equiv
    | "part_of" => .ok .part_of
    | "disjoint" => .ok .disjoint
    | other => .error s!"unknown AllowedPredicate: '{other}'"

instance : FromJson HierarchyRelation where
  fromJson? j := do
    let s ← fromJson? (α := String) j
    match s with
    | "is_a" => .ok .is_a
    | "equiv" => .ok .equiv
    | "part_of" => .ok .part_of
    | "disjoint" => .ok .disjoint
    | other => .error s!"unknown HierarchyRelation: '{other}'"

instance : FromJson DropReason where
  fromJson? j := do
    let s ← fromJson? (α := String) j
    match s with
    | "EXAMPLE_SINGLE_SENTENCE" => .ok .EXAMPLE_SINGLE_SENTENCE
    | "EXAMPLE_PARAGRAPH_CARRYOVER" => .ok .EXAMPLE_PARAGRAPH_CARRYOVER
    | "CONTEXT_DEPENDENT_RESERVED" => .ok .CONTEXT_DEPENDENT_RESERVED
    | "UNMATCHED_PATTERN" => .ok .UNMATCHED_PATTERN
    | "OUT_OF_VOCABULARY" => .ok .OUT_OF_VOCABULARY
    | other => .error s!"unknown DropReason: '{other}'"

private def isLowerHexChar (c : Char) : Bool :=
  ('0' ≤ c && c ≤ '9') || ('a' ≤ c && c ≤ 'f')

private def isValidSha256 (s : String) : Bool :=
  s.length == 64 && s.toList.all isLowerHexChar

instance : FromJson SourceDocument where
  fromJson? j := do
    checkAllowedKeys j ["path", "lang", "sha256"] "SourceDocument"
    let path ← requireNonEmptyString j "path"
    let lang ← j.getObjValAs? Lang "lang"
    let sha256 ← requireNonEmptyString j "sha256"
    if !isValidSha256 sha256 then
      throw s!"SourceDocument '{path}': 'sha256' must be 64 lowercase hexadecimal characters"
    .ok { path, lang, sha256 }

instance : FromJson Evidence where
  fromJson? j := do
    checkAllowedKeys j ["file", "line", "quote"] "Evidence"
    let file ← requireNonEmptyString j "file"
    let line ← j.getObjValAs? Nat "line"
    if line == 0 then
      throw "Evidence: 'line' must be >= 1"
    let quote ← requireNonEmptyString j "quote"
    .ok { file, line, quote }

instance : FromJson SemanticClaim where
  fromJson? j := do
    checkAllowedKeys j
      ["id", "lang", "subject", "predicate", "object", "polarity", "modality", "provenance", "is_proved", "evidence"]
      "SemanticClaim"
    let id ← requireNonEmptyString j "id"
    let lang ← j.getObjValAs? Lang "lang"
    let subject ← requireNonEmptyString j "subject"
    let predicate ← j.getObjValAs? AllowedPredicate "predicate"
    let object ← requireNonEmptyString j "object"
    let polarity ← j.getObjValAs? Polarity "polarity"
    let modality ← j.getObjValAs? DeonticModality "modality"
    if modality != .ASSERT && polarity == .NEG then
      throw s!"SemanticClaim '{id}': polarity 'NEG' is only valid with modality 'ASSERT' (got '{modality.toWire}')"
    let provenance ← j.getObjValAs? Provenance "provenance"
    let isProved ← j.getObjValAs? Bool "is_proved"
    if provenance == .ledger && isProved then
      throw s!"SemanticClaim '{id}': ledger provenance must keep is_proved=false"
    let evidence ← j.getObjValAs? Evidence "evidence"
    .ok { id, lang, subject, predicate, object, polarity, modality, provenance, isProved, evidence }

instance : FromJson HierarchyEdge where
  fromJson? j := do
    checkAllowedKeys j
      ["id", "relation", "source", "target", "lang", "provenance", "evidence"]
      "HierarchyEdge"
    let id ← requireNonEmptyString j "id"
    let relation ← j.getObjValAs? HierarchyRelation "relation"
    let source ← requireNonEmptyString j "source"
    let target ← requireNonEmptyString j "target"
    let lang ← j.getObjValAs? Lang "lang"
    let provenance ← j.getObjValAs? Provenance "provenance"
    let evidence ← j.getObjValAs? Evidence "evidence"
    .ok { id, relation, source, target, lang, provenance, evidence }

instance : FromJson ParityWarning where
  fromJson? j := do
    checkAllowedKeys j
      ["id", "present_lang", "missing_lang", "claim_id", "message", "evidence"]
      "ParityWarning"
    let id ← requireNonEmptyString j "id"
    let presentLang ← j.getObjValAs? Lang "present_lang"
    let missingLang ← j.getObjValAs? Lang "missing_lang"
    let claimId ← requireNonEmptyString j "claim_id"
    let message ← requireNonEmptyString j "message"
    let evidence ← j.getObjValAs? Evidence "evidence"
    .ok { id, presentLang, missingLang, claimId, message, evidence }

instance : FromJson DroppedDiagnostic where
  fromJson? j := do
    checkAllowedKeys j ["id", "lang", "reason", "evidence"] "DroppedDiagnostic"
    let id ← requireNonEmptyString j "id"
    let lang ← j.getObjValAs? Lang "lang"
    let reason ← j.getObjValAs? DropReason "reason"
    let evidence ← j.getObjValAs? Evidence "evidence"
    .ok { id, lang, reason, evidence }

instance : FromJson DocumentPairIR where
  fromJson? j := do
    checkAllowedKeys j
      ["schema_version", "sources", "claims", "hierarchy_edges", "parity_warnings", "dropped_diagnostics"]
      "DocumentPairIR"
    let schemaVersion ← requireNonEmptyString j "schema_version"
    let sourcesArr ← j.getObjValAs? (Array SourceDocument) "sources"
    if sourcesArr.isEmpty then
      throw "DocumentPairIR: 'sources' must contain at least one source document"
    let claimsArr ← j.getObjValAs? (Array SemanticClaim) "claims"
    let claims := claimsArr.toList
    let mut seenClaimIds : List String := []
    for c in claims do
      if seenClaimIds.contains c.id then
        throw s!"DocumentPairIR: duplicate claim id '{c.id}'"
      seenClaimIds := c.id :: seenClaimIds
    let hierarchyEdges ← getOptionalList (α := HierarchyEdge) j "hierarchy_edges"
    let mut seenEdgeIds : List String := []
    for e in hierarchyEdges do
      if seenEdgeIds.contains e.id then
        throw s!"DocumentPairIR: duplicate hierarchy_edge id '{e.id}'"
      seenEdgeIds := e.id :: seenEdgeIds
    let parityWarnings ← getOptionalList (α := ParityWarning) j "parity_warnings"
    let droppedDiagnostics ← getOptionalList (α := DroppedDiagnostic) j "dropped_diagnostics"
    .ok {
      schemaVersion
      sources := sourcesArr.toList
      claims
      hierarchyEdges
      parityWarnings
      droppedDiagnostics
    }

def decodeDocumentPairIR (raw : String) : Except String DocumentPairIR := do
  let json ← Json.parse raw
  fromJson? json

end DocSemanticVerify
