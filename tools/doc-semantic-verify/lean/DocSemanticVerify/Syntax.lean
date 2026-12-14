namespace DocSemanticVerify

inductive Lang where
  | en
  | ja
  deriving DecidableEq, Repr, BEq

def Lang.toWire : Lang → String
  | .en => "en"
  | .ja => "ja"

def Lang.other : Lang → Lang
  | .en => .ja
  | .ja => .en

inductive Provenance where
  | proved
  | mechanical
  | ledger
  deriving DecidableEq, Repr, BEq

def Provenance.toWire : Provenance → String
  | .proved => "proved"
  | .mechanical => "mechanical"
  | .ledger => "ledger"

inductive Polarity where
  | AFF
  | NEG
  deriving DecidableEq, Repr, BEq

def Polarity.toWire : Polarity → String
  | .AFF => "AFF"
  | .NEG => "NEG"

inductive DeonticModality where
  | ASSERT
  | MUST
  | MUST_NOT
  | NOT_DUTY
  | MAY
  | SHOULD
  deriving DecidableEq, Repr, BEq

def DeonticModality.toWire : DeonticModality → String
  | .ASSERT => "ASSERT"
  | .MUST => "MUST"
  | .MUST_NOT => "MUST_NOT"
  | .NOT_DUTY => "NOT_DUTY"
  | .MAY => "MAY"
  | .SHOULD => "SHOULD"

inductive AllowedPredicate where
  | depends_on
  | uses
  | enforces
  | preserves
  | resets
  | drops
  | holds_lock
  | executes
  | produces
  | contains
  | supports
  | requires
  | permits
  | forbids
  | is_a
  | equiv
  | part_of
  | disjoint
  deriving DecidableEq, Repr, BEq

def AllowedPredicate.toWire : AllowedPredicate → String
  | .depends_on => "depends_on"
  | .uses => "uses"
  | .enforces => "enforces"
  | .preserves => "preserves"
  | .resets => "resets"
  | .drops => "drops"
  | .holds_lock => "holds_lock"
  | .executes => "executes"
  | .produces => "produces"
  | .contains => "contains"
  | .supports => "supports"
  | .requires => "requires"
  | .permits => "permits"
  | .forbids => "forbids"
  | .is_a => "is_a"
  | .equiv => "equiv"
  | .part_of => "part_of"
  | .disjoint => "disjoint"

inductive HierarchyRelation where
  | is_a
  | equiv
  | part_of
  | disjoint
  deriving DecidableEq, Repr, BEq

def HierarchyRelation.toWire : HierarchyRelation → String
  | .is_a => "is_a"
  | .equiv => "equiv"
  | .part_of => "part_of"
  | .disjoint => "disjoint"

inductive DropReason where
  | EXAMPLE_SINGLE_SENTENCE
  | EXAMPLE_PARAGRAPH_CARRYOVER
  | CONTEXT_DEPENDENT_RESERVED
  | UNMATCHED_PATTERN
  | OUT_OF_VOCABULARY
  deriving DecidableEq, Repr, BEq

def DropReason.toWire : DropReason → String
  | .EXAMPLE_SINGLE_SENTENCE => "EXAMPLE_SINGLE_SENTENCE"
  | .EXAMPLE_PARAGRAPH_CARRYOVER => "EXAMPLE_PARAGRAPH_CARRYOVER"
  | .CONTEXT_DEPENDENT_RESERVED => "CONTEXT_DEPENDENT_RESERVED"
  | .UNMATCHED_PATTERN => "UNMATCHED_PATTERN"
  | .OUT_OF_VOCABULARY => "OUT_OF_VOCABULARY"

structure SourceDocument where
  path : String
  lang : Lang
  sha256 : String
  deriving DecidableEq, Repr, BEq

structure Evidence where
  file : String
  line : Nat
  quote : String
  deriving DecidableEq, Repr, BEq

def Evidence.location (e : Evidence) : String :=
  s!"{e.file}:{e.line}"

structure SemanticClaim where
  id : String
  lang : Lang
  subject : String
  predicate : AllowedPredicate
  object : String
  polarity : Polarity
  modality : DeonticModality
  provenance : Provenance
  isProved : Bool
  evidence : Evidence
  deriving DecidableEq, Repr, BEq

structure HierarchyEdge where
  id : String
  relation : HierarchyRelation
  source : String
  target : String
  lang : Lang
  provenance : Provenance
  evidence : Evidence
  deriving DecidableEq, Repr, BEq

structure ParityWarning where
  id : String
  presentLang : Lang
  missingLang : Lang
  claimId : String
  message : String
  evidence : Evidence
  deriving DecidableEq, Repr, BEq

structure DroppedDiagnostic where
  id : String
  lang : Lang
  reason : DropReason
  evidence : Evidence
  deriving DecidableEq, Repr, BEq

structure DocumentPairIR where
  schemaVersion : String
  sources : List SourceDocument
  claims : List SemanticClaim
  hierarchyEdges : List HierarchyEdge
  parityWarnings : List ParityWarning
  droppedDiagnostics : List DroppedDiagnostic
  deriving DecidableEq, Repr, BEq

inductive VerdictStatus where
  | SAT
  | UNSAT
  deriving DecidableEq, Repr, BEq

def VerdictStatus.toWire : VerdictStatus → String
  | .SAT => "SAT"
  | .UNSAT => "UNSAT"

structure Contradiction where
  kind : String
  message : String
  claim1Id : String
  lang1 : Lang
  evidence1 : Evidence
  claim2Id : String
  lang2 : Lang
  evidence2 : Evidence
  deriving DecidableEq, Repr, BEq

structure SolverReport where
  status : VerdictStatus
  contradictions : List Contradiction
  parityWarnings : List ParityWarning
  deriving DecidableEq, Repr, BEq

end DocSemanticVerify
