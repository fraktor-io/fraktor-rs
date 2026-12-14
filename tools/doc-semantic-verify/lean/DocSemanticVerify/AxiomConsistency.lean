import DocSemanticVerify.Syntax
import DocSemanticVerify.Invariants
import DocSemanticVerify.Solver

namespace DocSemanticVerify

private def witnessSources : List SourceDocument := [
  {
    path := "website/docs/common/architecture.md"
    lang := .en
    sha256 := "0000000000000000000000000000000000000000000000000000000000000001"
  },
  {
    path := "website/docs/common/architecture.ja.md"
    lang := .ja
    sha256 := "0000000000000000000000000000000000000000000000000000000000000002"
  }
]

/-- Constructive model witness demonstrating that all domain axioms, deontic rules,
hierarchy rules (`is_a`, `part_of`, `disjoint`), and bilingual parity checks are jointly satisfiable. -/
def witnessIR : DocumentPairIR := {
  schemaVersion := "1.0.0"
  sources := witnessSources
  claims := [
    {
      id := "c_en_no_std"
      lang := .en
      subject := "actor_kernel"
      predicate := .depends_on
      object := "std_library"
      polarity := .AFF
      modality := .MUST_NOT
      provenance := .mechanical
      isProved := false
      evidence := {
        file := "website/docs/common/architecture.md"
        line := 2
        quote := "`fraktor-actor-kernel` must not depend on `std`."
      }
    },
    {
      id := "c_ja_no_std"
      lang := .ja
      subject := "actor_kernel"
      predicate := .depends_on
      object := "std_library"
      polarity := .AFF
      modality := .MUST_NOT
      provenance := .mechanical
      isProved := false
      evidence := {
        file := "website/docs/common/architecture.ja.md"
        line := 2
        quote := "`fraktor-actor-kernel` は `std` に依存してはならない。"
      }
    },
    {
      id := "c_en_not_duty"
      lang := .en
      subject := "actor_adaptor"
      predicate := .supports
      object := "no_std"
      polarity := .AFF
      modality := .NOT_DUTY
      provenance := .mechanical
      isProved := false
      evidence := {
        file := "website/docs/common/architecture.md"
        line := 3
        quote := "`fraktor-actor-adaptor` need not support `no_std`."
      }
    },
    {
      id := "c_ja_not_duty"
      lang := .ja
      subject := "actor_adaptor"
      predicate := .supports
      object := "no_std"
      polarity := .AFF
      modality := .NOT_DUTY
      provenance := .mechanical
      isProved := false
      evidence := {
        file := "website/docs/common/architecture.ja.md"
        line := 3
        quote := "`fraktor-actor-adaptor` は `no_std` をサポートする必要はない。"
      }
    },
    {
      id := "c_en_may"
      lang := .en
      subject := "actor_adaptor"
      predicate := .supports
      object := "no_std"
      polarity := .AFF
      modality := .MAY
      provenance := .mechanical
      isProved := false
      evidence := {
        file := "website/docs/common/architecture.md"
        line := 4
        quote := "`fraktor-actor-adaptor` may support `no_std`."
      }
    },
    {
      id := "c_ja_may"
      lang := .ja
      subject := "actor_adaptor"
      predicate := .supports
      object := "no_std"
      polarity := .AFF
      modality := .MAY
      provenance := .mechanical
      isProved := false
      evidence := {
        file := "website/docs/common/architecture.ja.md"
        line := 4
        quote := "`fraktor-actor-adaptor` は `no_std` をサポートしてもよい。"
      }
    }
  ]
  hierarchyEdges := [
    {
      id := "h_part_of"
      relation := .part_of
      source := "actor_kernel"
      target := "actor_system"
      lang := .en
      provenance := .mechanical
      evidence := {
        file := "website/docs/common/architecture.md"
        line := 5
        quote := "`fraktor-actor-kernel` is part of `ActorSystem`."
      }
    },
    {
      id := "h_disjoint"
      relation := .disjoint
      source := "actor_kernel"
      target := "actor_adaptor"
      lang := .en
      provenance := .mechanical
      evidence := {
        file := "website/docs/common/architecture.md"
        line := 6
        quote := "`fraktor-actor-kernel` is disjoint from `fraktor-actor-adaptor`."
      }
    }
  ]
  parityWarnings := []
  droppedDiagnostics := []
}

theorem axioms_consistent : (solve witnessIR).status = .SAT := by
  decide

theorem witness_zero_contradictions : (solve witnessIR).contradictions = [] := by
  decide

theorem witness_zero_parity_warnings : (solve witnessIR).parityWarnings = [] := by
  decide

def crossLingualConflictIR : DocumentPairIR := {
  schemaVersion := "1.0.0"
  sources := witnessSources
  claims := [
    {
      id := "c_en"
      lang := .en
      subject := "actor_kernel"
      predicate := .depends_on
      object := "std_library"
      polarity := .AFF
      modality := .MUST_NOT
      provenance := .mechanical
      isProved := false
      evidence := {
        file := "website/docs/common/architecture.md"
        line := 2
        quote := "`fraktor-actor-kernel` must not depend on `std`."
      }
    },
    {
      id := "c_ja"
      lang := .ja
      subject := "actor_kernel"
      predicate := .depends_on
      object := "std_library"
      polarity := .AFF
      modality := .ASSERT
      provenance := .mechanical
      isProved := false
      evidence := {
        file := "website/docs/common/architecture.ja.md"
        line := 2
        quote := "`fraktor-actor-kernel` は `std` に依存する。"
      }
    }
  ]
  hierarchyEdges := []
  parityWarnings := []
  droppedDiagnostics := []
}

theorem crossLingual_contradiction_detected : (solve crossLingualConflictIR).status = .UNSAT := by
  decide

def asymmetricParityIR : DocumentPairIR := {
  schemaVersion := "1.0.0"
  sources := witnessSources
  claims := [
    {
      id := "c_en_only"
      lang := .en
      subject := "kernel_domain"
      predicate := .enforces
      object := "pekko_v2_semantics"
      polarity := .AFF
      modality := .ASSERT
      provenance := .mechanical
      isProved := false
      evidence := {
        file := "website/docs/common/architecture.md"
        line := 7
        quote := "`fraktor-actor-kernel-domain` enforces Pekko v2.0.0 semantics."
      }
    }
  ]
  hierarchyEdges := []
  parityWarnings := []
  droppedDiagnostics := []
}

theorem asymmetric_parity_is_sat_with_warning :
    (solve asymmetricParityIR).status = .SAT ∧ (solve asymmetricParityIR).parityWarnings.length = 1 := by
  decide

end DocSemanticVerify
