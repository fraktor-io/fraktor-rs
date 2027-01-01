-- SPDX-License-Identifier: Apache-2.0
import ItfCache.Funs

/-!
Where `xtask itf-cache fetch` looks next for the traces that are missing (#4084).

`SourceHolds` states for each verdict the situation that #4084 gives it: the S3 bucket is the
primary source, the read-only mirror replaces it when it is not available, `--offline` forbids both,
and a complete cache needs neither. `step_makes_progress` shows that the loop around the verdict
ends, because a source that was asked is not available any more.

The facts themselves, among them the health probe, and the hash check of each trace are not
extracted. The tests of `xtask itf-cache fetch` against local servers cover them.
-/

open Aeneas Aeneas.Std Result
namespace itf_cache_domain.FetchSource
open fetch_source

/-- Traces are missing and the network may be used. -/
def MayAsk (f : SourceFacts) : Prop := f.already_local = false ∧ f.offline = false

/-- The situation that a verdict reports. -/
def SourceHolds (f : SourceFacts) : SourceVerdict → Prop
  | .NoOp => f.already_local = true
  | .FetchS3 => MayAsk f ∧ f.s3_available = true
  | .FetchMirror => MayAsk f ∧ f.s3_available = false ∧ f.mirror_available = true
  | .FailMissing => f.already_local = false ∧
      (f.offline = true ∨ (f.s3_available = false ∧ f.mirror_available = false))

/-- The verdict is `v` exactly in the situation that `v` reports, for all facts. -/
theorem source_verdict_iff (f : SourceFacts) (v : SourceVerdict) :
    source_verdict f = ok v ↔ SourceHolds f v := by
  obtain ⟨already, offline, s3, mirror⟩ := f
  cases already <;> cases offline <;> cases s3 <;> cases mirror <;> cases v <;>
    simp [source_verdict, SourceHolds, MayAsk]

/-- The facts after the source that `v` names has been asked. What is still missing decides
`already_local`. -/
def after (f : SourceFacts) (v : SourceVerdict) (complete : Bool) : SourceFacts :=
  { f with
    already_local := complete
    s3_available := f.s3_available && !(v matches .FetchS3)
    mirror_available := f.mirror_available && !(v matches .FetchMirror) }

/-- The number of sources that can still be asked. -/
def sourcesLeft (f : SourceFacts) : Nat := f.s3_available.toNat + f.mirror_available.toNat

/-- Each request uses up one source, so a fetch asks at most two. -/
theorem step_makes_progress (f : SourceFacts) (v : SourceVerdict) (complete : Bool)
    (chosen : source_verdict f = ok v) (asks : v = .FetchS3 ∨ v = .FetchMirror) :
    sourcesLeft (after f v complete) + 1 = sourcesLeft f := by
  rw [source_verdict_iff] at chosen
  obtain ⟨already, offline, s3, mirror⟩ := f
  rcases asks with rfl | rfl
  · obtain ⟨_, hs3⟩ := chosen
    simp only at hs3
    subst hs3
    cases mirror <;> rfl
  · obtain ⟨_, hs3, hmirror⟩ := chosen
    simp only at hs3 hmirror
    subst hs3 hmirror
    rfl

end itf_cache_domain.FetchSource
