-- SPDX-License-Identifier: Apache-2.0
import ItfCache.Funs

/-!
Where `xtask itf-cache fetch` looks next for the traces that are missing (#4084).

`SourceHolds` states for each verdict the situation that #4084 gives it: the S3 bucket is the
primary source, the read-only mirror replaces it when it is not available, `--offline` forbids both,
and a complete cache needs neither. `Answered` states what the answer of a source changes. The loop
of `run_fetch` applies the extracted `advance` to the facts and asks for the next verdict, so
`step_makes_progress` shows that it ends, and the three theorems after it give its next verdict.

The facts of the start, among them the health probe, the requests, and the hash check of each trace
are not extracted. `itf_cache_fetch_boundary.qnt` is replayed on the whole command, and
`tests/itf_cache_remote.rs` covers objects with other content.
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

/-- The facts `n` after the source that `v` names has answered: that source is used up, the other one
and `--offline` stay, and `complete` says whether traces are still missing. -/
def Answered (f : SourceFacts) (v : SourceVerdict) (complete : Bool) (n : SourceFacts) : Prop :=
  n.already_local = complete ∧ n.offline = f.offline ∧
  (n.s3_available = true ↔ f.s3_available = true ∧ v ≠ .FetchS3) ∧
  (n.mirror_available = true ↔ f.mirror_available = true ∧ v ≠ .FetchMirror)

/-- `advance` gives exactly the facts after the answer, for all facts and verdicts. -/
theorem advance_iff (f n : SourceFacts) (v : SourceVerdict) (complete : Bool) :
    advance f v complete = ok n ↔ Answered f v complete n := by
  obtain ⟨already, offline, s3, mirror⟩ := f
  obtain ⟨already', offline', s3', mirror'⟩ := n
  cases v <;> cases s3 <;> cases mirror <;> cases s3' <;> cases mirror' <;>
    simp [advance, Answered, eq_comm]

/-- The number of sources that can still be asked. -/
def sourcesLeft (f : SourceFacts) : Nat := f.s3_available.toNat + f.mirror_available.toNat

/-- Each request uses up one source, so a fetch asks at most two. -/
theorem step_makes_progress (f n : SourceFacts) (v : SourceVerdict) (complete : Bool)
    (chosen : source_verdict f = ok v) (asks : v = .FetchS3 ∨ v = .FetchMirror)
    (next : advance f v complete = ok n) : sourcesLeft n + 1 = sourcesLeft f := by
  obtain ⟨already, offline, s3, mirror⟩ := f
  cases already <;> cases offline <;> cases s3 <;> cases mirror <;>
    simp_all [source_verdict]
  all_goals
    subst chosen
    simp only [advance, ok.injEq] at next
    subst next
    simp_all [sourcesLeft]

/-- The loop ends with success as soon as nothing is missing. -/
theorem complete_ends (f n : SourceFacts) (v : SourceVerdict) (next : advance f v true = ok n) :
    source_verdict n = ok .NoOp := by
  rw [advance_iff] at next
  rw [source_verdict_iff]
  exact next.1

/-- A bucket that leaves a gap leads to the mirror, and to a failure when there is no mirror. -/
theorem partial_bucket_leads_to_mirror (f n : SourceFacts)
    (chosen : source_verdict f = ok .FetchS3) (next : advance f .FetchS3 false = ok n) :
    source_verdict n = ok (if f.mirror_available then .FetchMirror else .FailMissing) := by
  obtain ⟨already, offline, s3, mirror⟩ := f
  cases already <;> cases offline <;> cases s3 <;> cases mirror <;>
    simp_all [source_verdict, advance] <;> subst next <;> simp

/-- A mirror that leaves a gap is the last source, so the loop fails. -/
theorem partial_mirror_fails (f n : SourceFacts)
    (chosen : source_verdict f = ok .FetchMirror) (next : advance f .FetchMirror false = ok n) :
    source_verdict n = ok .FailMissing := by
  obtain ⟨already, offline, s3, mirror⟩ := f
  cases already <;> cases offline <;> cases s3 <;> cases mirror <;>
    simp_all [source_verdict, advance]
  subst next
  simp

end itf_cache_domain.FetchSource
