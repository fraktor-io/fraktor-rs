-- SPDX-License-Identifier: Apache-2.0
import ItfCache.Funs

/-!
Where `xtask itf-cache fetch` looks next for the traces that are missing (#4084).

`SourceHolds` states for each verdict the situation that #4084 and #4205 give it: the S3 bucket is
the primary source, the read-only mirror replaces it when it is not available, and has the snapshot
of the base commit as well. `--offline` forbids all three, Quint comes last and only when the caller
allows it, and a complete cache needs none of them. `Answered` states what the answer of a source changes. The loop
of `run_fetch` applies the extracted `advance` to the facts and asks for the next verdict, so
`step_makes_progress` shows that it ends, and the theorems after it give its next verdict.

The facts of the start, among them the health probe, the requests, and the hash check of each trace
are not extracted. `itf_cache_fetch_boundary.qnt` is replayed on the whole command, also with a Quint
that writes other bytes, and `tests/itf_cache_remote.rs` covers objects with other content.
-/

open Aeneas Aeneas.Std Result
namespace itf_cache_domain.FetchSource
open fetch_source

/-- Traces are missing and the network may be used. -/
def MayAsk (f : SourceFacts) : Prop := f.already_local = false ∧ f.offline = false

/-- No source on the network is left, or none may be asked. -/
def NoServer (f : SourceFacts) : Prop := f.offline = true ∨
  (f.s3_available = false ∧ f.mirror_available = false ∧ f.seed_available = false)

/-- The situation that a verdict reports. -/
def SourceHolds (f : SourceFacts) : SourceVerdict → Prop
  | .NoOp => f.already_local = true
  | .FetchS3 => MayAsk f ∧ f.s3_available = true
  | .FetchMirror => MayAsk f ∧ f.s3_available = false ∧ f.mirror_available = true
  | .SeedMirror => MayAsk f ∧ f.s3_available = false ∧ f.mirror_available = false ∧
      f.seed_available = true
  | .Generate => f.already_local = false ∧ NoServer f ∧ f.may_generate = true
  | .FailMissing => f.already_local = false ∧ NoServer f ∧ f.may_generate = false

/-- The verdict is `v` exactly in the situation that `v` reports, for all facts. -/
theorem source_verdict_iff (f : SourceFacts) (v : SourceVerdict) :
    source_verdict f = ok v ↔ SourceHolds f v := by
  obtain ⟨already, offline, s3, mirror, seed, generates⟩ := f
  cases already <;> cases offline <;> cases s3 <;> cases mirror <;> cases seed <;> cases generates <;>
    cases v <;> simp [source_verdict, without_a_source, SourceHolds, MayAsk, NoServer]

/-- The facts `n` after the source that `v` names has answered: that source is used up, the other
ones and `--offline` stay, and `complete` says whether traces are still missing. -/
def Answered (f : SourceFacts) (v : SourceVerdict) (complete : Bool) (n : SourceFacts) : Prop :=
  n.already_local = complete ∧ n.offline = f.offline ∧
  (n.s3_available = true ↔ f.s3_available = true ∧ v ≠ .FetchS3) ∧
  (n.mirror_available = true ↔ f.mirror_available = true ∧ v ≠ .FetchMirror) ∧
  (n.seed_available = true ↔ f.seed_available = true ∧ v ≠ .SeedMirror) ∧
  (n.may_generate = true ↔ f.may_generate = true ∧ v ≠ .Generate)

/-- `advance` gives exactly the facts after the answer, for all facts and verdicts. -/
theorem advance_iff (f n : SourceFacts) (v : SourceVerdict) (complete : Bool) :
    advance f v complete = ok n ↔ Answered f v complete n := by
  obtain ⟨already, offline, s3, mirror, seed, generates⟩ := f
  obtain ⟨already', offline', s3', mirror', seed', generates'⟩ := n
  cases v <;> cases s3 <;> cases mirror <;> cases seed <;> cases generates <;> cases s3' <;>
    cases mirror' <;> cases seed' <;> cases generates' <;> simp [advance, Answered, eq_comm]

/-- The number of sources that can still be asked. -/
def sourcesLeft (f : SourceFacts) : Nat := f.s3_available.toNat + f.mirror_available.toNat +
  f.seed_available.toNat + f.may_generate.toNat

/-- Each verdict that does not end the loop uses up one source, so a fetch asks at most four. -/
theorem step_makes_progress (f n : SourceFacts) (v : SourceVerdict) (complete : Bool)
    (chosen : source_verdict f = ok v) (asks : v ≠ .NoOp ∧ v ≠ .FailMissing)
    (next : advance f v complete = ok n) : sourcesLeft n + 1 = sourcesLeft f := by
  obtain ⟨already, offline, s3, mirror, seed, generates⟩ := f
  cases already <;> cases offline <;> cases s3 <;> cases mirror <;> cases seed <;> cases generates <;>
    simp_all [source_verdict, without_a_source]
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

/-- What follows when no server is left: Quint if the caller allows it, and otherwise a failure. -/
def lastResort (f : SourceFacts) : SourceVerdict := if f.may_generate then .Generate else .FailMissing

/-- A bucket that leaves a gap leads to the mirror, and without a mirror to what comes after it. -/
theorem partial_bucket_leads_to_mirror (f n : SourceFacts)
    (chosen : source_verdict f = ok .FetchS3) (next : advance f .FetchS3 false = ok n) :
    source_verdict n = ok (if f.mirror_available then .FetchMirror
      else if f.seed_available then .SeedMirror else lastResort f) := by
  obtain ⟨already, offline, s3, mirror, seed, generates⟩ := f
  cases already <;> cases offline <;> cases s3 <;> cases mirror <;> cases seed <;> cases generates <;>
    simp_all [source_verdict, without_a_source, advance, lastResort] <;> subst next <;> simp

/-- A mirror that leaves a gap leads to the snapshot of the base commit, and without one to the last
resort. Without both the loop fails: no gap is ever accepted. -/
theorem partial_mirror_fails (f n : SourceFacts)
    (chosen : source_verdict f = ok .FetchMirror) (next : advance f .FetchMirror false = ok n) :
    source_verdict n = ok (if f.seed_available then .SeedMirror else lastResort f) := by
  obtain ⟨already, offline, s3, mirror, seed, generates⟩ := f
  cases already <;> cases offline <;> cases s3 <;> cases mirror <;> cases seed <;> cases generates <;>
    simp_all [source_verdict, without_a_source, advance, lastResort] <;> subst next <;> simp

end itf_cache_domain.FetchSource
