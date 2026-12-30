import StreamDomain.Funs

/-
The pulls, the end of the upstream, and the leaving receiver of `Sink.source`, proved over the extracted
`SourceSinkState` and `SourceSinkEnd` for every number of pulls and both states of each port.

Sources: `source_sink_contract.qnt` in `crates/stream/kernel/specs/interface/` (`aDemandStopsTheTimerTest`,
`theEndReachesTheReceiver`, `aLeaverCancels`) and Apache Pekko v2.0.0, `SourceSink.scala:57-117`.
-/

namespace StreamDomain.Proofs.SourceSink

open Aeneas Aeneas.Std Result fraktor_stream_domain

abbrev Sink := substream.source_sink_state.SourceSinkState

/-- The answers to `pulls` pulls in a row, oldest first. -/
def answers (s : Sink) : Nat → Result (List substream.source_sink_pull.SourceSinkPull)
  | 0 => ok []
  | pulls + 1 => do
    let (s', pull) ← substream.source_sink_state.SourceSinkState.pull s
    let rest ← answers s' pulls
    ok (pull :: rest)

/- Informal: once the source has been pulled, every pull is a later one. Induction on the pulls. -/
theorem pulled_source_has_later_pulls_only (pulls : Nat) (s : Sink) (pulled : s.pulled = true) :
    answers s pulls = ok (List.replicate pulls .Later) := by
  induction pulls generalizing s with
  | zero => rfl
  | succ rest ih =>
    simp [answers, substream.source_sink_state.SourceSinkState.pull, pulled, ih ⟨true⟩ rfl, List.replicate_succ]

/- Informal: of any number of pulls of a new source, the first alone stops the subscription timer. -/
theorem the_first_pull_alone_stops_the_timer (pulls : Nat) :
    ∃ s, substream.source_sink_state.SourceSinkState.new = ok s ∧ answers s 0 = ok [] ∧
      answers s (pulls + 1) = ok (.First :: List.replicate pulls .Later) :=
  ⟨⟨false⟩, rfl, rfl, by
    simp [answers, substream.source_sink_state.SourceSinkState.pull, pulled_source_has_later_pulls_only pulls ⟨true⟩ rfl]⟩

/- Informal: the end of the upstream goes through the source exactly while the source is open. -/
theorem the_end_goes_through_an_open_source (sourceClosed : Bool) :
    ∃ way, substream.source_sink_end.SourceSinkEnd.of_upstream sourceClosed = ok way ∧
      (way = .ThroughSource ↔ sourceClosed = false) ∧ (way = .StageAlone ↔ sourceClosed = true) := by
  cases sourceClosed <;> simp [substream.source_sink_end.SourceSinkEnd.of_upstream]

/- Informal: a receiver that leaves cancels the stage exactly while the upstream is there. -/
theorem a_leaver_cancels_an_open_upstream (upstreamClosed : Bool) :
    ∃ cancels, substream.source_sink_state.SourceSinkState.cancels_upstream upstreamClosed = ok cancels ∧
      (cancels = true ↔ upstreamClosed = false) := by
  cases upstreamClosed <;> simp [substream.source_sink_state.SourceSinkState.cancels_upstream]

end StreamDomain.Proofs.SourceSink
