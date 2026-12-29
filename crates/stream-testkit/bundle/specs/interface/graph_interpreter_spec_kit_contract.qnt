// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Clean-room Quint specification of the boundary probes of GraphInterpreterSpecKit
// (Pekko v2.0.0, commit 9fbd2283b1cf701c90a1223bf621942c191db61f).
//
// Sources:
//   - stream-testkit/src/test/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreterSpecKit.scala
//     (OneBoundedSetup, UpstreamProbe, DownstreamProbe, lastEvents)
//
// OneBoundedSetup with no middle stage wires the upstream probe straight to the downstream probe.
// Each kit call runs the interpreter until it is quiet, and lastEvents drains what the probes
// recorded during that call. The upstream probe records RequestOne on a pull and Cancel on
// cancellation; the downstream probe records OnNext, OnComplete and OnError.
module graph_interpreter_spec_kit {
  type Event = { kind: str, label: str, value: int }

  pure val NO_VALUE: int = 0

  pure def ev(kind: str, label: str, value: int): Event = { kind: kind, label: label, value: value }

  // What lastEvents returned after the last kit call.
  var events: List[Event]
  // Whether the downstream probe has an outstanding pull.
  var pulled: bool
  // "open", "completed" or "failed".
  var upstream: str
  // "open" or "cancelled".
  var downstream: str

  val open = upstream == "open" and downstream == "open"

  action init = all {
    events' = [],
    pulled' = false,
    upstream' = "open",
    downstream' = "open",
  }

  action requestDownstream = all {
    open,
    not(pulled),
    events' = [ev("RequestOne", "upstream", NO_VALUE)],
    pulled' = true,
    upstream' = upstream,
    downstream' = downstream,
  }

  action pushUpstream(v: int): bool = all {
    open,
    pulled,
    events' = [ev("OnNext", "downstream", v)],
    pulled' = false,
    upstream' = upstream,
    downstream' = downstream,
  }

  action completeUpstream = all {
    open,
    events' = [ev("OnComplete", "downstream", NO_VALUE)],
    pulled' = false,
    upstream' = "completed",
    downstream' = downstream,
  }

  action failUpstream = all {
    open,
    events' = [ev("OnError", "downstream", NO_VALUE)],
    pulled' = false,
    upstream' = "failed",
    downstream' = downstream,
  }

  action cancelDownstream = all {
    open,
    events' = [ev("Cancel", "upstream", NO_VALUE)],
    pulled' = false,
    upstream' = upstream,
    downstream' = "cancelled",
  }

  action idle = all {
    not(open),
    events' = [],
    pulled' = pulled,
    upstream' = upstream,
    downstream' = downstream,
  }

  action step = any {
    requestDownstream,
    nondet v = Set(1, 2).oneOf()
    pushUpstream(v),
    completeUpstream,
    failUpstream,
    cancelDownstream,
    idle,
  }

  // Every kit call records at most one boundary event, and a closed boundary keeps no pull.
  val invariant = and {
    events.length() <= 1,
    pulled implies open,
    Set("open", "completed", "failed").contains(upstream),
    Set("open", "cancelled").contains(downstream),
    not(upstream != "open" and downstream != "open"),
  }

  run pushThenCompleteTest =
    init.then(requestDownstream).then(pushUpstream(1)).then(requestDownstream).then(pushUpstream(2)).then(completeUpstream).expect(invariant)
  run completeWithoutDemandTest = init.then(completeUpstream).expect(invariant)
  run failWhilePulledTest = init.then(requestDownstream).then(failUpstream).expect(invariant)
  run cancelWhilePulledTest = init.then(requestDownstream).then(cancelDownstream).expect(invariant)
}
