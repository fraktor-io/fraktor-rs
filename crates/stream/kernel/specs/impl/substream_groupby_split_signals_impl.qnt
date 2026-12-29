// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// spec-version: 0.2.0
//
// The demand, the timers and the ends: one part of the proof by induction for
// `substream_groupby_split_impl`, whose header names both parts. The model, its actions and its rules
// stand there. `init` is any sound running stage, and one step from it keeps the invariant.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:423-466, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:511-566, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:629-640, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:676-727, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:757-768
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowGroupBySpec.scala:103-729, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowSplitWhenSpec.scala:83-398, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowSplitAfterSpec.scala:90-313
// Differences: none.
module substream_groupby_split_signals_impl {
  import substream_groupby_split_rules as contract from "../interface/substream_groupby_split_contract"
  import substream_groupby_split_impl as model from "./substream_groupby_split_impl"

  // fraktor-added: any stage in which this part may take its step.
  action init: bool = model::anySoundStage

  // fraktor-added: the actions of this part.
  action step: bool = any {
    model::downstreamTakesWaiting,
    model::substreamPullDeliversPending,
    model::substreamCancel,
    model::subscriptionTimeout,
    model::longWait,
    model::onUpstreamFinish,
    model::onMasterDownstreamCancel,
    model::onUpstreamFailureAbort,
  }

  // fraktor-added: the rules of the model. `invariant` reads them through this name, so that Quint 0.35.0
  // places the contract behind the model when it flattens the modules.
  val modelKeepsItsRules: bool = model::rulesKept

  // fraktor-added: the invariant of the model.
  val invariant: bool = and {
    contract::contractHolds(model::state.seen),
    modelKeepsItsRules,
  }
}
