// SPDX-License-Identifier: Apache-2.0
// Clean-room Quint specification of GraphDSL topology wiring, automatic free-port
// allocation (~> / <~), partial-graph closure validation, and SourceSink subscription
// timeout (Pekko v2.0.0, commit 9fbd2283b1cf701c90a1223bf621942c191db61f).
//
// buildStatus encodes GraphBuildStatus (crates/fraktor-stream-kernel-domain/src/graph_ops/graph_build_status.rs).
// graph_dsl_topology_mbt_test.rs reads status() during wiring and infers
// Built or Rejected from build_partial() once it consumes the builder.
//
// Sources:
//   - stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1683-1980
//   - stream/src/main/scala/org/apache/pekko/stream/Shape.scala:83-390
//   - stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:514,784
//   - stream/src/main/scala/org/apache/pekko/stream/impl/fusing/SourceSink.scala:38-118
// spec-kind: interface
module graph_dsl_topology {
  // 2 internal/exposed inlets (in0, in1) and 2 outlets (out0, out1)
  var in0Wired: bool
  var in1Wired: bool
  var out0Wired: bool
  var out1Wired: bool

  // Whether port 1 is exposed in the resulting Shape (port 0 is always internal)
  var in1Exposed: bool
  var out1Exposed: bool

  // Build status: 0 = Building, 1 = Built, 2 = Rejected
  var buildStatus: int

  // Error/monitoring flags
  var doubleWireViolation: bool
  var autoAllocReusedPort: bool
  var portOpsAttrRejected: bool

  // SourceSink subscription timeout state:
  // 0 = Waiting, 1 = Subscribed, 2 = TimedOutCancelled, 3 = TimedOutWarned
  var srcSinkState: int
  var timeoutAfterSubscribe: bool

  action init: bool = all {
    in0Wired' = false,
    in1Wired' = false,
    out0Wired' = false,
    out1Wired' = false,
    in1Exposed' = true,
    out1Exposed' = true,
    buildStatus' = 0,
    doubleWireViolation' = false,
    autoAllocReusedPort' = false,
    portOpsAttrRejected' = false,
    srcSinkState' = 0,
    timeoutAfterSubscribe' = false,
  }

  // Graph.scala:1711-1715 — wire out0 ~> in0 when both are unwired.
  action connectEdge00: bool = all {
    buildStatus == 0,
    not(out0Wired),
    not(in0Wired),
    in0Wired' = true,
    in1Wired' = in1Wired,
    out0Wired' = true,
    out1Wired' = out1Wired,
    in1Exposed' = in1Exposed,
    out1Exposed' = out1Exposed,
    buildStatus' = buildStatus,
    doubleWireViolation' = doubleWireViolation,
    autoAllocReusedPort' = autoAllocReusedPort,
    portOpsAttrRejected' = portOpsAttrRejected,
    srcSinkState' = srcSinkState,
    timeoutAfterSubscribe' = timeoutAfterSubscribe,
  }

  // Graph.scala:1711-1725 — attempting to wire an already wired port rejects the build.
  action connectDuplicateRejected: bool = all {
    buildStatus == 0,
    out0Wired or in0Wired,
    in0Wired' = in0Wired,
    in1Wired' = in1Wired,
    out0Wired' = out0Wired,
    out1Wired' = out1Wired,
    in1Exposed' = in1Exposed,
    out1Exposed' = out1Exposed,
    buildStatus' = 2,
    doubleWireViolation' = doubleWireViolation,
    autoAllocReusedPort' = autoAllocReusedPort,
    portOpsAttrRejected' = portOpsAttrRejected,
    srcSinkState' = srcSinkState,
    timeoutAfterSubscribe' = timeoutAfterSubscribe,
  }

  // Graph.scala:1865-1920 — ~> / <~ auto-allocates lowest free inlet index.
  action connectAutoFanIn: bool = all {
    buildStatus == 0,
    not(in0Wired) or not(in1Wired),
    if (not(in0Wired)) all {
      in0Wired' = true,
      in1Wired' = in1Wired,
    } else all {
      in0Wired' = in0Wired,
      in1Wired' = true,
    },
    out0Wired' = out0Wired,
    out1Wired' = out1Wired,
    in1Exposed' = in1Exposed,
    out1Exposed' = out1Exposed,
    buildStatus' = buildStatus,
    doubleWireViolation' = doubleWireViolation,
    autoAllocReusedPort' = autoAllocReusedPort,
    portOpsAttrRejected' = portOpsAttrRejected,
    srcSinkState' = srcSinkState,
    timeoutAfterSubscribe' = timeoutAfterSubscribe,
  }

  // Graph.scala:1962-1975 — auto-allocation when all ports are wired produces Disabled*PortOps error.
  action connectAutoExhaustedRejected: bool = all {
    buildStatus == 0,
    in0Wired,
    in1Wired,
    in0Wired' = in0Wired,
    in1Wired' = in1Wired,
    out0Wired' = out0Wired,
    out1Wired' = out1Wired,
    in1Exposed' = in1Exposed,
    out1Exposed' = out1Exposed,
    buildStatus' = 2,
    doubleWireViolation' = doubleWireViolation,
    autoAllocReusedPort' = autoAllocReusedPort,
    portOpsAttrRejected' = portOpsAttrRejected,
    srcSinkState' = srcSinkState,
    timeoutAfterSubscribe' = timeoutAfterSubscribe,
  }

  // Graph.scala:1944-1951 — setting attributes on chained PortOps is rejected.
  action rejectPortOpsAttributes: bool = all {
    buildStatus == 0,
    not(portOpsAttrRejected),
    in0Wired' = in0Wired,
    in1Wired' = in1Wired,
    out0Wired' = out0Wired,
    out1Wired' = out1Wired,
    in1Exposed' = in1Exposed,
    out1Exposed' = out1Exposed,
    buildStatus' = buildStatus,
    doubleWireViolation' = doubleWireViolation,
    autoAllocReusedPort' = autoAllocReusedPort,
    portOpsAttrRejected' = true,
    srcSinkState' = srcSinkState,
    timeoutAfterSubscribe' = timeoutAfterSubscribe,
  }

  // Graph.scala:1711-1745, Flow.scala:514 — finalize succeeds iff all non-exposed ports are wired
  // and every exposed port is still open.
  action finalizeGraph: bool = all {
    buildStatus == 0,
    in0Wired,
    out0Wired,
    in1Wired or in1Exposed,
    out1Wired or out1Exposed,
    not(in1Wired and in1Exposed),
    not(out1Wired and out1Exposed),
    in0Wired' = in0Wired,
    in1Wired' = in1Wired,
    out0Wired' = out0Wired,
    out1Wired' = out1Wired,
    in1Exposed' = in1Exposed,
    out1Exposed' = out1Exposed,
    buildStatus' = 1,
    doubleWireViolation' = doubleWireViolation,
    autoAllocReusedPort' = autoAllocReusedPort,
    portOpsAttrRejected' = portOpsAttrRejected,
    srcSinkState' = srcSinkState,
    timeoutAfterSubscribe' = timeoutAfterSubscribe,
  }

  // SourceSink.scala:61-65 — downstream subscribes before timeout cancels timer.
  action sourceSinkSubscribe: bool = all {
    srcSinkState == 0 or srcSinkState == 3,
    in0Wired' = in0Wired,
    in1Wired' = in1Wired,
    out0Wired' = out0Wired,
    out1Wired' = out1Wired,
    in1Exposed' = in1Exposed,
    out1Exposed' = out1Exposed,
    buildStatus' = buildStatus,
    doubleWireViolation' = doubleWireViolation,
    autoAllocReusedPort' = autoAllocReusedPort,
    portOpsAttrRejected' = portOpsAttrRejected,
    srcSinkState' = 1,
    timeoutAfterSubscribe' = timeoutAfterSubscribe,
  }

  // SourceSink.scala:82-93 — CancelTermination closes stage when still waiting.
  action sourceSinkTimeoutCancel: bool = all {
    srcSinkState == 0,
    in0Wired' = in0Wired,
    in1Wired' = in1Wired,
    out0Wired' = out0Wired,
    out1Wired' = out1Wired,
    in1Exposed' = in1Exposed,
    out1Exposed' = out1Exposed,
    buildStatus' = buildStatus,
    doubleWireViolation' = doubleWireViolation,
    autoAllocReusedPort' = autoAllocReusedPort,
    portOpsAttrRejected' = portOpsAttrRejected,
    srcSinkState' = 2,
    timeoutAfterSubscribe' = timeoutAfterSubscribe,
  }

  // SourceSink.scala:89-93 — WarnTermination logs warning but leaves waiting open.
  action sourceSinkTimeoutWarn: bool = all {
    srcSinkState == 0,
    in0Wired' = in0Wired,
    in1Wired' = in1Wired,
    out0Wired' = out0Wired,
    out1Wired' = out1Wired,
    in1Exposed' = in1Exposed,
    out1Exposed' = out1Exposed,
    buildStatus' = buildStatus,
    doubleWireViolation' = doubleWireViolation,
    autoAllocReusedPort' = autoAllocReusedPort,
    portOpsAttrRejected' = portOpsAttrRejected,
    srcSinkState' = 3,
    timeoutAfterSubscribe' = timeoutAfterSubscribe,
  }

  action idle: bool = all {
    in0Wired' = in0Wired,
    in1Wired' = in1Wired,
    out0Wired' = out0Wired,
    out1Wired' = out1Wired,
    in1Exposed' = in1Exposed,
    out1Exposed' = out1Exposed,
    buildStatus' = buildStatus,
    doubleWireViolation' = doubleWireViolation,
    autoAllocReusedPort' = autoAllocReusedPort,
    portOpsAttrRejected' = portOpsAttrRejected,
    srcSinkState' = srcSinkState,
    timeoutAfterSubscribe' = timeoutAfterSubscribe,
  }

  action step: bool = any {
    connectEdge00,
    connectDuplicateRejected,
    connectAutoFanIn,
    connectAutoExhaustedRejected,
    rejectPortOpsAttributes,
    finalizeGraph,
    sourceSinkSubscribe,
    sourceSinkTimeoutCancel,
    sourceSinkTimeoutWarn,
    idle,
  }

  // --- Invariants ---

  val builtGraphHasNoHiddenUnwiredPorts =
    (buildStatus == 1) implies (in0Wired and out0Wired and (in1Wired or in1Exposed) and (out1Wired or out1Exposed))

  val noDoubleWireAccepted = not(doubleWireViolation)

  val autoAllocNeverPicksWiredPort = not(autoAllocReusedPort)

  val sourceSinkSubscribedCancelsTimeout = not(timeoutAfterSubscribe)

  val invariant = and {
    builtGraphHasNoHiddenUnwiredPorts,
    noDoubleWireAccepted,
    autoAllocNeverPicksWiredPort,
    sourceSinkSubscribedCancelsTimeout,
  }

  // --- Broken actions for negative-control verification ---

  action bugAllowUnwiredInternalPort: bool = all {
    buildStatus == 0,
    not(in0Wired),
    in0Wired' = in0Wired,
    in1Wired' = in1Wired,
    out0Wired' = out0Wired,
    out1Wired' = out1Wired,
    in1Exposed' = in1Exposed,
    out1Exposed' = out1Exposed,
    buildStatus' = 1,
    doubleWireViolation' = doubleWireViolation,
    autoAllocReusedPort' = autoAllocReusedPort,
    portOpsAttrRejected' = portOpsAttrRejected,
    srcSinkState' = srcSinkState,
    timeoutAfterSubscribe' = timeoutAfterSubscribe,
  }

  action bugDoubleWireAccepted: bool = all {
    buildStatus == 0,
    in0Wired,
    in0Wired' = true,
    in1Wired' = in1Wired,
    out0Wired' = out0Wired,
    out1Wired' = out1Wired,
    in1Exposed' = in1Exposed,
    out1Exposed' = out1Exposed,
    buildStatus' = 0,
    doubleWireViolation' = true,
    autoAllocReusedPort' = autoAllocReusedPort,
    portOpsAttrRejected' = portOpsAttrRejected,
    srcSinkState' = srcSinkState,
    timeoutAfterSubscribe' = timeoutAfterSubscribe,
  }

  action bugAutoAllocReusesWiredPort: bool = all {
    buildStatus == 0,
    in0Wired,
    in0Wired' = true,
    in1Wired' = in1Wired,
    out0Wired' = out0Wired,
    out1Wired' = out1Wired,
    in1Exposed' = in1Exposed,
    out1Exposed' = out1Exposed,
    buildStatus' = buildStatus,
    doubleWireViolation' = doubleWireViolation,
    autoAllocReusedPort' = true,
    portOpsAttrRejected' = portOpsAttrRejected,
    srcSinkState' = srcSinkState,
    timeoutAfterSubscribe' = timeoutAfterSubscribe,
  }

  action bugSourceSinkTimeoutAfterSubscribe: bool = all {
    srcSinkState == 1,
    in0Wired' = in0Wired,
    in1Wired' = in1Wired,
    out0Wired' = out0Wired,
    out1Wired' = out1Wired,
    in1Exposed' = in1Exposed,
    out1Exposed' = out1Exposed,
    buildStatus' = buildStatus,
    doubleWireViolation' = doubleWireViolation,
    autoAllocReusedPort' = autoAllocReusedPort,
    portOpsAttrRejected' = portOpsAttrRejected,
    srcSinkState' = 2,
    timeoutAfterSubscribe' = true,
  }

  action mutantStep: bool = any { step, bugAllowUnwiredInternalPort }

  // --- Positive witness runs ---

  run wireAndBuildPartialGraphTest =
    init
      .then(connectEdge00)
      .then(finalizeGraph)
      .expect(invariant and buildStatus == 1)

  run autoAllocAndExhaustionRejectsTest =
    init
      .then(connectAutoFanIn)
      .then(connectAutoFanIn)
      .then(connectAutoExhaustedRejected)
      .expect(invariant and buildStatus == 2)

  run duplicateWireAndPortOpsAttrRejectTest =
    init
      .then(connectEdge00)
      .then(rejectPortOpsAttributes)
      .then(connectDuplicateRejected)
      .expect(invariant and portOpsAttrRejected and buildStatus == 2)

  run sourceSinkWarnThenSubscribeTest =
    init
      .then(sourceSinkTimeoutWarn)
      .then(sourceSinkSubscribe)
      .expect(invariant and srcSinkState == 1)

  run sourceSinkCancelTimeoutTest =
    init
      .then(sourceSinkTimeoutCancel)
      .then(idle)
      .expect(invariant and srcSinkState == 2)

  // --- Negative-control runs ---

  run bugAllowUnwiredInternalPortTest =
    init
      .then(bugAllowUnwiredInternalPort)
      .expect(not(builtGraphHasNoHiddenUnwiredPorts) and not(invariant))

  run bugDoubleWireAcceptedTest =
    init
      .then(connectEdge00)
      .then(bugDoubleWireAccepted)
      .expect(not(noDoubleWireAccepted) and not(invariant))

  run bugAutoAllocReusesWiredPortTest =
    init
      .then(connectAutoFanIn)
      .then(bugAutoAllocReusesWiredPort)
      .expect(not(autoAllocNeverPicksWiredPort) and not(invariant))

  run bugSourceSinkTimeoutAfterSubscribeTest =
    init
      .then(sourceSinkSubscribe)
      .then(bugSourceSinkTimeoutAfterSubscribe)
      .expect(not(sourceSinkSubscribedCancelsTimeout) and not(invariant))
}
