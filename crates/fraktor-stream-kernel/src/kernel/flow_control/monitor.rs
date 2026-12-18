// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Operators that report how a running stream ends (`Flow.monitor` and `Flow.watchTermination`,
//! `GraphStages.scala:134-242`, `FlowMonitor.scala:25-77`).

mod flow_monitor;
mod flow_monitor_state;
mod monitor_flow;
mod watch_termination_flow;
mod watch_termination_future;

pub use flow_monitor::FlowMonitor;
pub use flow_monitor_state::FlowMonitorState;
pub use monitor_flow::MonitorFlow;
pub use watch_termination_flow::WatchTerminationFlow;
pub use watch_termination_future::WatchTerminationFuture;
