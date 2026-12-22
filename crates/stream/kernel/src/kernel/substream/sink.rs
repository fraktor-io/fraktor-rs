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

//! Parent-drained substream sinks (`SubSink`, `SubSinkInlet`, `StreamOfStreams.scala:777-886`,
//! `GraphStage.scala:1703-1769`).

mod sub_sink;
mod sub_sink_inlet;
mod sub_sink_inlet_handler;
mod sub_sink_phase;

pub use sub_sink::SubSink;
pub(crate) use sub_sink::SubSinkCommand;
pub use sub_sink_inlet::SubSinkInlet;
pub use sub_sink_inlet_handler::SubSinkInletHandler;
pub(crate) use sub_sink_phase::SubSinkPhase;
