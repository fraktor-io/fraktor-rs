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

//! Pure judgments of the blocking stream converters (`InputStreamSinkStage.scala`,
//! `OutputStreamSourceStage.scala`, #1900).

mod output_stream_permits;
mod permit_acquisition;
mod read_request;
mod sink_pull_gate;

#[cfg(test)]
#[path = "converters_test.rs"]
mod tests;

pub use output_stream_permits::OutputStreamPermits;
pub use permit_acquisition::PermitAcquisition;
pub use read_request::ReadRequest;
pub use sink_pull_gate::SinkPullGate;
