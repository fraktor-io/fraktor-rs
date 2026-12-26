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

//! What follows the end of an outbound stream (`Association.scala:965-1082`).

mod outbound_restart;
mod outbound_stream_end;

pub use outbound_restart::OutboundRestart;
pub use outbound_stream_end::OutboundStreamEnd;

#[cfg(test)]
#[path = "outbound_stream_test.rs"]
mod tests;
