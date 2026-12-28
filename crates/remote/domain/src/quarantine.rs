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

//! Inbound admission and notice matching under quarantine
//! (`ArteryTransport.scala:591-599`, `Association.scala:624-651,1210-1263`).

mod quarantine_stream_state;
mod quarantined_notice_decision;

#[cfg(test)]
#[path = "quarantine_test.rs"]
mod tests;

pub use quarantine_stream_state::QuarantineStreamState;
pub use quarantined_notice_decision::QuarantinedNoticeDecision;
