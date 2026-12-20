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

//! Artery quarantine state machine, quarantine event publication, and outbound send decisions
//! (`ArteryTransport.scala:108-229,961-991`, `Association.scala:289-341,399-411,549-678,1210-1263`).

mod quarantine_association;
mod quarantine_notice;
mod quarantine_send_outcome;

pub use quarantine_association::QuarantineAssociation;
pub use quarantine_notice::QuarantineNotice;
pub use quarantine_send_outcome::QuarantineSendOutcome;
