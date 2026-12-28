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

//! What a persistent actor does when it is uncertain whether the journal stored a write
//! (`EventSourcedBehaviorImpl.scala:120, 299-301`).

mod journal_failure_backoff;
mod journal_failure_policy;
mod pending_restart;

#[cfg(test)]
#[path = "journal_failure_test.rs"]
mod tests;

pub use journal_failure_backoff::JournalFailureBackoff;
pub use journal_failure_policy::JournalFailurePolicy;
pub use pending_restart::PendingRestart;
