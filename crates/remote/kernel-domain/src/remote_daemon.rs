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

//! What the remote daemon decides without looking at an actor (`RemoteDaemon.scala:73-283`).

mod child_match;
mod create_request;
mod create_verdict;
mod daemon_lifecycle;
mod supervisor_watch;

#[cfg(test)]
#[path = "remote_daemon_test.rs"]
mod tests;

pub use child_match::ChildMatch;
pub use create_request::CreateRequest;
pub use create_verdict::CreateVerdict;
pub use daemon_lifecycle::DaemonLifecycle;
pub use supervisor_watch::SupervisorWatch;
