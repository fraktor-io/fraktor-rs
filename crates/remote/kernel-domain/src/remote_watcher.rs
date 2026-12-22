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

//! Pure remote watcher node-tracking, unreachability, recovery, quarantine, and
//! callback-reentrancy judgments (`RemoteWatcher.scala:60-61,152-288`).

mod node_reachability;
mod recovery_decision;
mod reentrancy_decision;
mod unreachable_decision;
mod watched_node_state;

#[cfg(test)]
#[path = "remote_watcher_test.rs"]
mod tests;

pub use node_reachability::NodeReachability;
pub use recovery_decision::RecoveryDecision;
pub use reentrancy_decision::ReentrancyDecision;
pub use unreachable_decision::UnreachableDecision;
pub use watched_node_state::WatchedNodeState;
