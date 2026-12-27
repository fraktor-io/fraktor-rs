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

//! The part of the state of `remote_system_daemon_contract.qnt` that shows outside of the daemon.

use std::collections::BTreeSet;

use serde::Deserialize;

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(tag = "tag", content = "value")]
pub(crate) enum Supervisor {
  West,
  East,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag", content = "value")]
pub(crate) enum Trust {
  Open,
  Listed,
  Untrusted,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag", content = "value")]
pub(crate) enum Request {
  ListedClass,
  OtherClass,
  Misplaced,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag", content = "value")]
pub(crate) enum Ending {
  Made,
  Ended,
  Refused,
  Fatal,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag", content = "value")]
pub(crate) enum Outcome {
  Quiet,
  Created,
  Failed,
  Unwound,
  RefusedUntrusted,
  RefusedClass,
  RefusedPath,
  RefusedTerminating,
  Reached,
  Missed,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub(crate) struct View {
  /// The children that the daemon finds, and that still answer.
  pub(crate) running: BTreeSet<usize>,
  /// The children that the daemon finds, and that have been told to stop.
  pub(crate) stopping: BTreeSet<usize>,
  /// The children that the daemon does not find, and that have not ended.
  pub(crate) orphaned: BTreeSet<usize>,
  /// The child that the provider is creating.
  pub(crate) creating: BTreeSet<usize>,
  /// A termination hook of another thread has not returned.
  pub(crate) hook_waits: bool,
  pub(crate) watched: BTreeSet<Supervisor>,
  pub(crate) hook_dones: usize,
  pub(crate) outcome: Outcome,
}
