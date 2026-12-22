// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! What a run of a piped future's poller does after a poll that left the
//! future pending.

/// What a run does after a poll that left the future pending, decided with
/// the poller's state when the poll ends.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum PipePollEnd {
  /// The future was woken during the poll: hand another run over.
  Again,
  /// Wait for a wake.
  Wait,
  /// The poller was stopped during the poll: release the future.
  Release,
}
