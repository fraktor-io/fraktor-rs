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

//! The effect of attempting to settle an ask with a reply or timeout.

/// What a reply or deadline expiry does to the ask's queued recipients.
#[derive(Clone, Copy)]
#[cfg_attr(test, derive(Debug, PartialEq, Eq))]
pub enum AskCompletionAction {
  /// The ask was already settled or its deadline was discarded; deliver nothing.
  Ignored,
  /// Flush queued recipients with the successful reply.
  FlushReply,
  /// Flush queued recipients with the failure reply.
  FlushFailure,
  /// Flush queued recipients with the timeout failure.
  FlushTimeout,
}
