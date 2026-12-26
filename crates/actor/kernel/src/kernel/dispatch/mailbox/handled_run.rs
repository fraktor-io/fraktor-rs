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

//! What a run on a thread of an executor leaves for that thread to do.

use crate::kernel::dispatch::mailbox::MailboxRun;

/// A run whose messages are handled, while its mailbox is still scheduled
/// ([`MailboxRun::handle`]).
pub(crate) struct HandledRun<C> {
  pub(crate) run: MailboxRun<C>,
  /// Whether the system has work that comes after the run: a timer that is due,
  /// or a ticket to hand over again.
  pub(crate) has_follow_up: bool,
}
