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

//! What a run finds in a mailbox's slot for the cell.

use alloc::boxed::Box;

/// The outcome of acquiring a cell at the start of a
/// [`MailboxRun`](crate::kernel::dispatch::mailbox::MailboxRun).
pub(crate) enum AcquireCell<C> {
  /// The mailbox is open and the cell was moved out for this run.
  Acquired(Box<C>),
  /// The mailbox has closed; the run exits cleanly without panicking.
  Closed,
  /// The mailbox is open but the slot is empty (concurrent run violation).
  Occupied,
}
