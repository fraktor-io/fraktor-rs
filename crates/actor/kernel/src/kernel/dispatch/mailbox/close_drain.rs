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

//! What a mailbox held when it closed.

use alloc::boxed::Box;
use alloc::vec::Vec;

use crate::kernel::collections::drop_one_by_one::DropOneByOne;
use crate::kernel::dispatch::mailbox::own_queue::Seat;
use crate::kernel::dispatch::{message_queue::MessageQueue, SystemMessage};
use crate::kernel::message::Envelope;
use crate::kernel::sync::Arc;

/// Everything drained from a mailbox when it closes, to be routed or dropped
/// outside every lock.
pub(crate) struct CloseDrain<C> {
  pub(crate) messages: DropOneByOne<Vec<Envelope>>,
  pub(crate) system: DropOneByOne<Vec<SystemMessage>>,
  pub(crate) cell: Option<Box<Seat<C>>>,
  /// The queue that the user's mailbox type made for the actor, which may keep it. It is
  /// `None` when somebody is still inside, who drops it on the way out.
  pub(crate) queue: Option<Arc<dyn MessageQueue>>,
}

impl<C> CloseDrain<C> {
  /// What a mailbox that was already closed hands back.
  pub(crate) fn empty() -> Self {
    Self { messages: DropOneByOne::default(), system: DropOneByOne::default(), cell: None, queue: None }
  }
}
