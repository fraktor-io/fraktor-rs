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

//! The order in which a mailbox closes its parts.

use crate::kernel::dispatch::mailbox::{CellSlot, Mailbox, MailboxCell, Next};
use crate::kernel::dispatch::message_queue::UnboundedQueue;
use crate::kernel::dispatch::{RunLimits, SystemMessage, Throughput};
use crate::kernel::message::Envelope;
use crate::kernel::sync::{Arc, SpinLockFactory};

struct Idle;

impl MailboxCell for Idle {
  type Env<'a> = ();

  fn invoke(&mut self, _env: &mut (), _mailbox: &Mailbox<Self>, _envelope: Envelope) -> Next {
    Next::Continue
  }

  fn system_invoke(&mut self, _env: &mut (), _mailbox: &Mailbox<Self>, _message: SystemMessage) {}
}

// #3870: a `Watch` that a closed list turns away tells its watcher of the end at once. So
// the list still takes messages when the slot closes, and the actor has ended before the
// list turns the first one away.
#[test]
fn an_actor_ends_before_its_mailbox_turns_a_system_message_away() {
  for in_a_run in [false, true] {
    let queue = Arc::new(UnboundedQueue::new(&SpinLockFactory));
    let mailbox = Mailbox::new(Idle, queue, RunLimits::new(Throughput::new(1)));
    let taken = in_a_run.then(|| mailbox.take_cell());

    let drain = mailbox.close_slot_by(|slot| {
      assert!(mailbox.is_closed());
      assert!(mailbox.system_enqueue(SystemMessage::Terminate).is_ok(), "the list closes after the slot");
      let cell = CellSlot::close(slot);
      assert!(mailbox.has_ended(), "in_a_run={in_a_run}");
      cell
    });

    assert!(matches!(drain.system[..], [SystemMessage::Terminate]), "the close hands over what came before");
    assert!(mailbox.system_enqueue(SystemMessage::Terminate).is_err());
    if let Some(cell) = taken {
      mailbox.put_back_cell(cell);
    }
  }
}
