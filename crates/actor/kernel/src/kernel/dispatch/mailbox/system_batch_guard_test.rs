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

//! What a run that unwinds does with the system messages it has taken.

// The steps of senders, a run and a close on the list of system messages, and
// the replay of specs/system_message_list.qnt (#2439).
mod system_message_list_mbt_test;

use alloc::vec::Vec;

use crate::kernel::dispatch::mailbox::{Mailbox, MailboxCell, Next, SystemBatchGuard};
use crate::kernel::dispatch::message_queue::UnboundedQueue;
use crate::kernel::dispatch::{RunLimits, SystemMessage, Throughput};
use crate::kernel::message::Envelope;
use crate::kernel::sync::{Arc, SpinLockFactory};

/// An actor that no test here runs.
struct Bystander;

impl MailboxCell for Bystander {
  type Env<'a> = ();

  fn invoke(&mut self, _env: &mut (), _mailbox: &Mailbox<Self>, _envelope: Envelope) -> Next {
    Next::Continue
  }

  fn system_invoke(&mut self, _env: &mut (), _mailbox: &Mailbox<Self>, _message: SystemMessage) {}
}

fn mailbox() -> Arc<Mailbox<Bystander>> {
  let queue = Arc::new(UnboundedQueue::new(&SpinLockFactory));
  Arc::new(Mailbox::new(Bystander, queue, RunLimits::new(Throughput::new(1)), &SpinLockFactory))
}

/// Returns `mailbox` with three system messages, and the batch of its run,
/// which has handled the first of them.
fn a_run_with_two_left(mailbox: &Mailbox<Bystander>) -> SystemBatchGuard<'_, Bystander> {
  for message in [SystemMessage::Create, SystemMessage::Suspend, SystemMessage::Resume { cause: None }] {
    assert!(mailbox.system_enqueue(message).is_ok());
  }
  let mut batch = SystemBatchGuard::new(mailbox);
  batch.refill();
  assert!(matches!(batch.next_message(), Some(SystemMessage::Create)));
  batch
}

#[test]
fn an_unwinding_run_leaves_the_rest_ahead_of_what_has_come_since() {
  let mailbox = mailbox();
  let batch = a_run_with_two_left(&mailbox);
  assert!(mailbox.system_enqueue(SystemMessage::Terminate).is_ok());

  drop(batch);

  let waiting: Vec<_> = mailbox.close().system;
  assert!(matches!(
    waiting.as_slice(),
    [SystemMessage::Suspend, SystemMessage::Resume { cause: None }, SystemMessage::Terminate]
  ));
}

#[test]
fn an_unwinding_run_drops_the_rest_once_the_mailbox_is_closed() {
  let mailbox = mailbox();
  let batch = a_run_with_two_left(&mailbox);
  assert!(mailbox.close().system.is_empty(), "the run holds them");

  drop(batch);

  assert!(!mailbox.has_system_messages());
  assert!(mailbox.system_enqueue(SystemMessage::Terminate).is_err(), "the list stays closed");
}
