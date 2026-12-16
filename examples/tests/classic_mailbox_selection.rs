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

//! Observes delivery through the same child mailboxes as the classic runnable example.

use std::sync::{mpsc, Arc};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::{actor_system::ActorSystem, Props};
use fraktor_examples::classic_mailbox_selection::{mailbox_selection_setup, MailboxParent, SEND_NUMBERS};

#[test]
fn named_bounded_mailbox_delivers_up_to_its_capacity() {
  let (default_delivery, default_received) = mpsc::channel();
  let (configured_delivery, configured_received) = mpsc::channel();
  let mut system = ActorSystem::with_setup(
    "classic-mailbox-selection-test",
    Arc::new(ChannelBoundary::new()),
    mailbox_selection_setup(),
  );
  let parent =
    system.actor_of(Props::new(move || MailboxParent::new(default_delivery.clone(), configured_delivery.clone())));
  system.run_until_idle();

  parent.tell(SEND_NUMBERS, parent.no_sender());
  system.run_until_idle();
  let delivered = (default_received.try_iter().collect::<Vec<_>>(), configured_received.try_iter().collect::<Vec<_>>());
  let _termination = system.terminate();
  system.run_until_idle();

  assert_eq!(delivered, (vec![1, 2, 3], vec![1]), "(default mailbox, named bounded mailbox) deliveries");
}
