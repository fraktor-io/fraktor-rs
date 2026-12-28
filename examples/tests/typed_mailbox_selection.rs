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

//! Observes delivery through the same child mailboxes as the runnable example.

use std::sync::{mpsc, Arc};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_typed_kernel::actor_system::ActorSystem;
use fraktor_examples::typed_props::{mailbox_selection_parent, mailbox_selection_setup};

#[test]
fn child_mailboxes_deliver_up_to_the_selected_capacities() {
  let (bounded_delivery, bounded_received) = mpsc::channel();
  let (configured_delivery, configured_received) = mpsc::channel();
  let mut system = ActorSystem::with_setup(
    mailbox_selection_parent(bounded_delivery, configured_delivery),
    "mailbox-selection-test",
    Arc::new(ChannelBoundary::new()),
    mailbox_selection_setup(),
  );
  system.run_until_idle();

  system.tell(());
  system.run_until_idle();
  let delivered = (bounded_received.try_iter().collect::<Vec<_>>(), configured_received.try_iter().collect::<Vec<_>>());
  let _termination = system.terminate();
  system.run_until_idle();

  assert_eq!(delivered, (vec![1, 2], vec![1]), "(bounded, from_config) deliveries");
}
