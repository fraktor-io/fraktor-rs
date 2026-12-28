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

//! A parent that spawns children with two different mailboxes.

use std::sync::mpsc::Sender;

use fraktor_actor_kernel::kernel::{
  actor::{
    dispatch_settings::{CapacityLimit, DispatchSettings, MailboxDefinition, MailboxKind, PushTimeout},
    setup::ActorSystemSetup,
  },
  dispatch::DEFAULT_DISPATCHER_ID,
};
use fraktor_actor_typed_kernel::{
  behavior::{Behavior, Behaviors},
  props::{MailboxSelector, Props},
};

const NAMED_MAILBOX: &str = "my-app.my-special-mailbox";

/// Registers a mailbox of capacity one under the name used by the parent.
pub fn mailbox_selection_setup() -> ActorSystemSetup {
  let mut dispatch = DispatchSettings::new();
  let definition =
    MailboxDefinition::new(Some(CapacityLimit::from_count(1)), None).with_push_timeout(PushTimeout::ZERO);
  dispatch.define_mailbox(NAMED_MAILBOX, definition).set_mailbox_kind(NAMED_MAILBOX, MailboxKind::Bounded);
  ActorSystemSetup::empty().and(dispatch)
}

/// Spawns two children with distinct mailbox capacities, each also selecting the default
/// dispatcher (`#select-mailbox`, `#interoperability-with-dispatcher`). On `()`, sends each child
/// three messages. Each child reports the messages it receives.
pub fn mailbox_selection_parent(bounded_delivery: Sender<u32>, configured_delivery: Sender<u32>) -> Behavior<()> {
  Behaviors::setup(move |ctx| {
    let bounded_props = Props::from(MailboxSelector::bounded(2)).with_dispatcher_default();
    let bounded =
      ctx.spawn_with_props(report_delivery(bounded_delivery.clone()), "bounded-mailbox-child", bounded_props);

    let configured_props =
      Props::from(MailboxSelector::from_config(NAMED_MAILBOX)).with_dispatcher_from_config(DEFAULT_DISPATCHER_ID);
    let configured =
      ctx.spawn_with_props(report_delivery(configured_delivery.clone()), "from-config-mailbox-child", configured_props);

    Behaviors::receive(move |_, ()| {
      for number in 1..=3 {
        bounded.tell(number);
        configured.tell(number);
      }
      Behaviors::same()
    })
  })
}

fn report_delivery(delivered: Sender<u32>) -> Behavior<u32> {
  Behaviors::receive(move |_, number| {
    delivered.send(number).expect("delivery receiver lives while the system runs");
    Behaviors::same()
  })
}
