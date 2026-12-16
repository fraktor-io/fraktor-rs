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

//! A classic parent whose children use the default mailbox and a mailbox named in code.

mod delivery_reporter;
mod mailbox_parent;

pub use delivery_reporter::DeliveryReporter;
use fraktor_actor_kernel::kernel::actor::{
  dispatch_settings::{CapacityLimit, DispatchSettings, MailboxDefinition, MailboxKind, PushTimeout},
  setup::ActorSystemSetup,
};
pub use mailbox_parent::{MailboxParent, SEND_NUMBERS};

/// The mailbox name the `from-config-mailbox-child` selects with `Props::with_mailbox`.
pub const NAMED_MAILBOX: &str = "my-app.bounded-mailbox";

/// Registers a bounded mailbox of capacity one under [`NAMED_MAILBOX`].
#[must_use]
pub fn mailbox_selection_setup() -> ActorSystemSetup {
  let mut dispatch = DispatchSettings::new();
  let definition =
    MailboxDefinition::new(Some(CapacityLimit::from_count(1)), None).with_push_timeout(PushTimeout::ZERO);
  dispatch.define_mailbox(NAMED_MAILBOX, definition).set_mailbox_kind(NAMED_MAILBOX, MailboxKind::Bounded);
  ActorSystemSetup::empty().and(dispatch)
}
