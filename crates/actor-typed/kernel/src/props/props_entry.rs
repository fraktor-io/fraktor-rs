// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! A single configuration node in a [`Props`](crate::props::Props) chain.

use fraktor_actor_typed_domain::props::PropsEntryKind;

use crate::props::{ActorTags, DispatcherSelector, MailboxSelector};

/// One configuration node stored in a [`Props`](crate::props::Props) chain.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PropsEntry {
  /// A dispatcher selector node.
  Dispatcher(DispatcherSelector),
  /// A mailbox selector node.
  Mailbox(MailboxSelector),
  /// An actor tag set.
  Tags(ActorTags),
}

impl PropsEntry {
  /// Returns the kind tag of this entry.
  #[must_use]
  pub const fn kind(&self) -> PropsEntryKind {
    match self {
      | Self::Dispatcher(_) => PropsEntryKind::Dispatcher,
      | Self::Mailbox(_) => PropsEntryKind::Mailbox,
      | Self::Tags(_) => PropsEntryKind::Tags,
    }
  }

  /// Returns the dispatcher selector code (`0` for non-dispatcher nodes).
  #[must_use]
  pub const fn dispatcher_code(&self) -> u8 {
    match self {
      | Self::Dispatcher(selector) => selector.kind_code(),
      | Self::Mailbox(_) | Self::Tags(_) => 0,
    }
  }
}
