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

//! Category tag for nodes in a [`Props`](crate::props::Props) chain.

/// The category of a [`PropsEntry`](crate::props::PropsEntry) in a `Props` chain.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PropsEntryKind {
  /// A dispatcher selector node (`DispatcherSelector`).
  Dispatcher,
  /// A mailbox selector node (`MailboxSelector`).
  Mailbox,
  /// An actor tag set, including an empty set.
  Tags,
}
