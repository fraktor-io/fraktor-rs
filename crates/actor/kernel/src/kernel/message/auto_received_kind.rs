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

//! The messages that the cell of an actor handles itself.

/// Which of the messages that the cell handles itself a message is, as the
/// cases of Pekko's `ActorCell.autoReceiveMessage` tell them apart
/// (`ActorCell.scala:591-597`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum AutoReceivedKind {
  /// A [`Terminated`](crate::kernel::actor::Terminated).
  Terminated,
  /// An [`AddressTerminated`](crate::kernel::actor::death_watch::AddressTerminated).
  AddressTerminated,
  /// A [`Kill`](crate::kernel::actor::Kill).
  Kill,
  /// A [`PoisonPill`](crate::kernel::actor::PoisonPill).
  PoisonPill,
  /// An [`ActorSelectionMessage`](crate::kernel::actor::actor_selection::ActorSelectionMessage).
  Selection,
  /// An [`Identify`](crate::kernel::actor::Identify).
  Identify,
}
