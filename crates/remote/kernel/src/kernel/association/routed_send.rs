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

//! Outbound message handed to [`super::RemoteAssociation::send_routed`] (`Association.scala:398-508`).

use fraktor_remote_kernel_domain::association_state::OutboundMessageKind;

use crate::kernel::queue_distribution::SelectionPathElement;

/// One outbound message together with everything the Artery stream selection depends on.
pub struct RoutedSend<'a, M> {
  /// Message category deciding quarantine gating and the control-stream policy.
  pub kind: OutboundMessageKind,
  /// Recipient path matched against the priority and large-message destinations.
  pub path: &'a str,
  /// Recipient path UID selecting the ordinary lane of a user message.
  pub path_uid: u64,
  /// Elements of an actor selection, which select its ordinary lane instead of `path_uid`
  /// (`Association.scala:441-447`). Empty for every other kind.
  pub selection: &'a [SelectionPathElement],
  /// Serialized payload size checked against the frame budget of the selected stream.
  pub payload_len: usize,
  /// Message to route.
  pub message: M,
}
