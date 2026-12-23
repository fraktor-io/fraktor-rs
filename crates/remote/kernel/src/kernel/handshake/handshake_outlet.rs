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

//! Where the outbound lane of an association sends its output.

use super::OutboundItem;
use crate::kernel::compression::AssociationCompression;

/// The downstream of the outbound lane.
pub trait HandshakeOutlet<M> {
  /// Pushes one element downstream; the lane pushes only after a pull.
  fn push(&mut self, item: OutboundItem<M>);

  /// Pushes a user message for a peer that shares `tables`. Only the ordinary stream compresses
  /// (`Association.scala:859,924`), so other outlets push the message as it is.
  fn push_user(&mut self, message: M, _tables: &AssociationCompression) {
    self.push(OutboundItem::User(message));
  }
}
