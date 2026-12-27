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

//! What a transport needs of its associations (`ArteryTransport.scala:648-664`, `735-744`,
//! `Association.scala:1210-1262`).

use alloc::boxed::Box;
use core::{future::Future, pin::Pin};

use crate::kernel::{artery::outbound::TimedAssociation, flush::FlushedAssociation};

/// An association of a [`TcpTransport`](super::TcpTransport).
pub trait TransportAssociation: FlushedAssociation + TimedAssociation {
  /// Waits for the end of the outbound streams, whether they fail or not
  /// ([`OutboundStreams::streams_completed`](crate::kernel::artery::outbound::OutboundStreams::streams_completed)).
  fn streams_completed(&self) -> Pin<Box<dyn Future<Output = ()> + Send + '_>>;

  /// The transport has removed the association, because it was not used for a long time
  /// ([`OutboundStreams::remove`](crate::kernel::artery::outbound::OutboundStreams::remove)).
  fn removed_after_quarantined(&self);
}
