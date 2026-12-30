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

//! When a socket option is applied.

use fraktor_actor_domain::io::SocketOptionPhase;

/// When a socket option is applied. Mirrors the hooks of `Inet.SocketOption`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OptionPhase {
  /// Before a listener is bound, and before an outgoing connection is bound or connected.
  BeforeBind,
  /// After an outgoing connection is connected, and when an incoming one is adopted.
  AfterConnect,
}

impl OptionPhase {
  pub(super) const fn from_domain(phase: SocketOptionPhase) -> Self {
    match phase {
      | SocketOptionPhase::BeforeBind => Self::BeforeBind,
      | SocketOptionPhase::AfterConnect => Self::AfterConnect,
    }
  }

  pub(super) const fn into_domain(self) -> SocketOptionPhase {
    match self {
      | Self::BeforeBind => SocketOptionPhase::BeforeBind,
      | Self::AfterConnect => SocketOptionPhase::AfterConnect,
    }
  }
}
