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

//! Why a path gets no remote reference (`RemoteActorRefProvider.scala:730-746`).

use alloc::{borrow::ToOwned, format, string::String};
use core::{error::Error, fmt};

use fraktor_actor_kernel::kernel::actor::actor_path::ActorPath;

use super::{transport::RemoteTransportError, RemoteSettings};

/// What Pekko's `RemoteActorRef` or the transport throws for an address. It is only logged.
#[derive(Debug)]
pub(super) enum RefusedAddress {
  /// The transport has no address towards the other system.
  NoLocalAddress(RemoteTransportError),
  /// The path or its address is wrong. The text says why.
  Illegal(String),
}

impl RefusedAddress {
  /// The path names a system without a host (`RemoteActorRefProvider.scala:730-731`).
  pub(super) fn local_scope(path: &ActorPath) -> Self {
    Self::Illegal(format!("Unexpected local address in RemoteActorRef [Actor[{path}]]"))
  }

  /// The settings do not accept the protocol (`RemoteActorRefProvider.scala:733-746`).
  pub(super) fn wrong_protocol(path: &ActorPath, settings: &RemoteSettings) -> Self {
    let names = settings.artery.accept_protocol_names();
    let expected = if names.len() == 1 { "expected" } else { "expected one of" };
    let accepted: String = names.iter().map(|name| name.as_str().to_owned()).collect();
    Self::Illegal(format!("Wrong protocol of [{path}], {expected} [{accepted}]"))
  }
}

impl fmt::Display for RefusedAddress {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::NoLocalAddress(error) => error.fmt(f),
      | Self::Illegal(reason) => f.write_str(reason),
    }
  }
}

impl Error for RefusedAddress {
  fn source(&self) -> Option<&(dyn Error + 'static)> {
    match self {
      | Self::NoLocalAddress(error) => Some(error),
      | Self::Illegal(_) => None,
    }
  }
}
