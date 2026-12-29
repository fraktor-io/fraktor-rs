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

//! Ring entry pairing a [`Routee`] with its canonical path representation.

use alloc::string::{String, ToString};
use core::fmt;

use fraktor_actor_domain::actor::Address;

use crate::kernel::actor::actor_path::ActorPath;
use crate::kernel::actor::actor_selection::ActorSelection;
use crate::kernel::routing::Routee;

/// A [`Routee`] as [`ConsistentHash`](crate::kernel::routing::ConsistentHash) places it: by a text with the full
/// address of the routee.
///
/// A local reference carries no host and no port. Its text takes them from the address of the system that holds
/// the router, so that routers on different nodes place the same routees alike.
///
/// Mirrors `org.apache.pekko.routing.ConsistentRoutee` (`ConsistentHashing.scala:443-457`).
#[derive(Clone, Debug)]
pub struct ConsistentRoutee {
  routee: Routee,
  self_address: Address,
}

impl ConsistentRoutee {
  /// Pairs `routee` with `self_address`, the address other systems reach this system at.
  #[must_use]
  pub const fn new(routee: Routee, self_address: Address) -> Self {
    Self { routee, self_address }
  }

  /// Returns the routee.
  #[must_use]
  pub const fn routee(&self) -> &Routee {
    &self.routee
  }

  /// The path with an address (`ConsistentHashing.scala:451-456`).
  fn full_text(&self, path: &ActorPath) -> String {
    let address = path.root().address();
    if address.host().is_none() && address.port().is_none() {
      path.to_string_with_address(&self.self_address)
    } else {
      path.to_string()
    }
  }

  /// The elements of `selection` with a `/` in front, as `ActorSelection.pathString` has them
  /// (`ActorSelection.scala:130`). An anchor that is a root ends with a `/` of its own.
  fn path_string(selection: &ActorSelection, anchor: &str) -> String {
    let whole = selection.to_serialization_format();
    let elements = whole.strip_prefix(anchor).unwrap_or(&whole);
    let mut text = String::from("/");
    text.push_str(elements.strip_prefix('/').unwrap_or(elements));
    text
  }
}

impl fmt::Display for ConsistentRoutee {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    match &self.routee {
      | Routee::ActorRef(actor_ref) => formatter.write_str(&self.full_text(&actor_ref.path())),
      | Routee::ActorSelection(selection) => {
        let anchor = selection.anchor().path();
        formatter.write_str(&self.full_text(&anchor))?;
        formatter.write_str(&Self::path_string(selection, &anchor.to_string()))
      },
      | other => write!(formatter, "{other:?}"),
    }
  }
}
