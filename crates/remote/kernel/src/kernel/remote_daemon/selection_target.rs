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

//! Where a selection goes below the remote daemon (`RemoteDaemon.scala:195-212`).

use alloc::{string::String, vec::Vec};

use fraktor_actor_kernel::kernel::{
  actor::actor_selection::{ActorSelectionMessage, SelectionPathElement},
  message::Message,
};

/// The names up to the first pattern, and what the child of these names gets.
pub(super) struct SelectionTarget {
  pub(super) names: Vec<String>,
  /// The message of the selection, or the selection that is left from the first pattern on.
  pub(super) message: Message,
}

impl From<&ActorSelectionMessage> for SelectionTarget {
  fn from(selection: &ActorSelectionMessage) -> Self {
    let elements = selection.elements();
    let mut names = Vec::new();
    for (index, element) in elements.iter().enumerate() {
      match element {
        | SelectionPathElement::ChildName(name) => names.push(name.clone()),
        | SelectionPathElement::Parent => drop(names.pop()),
        | SelectionPathElement::ChildPattern(_) => {
          let rest = ActorSelectionMessage::new(
            selection.message().clone(),
            elements[index..].to_vec(),
            selection.wildcard_fan_out(),
          );
          return Self { names, message: Message::new(rest) };
        },
      }
    }
    Self { names, message: selection.message().clone() }
  }
}
