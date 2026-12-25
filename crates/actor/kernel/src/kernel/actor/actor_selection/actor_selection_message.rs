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

//! The message that carries a selection to a reference it cannot walk through.

use alloc::vec::Vec;
use core::fmt;

use super::SelectionPathElement;
use crate::kernel::actor::Identify;
use crate::kernel::message::Message;

/// A message together with the path elements that are still to be resolved.
///
/// Mirrors `org.apache.pekko.actor.ActorSelectionMessage`
/// (`ActorSelection.scala:291-305`). A selection sends one to a reference
/// that it cannot walk through, for example a remote one. The cell of the
/// actor that receives it goes on with the selection from there
/// (`ActorCell.scala:603-607`), so the actor itself never sees it.
#[derive(Clone)]
pub struct ActorSelectionMessage {
  message: Message,
  elements: Vec<SelectionPathElement>,
  wildcard_fan_out: bool,
}

impl ActorSelectionMessage {
  /// Creates a message for the actors that `elements` select.
  ///
  /// `wildcard_fan_out` says that a pattern earlier in the path has matched
  /// several children. A branch that finds nobody is then silent.
  pub const fn new(message: Message, elements: Vec<SelectionPathElement>, wildcard_fan_out: bool) -> Self {
    Self { message, elements, wildcard_fan_out }
  }

  /// Returns the message for the selected actors.
  pub const fn message(&self) -> &Message {
    &self.message
  }

  /// Returns the path elements that are still to be resolved.
  pub fn elements(&self) -> &[SelectionPathElement] {
    &self.elements
  }

  /// Returns whether an earlier pattern has matched several children.
  pub const fn wildcard_fan_out(&self) -> bool {
    self.wildcard_fan_out
  }

  /// Returns the [`Identify`] it carries, if it carries one.
  pub fn identify_request(&self) -> Option<&Identify> {
    self.message.downcast_ref::<Identify>()
  }
}

impl fmt::Display for ActorSelectionMessage {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(formatter, "ActorSelectionMessage({},Vector(", self.message.display_text())?;
    for (index, element) in self.elements.iter().enumerate() {
      let separator = if index == 0 { "" } else { ", " };
      write!(formatter, "{separator}{element}")?;
    }
    write!(formatter, "),{})", self.wildcard_fan_out)
  }
}

impl fmt::Debug for ActorSelectionMessage {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    fmt::Display::fmt(self, formatter)
  }
}
