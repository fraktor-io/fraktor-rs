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

//! The message of a cause and the causes behind it.

use alloc::string::String;
use alloc::vec::Vec;
use core::fmt;

use super::RestartCause;
use crate::kernel::actor::supervision::ErrorCause;

/// The message of a [`RestartCause`], with the chain of causes the
/// failure it reports wraps.
///
/// Mirrors the cause chain of the `Throwable` a Pekko `Recreate`
/// carries: the text is the failure's own message, and the chain holds
/// the causes that failure itself answered, nearest first, each with
/// its own name, type and message, so a failure of a restart keeps the
/// failures before it traceable in order. A cause that answers no
/// earlier failure carries an empty chain, and its `Debug` text is the
/// message alone, as a plain message prints.
#[derive(Clone)]
pub(crate) struct CauseMessage {
  /// The failure's own message, or `None` when it has none.
  text: Option<String>,
  /// The causes the reported failure wraps, nearest first.
  caused_by: Vec<RestartCause>,
}

impl CauseMessage {
  /// Returns a message with no chain.
  pub(crate) fn new(text: Option<String>) -> Self {
    Self { text, caused_by: Vec::new() }
  }

  /// Returns a message whose failure wraps `caused_by`, nearest first.
  pub(crate) const fn with_chain(text: Option<String>, caused_by: Vec<RestartCause>) -> Self {
    Self { text, caused_by }
  }

  /// Returns the failure's own message, or `None` when it has none.
  pub(crate) fn text(&self) -> Option<&str> {
    self.text.as_deref()
  }

  /// Returns the causes the reported failure wraps, nearest first.
  pub(crate) fn caused_by(&self) -> &[RestartCause] {
    &self.caused_by
  }

  /// Takes the next value of the user out of the chain, nearest first.
  pub(crate) fn take_cause(&mut self) -> Option<ErrorCause> {
    self.caused_by.iter_mut().find_map(RestartCause::take_cause)
  }
}

impl From<&str> for CauseMessage {
  fn from(text: &str) -> Self {
    Self::new(Some(text.into()))
  }
}

impl From<String> for CauseMessage {
  fn from(text: String) -> Self {
    Self::new(Some(text))
  }
}

impl PartialEq<&str> for CauseMessage {
  fn eq(&self, other: &&str) -> bool {
    self.text.as_deref() == Some(*other)
  }
}

impl fmt::Debug for CauseMessage {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match &self.text {
      | Some(text) => write!(f, "{text:?}")?,
      | None => f.write_str("null")?,
    }
    if !self.caused_by.is_empty() {
      write!(f, " (caused by {:?})", self.caused_by)?;
    }
    Ok(())
  }
}
