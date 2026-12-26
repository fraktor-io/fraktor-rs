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

//! The text and type name of the values a failure can throw.

use alloc::boxed::Box;
use alloc::string::{String, ToString};
use alloc::vec::Vec;
use core::any::Any;
use core::error::Error;
use core::fmt;

use crate::kernel::actor::setup::Setup;

use core::any;

#[cfg(test)]
#[path = "failure_descriptions_test.rs"]
mod tests;

/// Tells the system how to describe the values its actors panic with.
///
/// Pekko logs a failure with the `getMessage` of the `Throwable` and names
/// its runtime class (`SupervisorStrategy.logFailure`,
/// `FaultHandling.scala:404-412`). A Rust panic carries a
/// `Box<dyn Any + Send>`, from which neither the text nor the name of the
/// type can be read back. The catcher reads a `&str` or a `String` payload
/// as text, and the system reads a `Box<dyn Error + Send + Sync>` payload
/// through `Display`. Any other type is described only when it is listed
/// here with [`with`](Self::with); an unlisted one keeps no text and the
/// name of the erased box, as before.
#[derive(Clone, Default)]
pub struct FailureDescriptions {
  names: Vec<&'static str>,
  texts: Vec<fn(&(dyn Any + Send)) -> Option<String>>,
}

impl Setup for FailureDescriptions {}

impl FailureDescriptions {
  /// Returns descriptions that list no type.
  pub fn empty() -> Self {
    Self::default()
  }

  /// Returns these descriptions with the panic payload `T` described by its
  /// `Display` form and named by `core::any::type_name::<T>()`.
  #[must_use]
  pub fn with<T: fmt::Display + Any + Send>(mut self) -> Self {
    self.names.push(any::type_name::<T>());
    self.texts.push(|payload| payload.downcast_ref::<T>().map(T::to_string));
    self
  }

  /// Returns the name of the type and the text of `payload`, or `None` when
  /// the payload is neither listed nor a boxed error.
  pub(crate) fn describe(&self, payload: &(dyn Any + Send)) -> Option<(&'static str, String)> {
    let listed = self.names.iter().zip(&self.texts).find_map(|(name, text)| text(payload).map(|text| (*name, text)));
    listed.or_else(|| {
      payload
        .downcast_ref::<Box<dyn Error + Send + Sync>>()
        .map(|error| (any::type_name::<Box<dyn Error + Send + Sync>>(), error.to_string()))
    })
  }
}

impl fmt::Debug for FailureDescriptions {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.debug_list().entries(&self.names).finish()
  }
}
