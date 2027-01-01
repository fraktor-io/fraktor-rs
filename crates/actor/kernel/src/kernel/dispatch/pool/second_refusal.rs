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

//! The second refusal of a mailbox, which several reports carry.

use alloc::boxed::Box;
use alloc::string::{String, ToString};
use core::fmt;

use super::Refusal;
use crate::kernel::actor::supervision::ErrorCause;

/// The refusal that ends the second attempt to hand a mailbox to its executor.
///
/// Pekko publishes the exception of that attempt and then throws it, so the
/// reports of its caller carry the same one (`Dispatcher.scala:159-165`,
/// `actor/dungeon/Dispatch.scala:136-149`). The copies of this value share the
/// refusal in the same way.
///
/// The last copy drops the refusal, also when nobody is left to report it. [`ErrorCause`] keeps the
/// panic of that drop inside.
#[derive(Clone)]
pub(crate) struct SecondRefusal {
  text: String,
  cause: ErrorCause,
}

impl fmt::Debug for SecondRefusal {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_tuple("SecondRefusal").field(&self.text).finish()
  }
}

impl SecondRefusal {
  /// Keeps `refusal` for the reports.
  pub(crate) fn new(refusal: Refusal) -> Self {
    let refusal = refusal.into_rejection();
    Self { text: refusal.to_string(), cause: ErrorCause::from_payload(Box::new(refusal)) }
  }

  /// Returns the text of the refusal and the refusal itself.
  pub(crate) fn into_parts(self) -> (String, ErrorCause) {
    (self.text, self.cause)
  }
}
