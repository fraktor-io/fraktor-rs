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

//! Whether a received failure gets its own type back (`ThrowableSupport.fromProtobufThrowable`,
//! `ThrowableSupport.scala:72-110`).

use super::{ReceivedCause, ReceivedClass};

/// What a received failure is read as.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ThrowableVerdict {
  /// Its own type, made from the text.
  Rebuilt,
  /// Its own type, made from the text and the cause.
  RebuiltWithCause,
  /// The replacement, which keeps the name of the class.
  ReplacedUnderItsName,
  /// The replacement, which names the class `unknown`.
  ReplacedUnderNoName,
}

impl ThrowableVerdict {
  /// Judges a failure of `class` that arrived with `cause`.
  ///
  /// The class comes first: without a serializer that can write it, it is not rebuilt, whatever the cause is.
  /// Pekko names only the disabled Java serializer `unknown`. A lookup that fails is an error like that of a
  /// class that cannot be loaded, and the replacement keeps the name (`ThrowableSupport.scala:77-88,106-109`).
  #[must_use]
  pub const fn of(class: ReceivedClass, cause: ReceivedCause) -> Self {
    match class {
      | ReceivedClass::Unknown | ReceivedClass::Unbound => Self::ReplacedUnderItsName,
      | ReceivedClass::JavaDisabled => Self::ReplacedUnderNoName,
      | ReceivedClass::Bound { takes_text, takes_cause } => match cause {
        | ReceivedCause::Absent if takes_text => Self::Rebuilt,
        | ReceivedCause::Failure if takes_cause => Self::RebuiltWithCause,
        | _ => Self::ReplacedUnderItsName,
      },
    }
  }
}
