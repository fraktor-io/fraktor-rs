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

//! What the receiver knows of the class that a failure names (`ThrowableSupport.scala:73-88`).

/// The class of a received failure, as the receiver knows it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReceivedClass {
  /// No failure has the name.
  Unknown,
  /// The class is known, and no serializer is bound to it or to a supertype.
  Unbound,
  /// The class is known, and only the disabled Java serializer takes it.
  JavaDisabled,
  /// The class is known and has a serializer.
  Bound {
    /// The class has a constructor that takes the text alone.
    takes_text: bool,
    /// The class has a constructor that takes the text and the cause.
    takes_cause: bool,
  },
}
