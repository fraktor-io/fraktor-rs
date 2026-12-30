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

//! An accepted socket on its way to the selector that registers it.

use alloc::boxed::Box;
use core::any::Any;

/// An accepted socket on its way to the selector that registers it.
///
/// The box owns the socket: [`adopt`](super::IoSelector::adopt) takes it, and a drop closes it. Only the
/// transport that made the box looks into it.
pub trait AcceptedTcpStream: Any + Send + Sync {
  /// Turns the box into one that the transport can downcast to its own type.
  fn into_any(self: Box<Self>) -> Box<dyn Any + Send + Sync>;
}
