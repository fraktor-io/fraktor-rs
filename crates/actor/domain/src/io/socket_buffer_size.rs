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

//! Byte counts accepted by the Internet socket buffer options.

#[cfg(test)]
#[path = "socket_buffer_size_test.rs"]
mod tests;

/// Returns the requested byte count for a receive or send buffer if it is positive.
#[must_use]
pub const fn socket_buffer_size(bytes: i32) -> Option<i32> {
  if bytes > 0 {
    Some(bytes)
  } else {
    None
  }
}
