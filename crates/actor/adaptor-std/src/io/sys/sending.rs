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

//! Writes to a connection.

use std::ffi::c_int;
use std::io::Result;

use socket2::Socket;

/// A write to a closed connection fails, and does not end the process by a signal. The sockets of Apple hosts
/// have an option for this, which `socket2` sets.
#[cfg(all(unix, not(target_vendor = "apple")))]
const FLAGS: c_int = libc::MSG_NOSIGNAL;
#[cfg(not(all(unix, not(target_vendor = "apple"))))]
const FLAGS: c_int = 0;

/// Writes the first bytes of `src`.
pub fn send_bytes(socket: &Socket, src: &[u8]) -> Result<usize> {
  socket.send_with_flags(src, FLAGS)
}
