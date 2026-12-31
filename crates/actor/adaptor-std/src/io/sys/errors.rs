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

//! The failures of the operating system as the kernel tells them apart.

use std::io::{Error, ErrorKind};

use fraktor_actor_port::io::errors::{IoError, IoErrorKind, IoPhase};

/// The failure of a call that the host made in `phase`.
pub fn io_error(error: &Error, phase: IoPhase) -> IoError {
  let kind = match error.kind() {
    | ErrorKind::WouldBlock => IoErrorKind::WouldBlock,
    | ErrorKind::Unsupported => IoErrorKind::Unsupported,
    | ErrorKind::AddrInUse => IoErrorKind::AddressInUse,
    | ErrorKind::AddrNotAvailable => IoErrorKind::AddressNotAvailable,
    | ErrorKind::ConnectionRefused => IoErrorKind::ConnectionRefused,
    | ErrorKind::ConnectionReset => IoErrorKind::ConnectionReset,
    | ErrorKind::BrokenPipe => IoErrorKind::BrokenPipe,
    | ErrorKind::WriteZero => IoErrorKind::WriteZero,
    | ErrorKind::TimedOut => IoErrorKind::TimedOut,
    | ErrorKind::PermissionDenied => IoErrorKind::PermissionDenied,
    | ErrorKind::NotFound => IoErrorKind::NotFound,
    | _ => IoErrorKind::Other,
  };
  let text = error.to_string();
  let failure = IoError::new(kind, phase);
  match error.raw_os_error() {
    | Some(code) => {
      // `IoError` shows the code itself.
      let description = text.strip_suffix(&format!(" (os error {code})")).unwrap_or(&text);
      failure.with_os_code(code).with_description(description)
    },
    | None => failure.with_description(text),
  }
}

/// Whether the host has no sockets of the family that was asked for.
pub fn is_missing_family(error: &Error) -> bool {
  #[cfg(unix)]
  let missing = libc::EAFNOSUPPORT;
  #[cfg(windows)]
  let missing = windows_sys::Win32::Networking::WinSock::WSAEAFNOSUPPORT;
  error.raw_os_error() == Some(missing)
}

/// The failure of a request for a selector or a socket that is closed.
pub const fn closed_error(phase: IoPhase) -> IoError {
  IoError::new(IoErrorKind::Closed, phase)
}
