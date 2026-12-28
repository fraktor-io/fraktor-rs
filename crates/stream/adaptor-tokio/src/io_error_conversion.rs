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

//! `std::io::Error` to [`PortIoError`].

use std::io::{Error, ErrorKind};

use fraktor_stream_port::{IoErrorKind, PortIoError};

/// Converts an operating-system failure into the port's error.
pub(crate) fn to_port_error(error: &Error) -> PortIoError {
  PortIoError::new(port_kind(error), error.to_string())
}

/// Converts an operating-system failure into the port's error, and names what failed.
pub(crate) fn to_port_error_of(subject: &str, error: &Error) -> PortIoError {
  PortIoError::new(port_kind(error), format!("{subject}: {error}"))
}

fn port_kind(error: &Error) -> IoErrorKind {
  match error.kind() {
    | ErrorKind::PermissionDenied => IoErrorKind::PermissionDenied,
    | ErrorKind::InvalidInput => IoErrorKind::InvalidArgument,
    | _ => IoErrorKind::Other,
  }
}
