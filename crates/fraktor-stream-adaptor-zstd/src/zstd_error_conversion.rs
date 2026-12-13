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

//! libzstd error codes as port failures.

use fraktor_stream_port::{IoErrorKind, PortIoError};
use zstd::zstd_safe::get_error_name;

/// The `ZstdException` of the libzstd error `code`.
pub(crate) fn zstd_error(code: usize) -> PortIoError {
  PortIoError::new(IoErrorKind::Zstd, get_error_name(code))
}
