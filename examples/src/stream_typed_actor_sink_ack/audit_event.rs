// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Messages of the auditor (`Protocol` of `#actor-sink-ref`).

use fraktor_stream_kernel::kernel::error::StreamError;

/// What a stream tells the auditor.
#[derive(Clone, Debug)]
pub enum AuditEvent {
  /// Carries one stream element.
  Entry(String),
  /// The stream completed.
  Completed,
  /// The stream failed.
  Failed(StreamError),
}
