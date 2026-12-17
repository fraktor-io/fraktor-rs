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

//! In-flight async reply callback state inside `SystemMessageDelivery`.

use fraktor_remote_kernel_domain::system_message::SeqNo;

use super::AdmittedReply;

/// Tracks whether `SystemMessageDelivery` is currently executing an ACK/NACK callback.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DeliveryCallback {
  /// No reply callback is currently running.
  None,
  /// A reply callback is executing while holding the pre-callback retry head snapshot.
  Applying {
    /// Reply currently being applied.
    admitted: AdmittedReply,
    /// Retry head observed when the callback began.
    retry_head: Option<SeqNo>,
  },
}
