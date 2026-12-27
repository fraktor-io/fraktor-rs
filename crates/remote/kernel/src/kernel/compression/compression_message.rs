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

//! The control messages that share compression tables (`CompressionProtocol.scala:27-73`).

use fraktor_actor_kernel::kernel::sync::Arc;
use fraktor_remote_kernel_domain::compression_table::TableVersion;

use super::{CompressionTable, TableKind};
use crate::kernel::control::UniqueAddress;

/// A `CompressionMessage` of the control stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CompressionMessage {
  /// `from` offers a table for the frames sent to it.
  Advertisement {
    /// What the table holds.
    kind: TableKind,
    /// The system that built the table and decompresses with it.
    from: UniqueAddress,
    /// The table; its origin UID names the system that is to use it.
    table: CompressionTable<Arc<str>>,
  },
  /// `from` uses table `version` from now on.
  Ack {
    /// What the table holds.
    kind: TableKind,
    /// The system that installed the table.
    from: UniqueAddress,
    /// The installed version.
    version: TableVersion,
  },
}
