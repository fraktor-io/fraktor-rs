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

//! Snapshot store plugin SPI and the records, selection bounds, and errors it exchanges.

mod snapshot_error;
mod snapshot_record;
mod snapshot_selection;
mod snapshot_store_port;

pub use snapshot_error::SnapshotError;
pub use snapshot_record::SnapshotRecord;
pub use snapshot_selection::SnapshotSelection;
pub use snapshot_store_port::SnapshotStorePort;
