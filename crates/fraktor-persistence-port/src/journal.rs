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

//! Journal plugin SPI and the records, write batches, and errors it exchanges.

mod error;
mod journal_port;
mod record;
mod replay_failure;
mod replay_read;
mod write_batch;

pub use error::JournalError;
pub use journal_port::{JournalPort, ReplayResult, WriteResult};
pub use record::JournalRecord;
pub use replay_failure::ReplayFailure;
pub use replay_read::ReplayRead;
pub use write_batch::JournalWriteBatch;
