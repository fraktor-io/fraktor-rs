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

mod journal_error;
mod journal_port;
mod journal_record;
mod journal_write_batch;
mod replay_failure;
mod replay_read;
mod writer_uuid;

pub use journal_error::JournalError;
pub use journal_port::{JournalPort, ReplayResult, WriteResult};
pub use journal_record::JournalRecord;
pub use journal_write_batch::JournalWriteBatch;
pub use replay_failure::ReplayFailure;
pub use replay_read::ReplayRead;
pub use writer_uuid::WriterUuid;
