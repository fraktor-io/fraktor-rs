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

//! Read-journal query SPI and the envelopes, changes, offsets, and errors it returns.

mod query_page;
mod read_journal_change;
mod read_journal_envelope;
mod read_journal_error;
mod read_journal_offset;
mod read_journal_port;

pub use query_page::QueryPage;
pub use read_journal_change::ReadJournalChange;
pub use read_journal_envelope::ReadJournalEnvelope;
pub use read_journal_error::ReadJournalError;
pub use read_journal_offset::ReadJournalOffset;
pub use read_journal_port::ReadJournalPort;
