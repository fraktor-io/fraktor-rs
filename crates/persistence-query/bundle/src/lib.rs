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

//! Demand-driven persistence queries.

#![no_std]
#![deny(missing_docs, clippy::missing_errors_doc, clippy::missing_panics_doc, clippy::doc_markdown)]

extern crate alloc;

mod delivered_ids;
mod durable_state_change;
mod durable_state_store_query;
mod event_envelope;
mod offset;
mod page_call;
mod persistence_id;
mod persistence_query;
mod port_read_journal;
mod query_cursor_stage;
mod read_journal;
mod read_journal_settings;
mod resume;

pub use durable_state_change::DurableStateChange;
pub use durable_state_store_query::DurableStateStoreQuery;
pub use event_envelope::EventEnvelope;
pub use offset::Offset;
pub use persistence_id::PersistenceId;
pub use persistence_query::PersistenceQuery;
pub use port_read_journal::{PortReadJournal, RegistryReadJournal};
pub use read_journal::{
  CurrentEventsByPersistenceIdQuery, CurrentEventsByTagQuery, CurrentPersistenceIdsQuery, EventsByPersistenceIdQuery,
  EventsByTagQuery, PersistenceIdsQuery, ReadJournal,
};
pub use read_journal_settings::ReadJournalSettings;
