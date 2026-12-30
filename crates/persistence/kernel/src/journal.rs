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

//! The actor that runs a journal plugin, and the messages it takes.

mod async_write_journal;
mod async_write_journal_error;
pub(crate) mod call;
mod event_journal;
pub mod inmem;
mod journal_settings;
#[doc(hidden)]
pub mod protocol;
mod replay;
mod replay_filter;
mod replay_filter_error;
mod replay_filter_settings;
mod replay_forwarder;
mod resequencer;
mod serialized_journal;
mod write_request;

pub use async_write_journal::AsyncWriteJournal;
pub use async_write_journal_error::AsyncWriteJournalError;
pub use event_journal::{EventJournal, EventJournalFuture, EventRecoveryCallback};
pub use journal_settings::JournalSettings;
pub use replay_filter_error::ReplayFilterError;
pub use replay_filter_settings::ReplayFilterSettings;
