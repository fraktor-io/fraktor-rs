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
pub(crate) mod call;
mod journal_settings;
#[doc(hidden)]
pub mod protocol;
mod replay;
mod replay_filter;
mod replay_filter_settings;
mod replay_forwarder;
mod resequencer;
mod write_request;

pub use async_write_journal::AsyncWriteJournal;
pub use journal_settings::JournalSettings;
pub use replay_filter_settings::ReplayFilterSettings;
