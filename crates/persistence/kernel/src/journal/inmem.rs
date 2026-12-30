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

//! The in-memory journal for tests (`InmemJournal.scala`).

mod inmem_journal;
mod inmem_journal_operation;
mod inmem_journal_settings;
mod inmem_messages;
#[doc(hidden)]
pub mod protocol;

pub use inmem_journal::InmemJournal;
pub use inmem_journal_operation::InmemJournalOperation;
pub use inmem_journal_settings::InmemJournalSettings;
