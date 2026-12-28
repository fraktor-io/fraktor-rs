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

//! The metadata that remote instruments attach to an envelope (`RemoteInstrument.scala:165-460`).

mod entry_match;
mod instrument_id;
mod metadata_entry;

#[cfg(test)]
#[path = "instrument_metadata_test.rs"]
mod tests;

pub use entry_match::EntryMatch;
pub use instrument_id::InstrumentId;
pub use metadata_entry::MetadataEntry;
