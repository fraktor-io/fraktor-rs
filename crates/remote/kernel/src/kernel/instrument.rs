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

//! Metadata that instruments attach to remote messages (`RemoteInstrument.scala`).

mod instrument_diagnostic;
mod instrument_error;
mod instrumented_message;
mod logging_remote_instrument;
mod metadata_entries;
mod remote_instrument;
mod remote_instruments;
mod remote_message;

pub use instrument_diagnostic::InstrumentDiagnostic;
pub use instrument_error::InstrumentError;
pub use instrumented_message::InstrumentedMessage;
pub use logging_remote_instrument::LoggingRemoteInstrument;
pub use metadata_entries::MetadataEntries;
pub use remote_instrument::RemoteInstrument;
pub use remote_instruments::RemoteInstruments;
pub use remote_message::RemoteMessage;
