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

//! Pure transitions of a mailbox's status word and waiting run, and routing
//! decisions for the envelopes that closed and overflowing mailboxes reject.

mod closed_system_message_kind;
mod closed_system_message_route;
mod envelope_payload_class;
mod mailbox_status_word;
mod rejected_envelope_route;
mod run_number;
mod waiting_run_word;

#[cfg(test)]
mod mailbox_routing_test;

pub use closed_system_message_kind::ClosedSystemMessageKind;
pub use closed_system_message_route::ClosedSystemMessageRoute;
pub use envelope_payload_class::EnvelopePayloadClass;
pub use mailbox_status_word::MailboxStatusWord;
pub use rejected_envelope_route::RejectedEnvelopeRoute;
pub use run_number::RunNumber;
pub use waiting_run_word::WaitingRunWord;
