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

//! Pure transitions of a mailbox's status word, waiting run and queue use, and routing
//! decisions for the envelopes that closed and overflowing mailboxes reject and
//! for the messages told and the system messages sent to a reference that
//! names no actor. Also which system messages an actor sets aside, and where the cell
//! of an actor is once its mailbox closes.

mod cell_place;
mod closed_system_message_kind;
mod closed_system_message_route;
mod empty_reference_route;
mod empty_reference_system_route;
mod envelope_payload_class;
mod mailbox_status_word;
mod queue_use_word;
mod rejected_envelope_route;
mod selection_carriage;
mod system_stash_level;
mod waiting_run_word;

#[cfg(test)]
mod empty_reference_route_test;
#[cfg(test)]
mod empty_reference_system_route_test;
#[cfg(test)]
mod mailbox_routing_test;
#[cfg(test)]
mod system_stash_level_test;

pub use cell_place::CellPlace;
pub use closed_system_message_kind::ClosedSystemMessageKind;
pub use closed_system_message_route::ClosedSystemMessageRoute;
pub use empty_reference_route::EmptyReferenceRoute;
pub use empty_reference_system_route::EmptyReferenceSystemRoute;
pub use envelope_payload_class::EnvelopePayloadClass;
pub use mailbox_status_word::MailboxStatusWord;
pub use queue_use_word::QueueUseWord;
pub use rejected_envelope_route::RejectedEnvelopeRoute;
pub use selection_carriage::SelectionCarriage;
pub use system_stash_level::SystemStashLevel;
pub use waiting_run_word::WaitingRunWord;
