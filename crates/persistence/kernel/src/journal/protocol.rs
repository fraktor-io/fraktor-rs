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

//! The messages between a persistent actor and a journal.
//!
//! Hidden, because Pekko keeps them for its own modules
//! (`JournalProtocol.scala`, `Persistent.scala`).

mod atomic_write;
mod delete_messages_failure;
mod delete_messages_success;
mod delete_messages_to;
mod non_persistent_repr;
mod persistent_envelope;
mod replay_batch_response;
mod replay_control;
mod replay_messages;
mod replay_response;
mod write_messages;
mod write_response;

pub use atomic_write::AtomicWrite;
pub use delete_messages_failure::DeleteMessagesFailure;
pub use delete_messages_success::DeleteMessagesSuccess;
pub use delete_messages_to::DeleteMessagesTo;
pub use non_persistent_repr::NonPersistentRepr;
pub use persistent_envelope::PersistentEnvelope;
pub use replay_batch_response::ReplayBatchResponse;
pub use replay_control::ReplayControl;
pub use replay_messages::ReplayMessages;
pub use replay_response::ReplayResponse;
pub use write_messages::WriteMessages;
pub use write_response::WriteResponse;
