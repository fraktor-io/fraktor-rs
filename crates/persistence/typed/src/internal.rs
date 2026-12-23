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

//! The behavior that hosts an aggregate, and the hidden actor that stores its events.

mod continuation_behavior;
mod effector_cell;
mod effector_host;
mod event_sourced_store_actor;
mod failure_text;
mod input;
mod journal_call;
mod journal_call_guard;
mod signal_guard;
mod store_message;
mod store_reply;

pub(crate) use continuation_behavior::{ContinuationBehavior, StoredContinuation};
pub(crate) use effector_cell::EffectorCell;
pub(crate) use effector_host::EffectorHost;
pub(crate) use event_sourced_store_actor::EventSourcedStoreActor;
pub(crate) use failure_text::failure_text;
pub(crate) use input::Input;
pub(crate) use journal_call::JournalCall;
pub(crate) use journal_call_guard::JournalCallGuard;
pub(crate) use signal_guard::{contains_whole_actor, innermost, SignalGuard};
pub(crate) use store_message::StoreMessage;
pub(crate) use store_reply::{StoreAnswer, StoreReply};
