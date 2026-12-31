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

//! The per-actor state an actor cell keeps beside its behaviour: activity,
//! frames, its children, the supervision messages it sends to them, and the actors
//! it watches.

mod activity;
mod all_for_one_children;
mod cell_setup;
mod creation_failure;
mod discarded_messages;
mod frame;
mod remote_references;
mod supervision_sends;
mod watching;

pub(crate) use activity::CellActivity;
pub(super) use all_for_one_children::AllForOneChildren;
pub(super) use cell_setup::CellSetup;
pub(super) use creation_failure::CreationFailure;
pub(super) use discarded_messages::DiscardedMessages;
pub(crate) use frame::CellFrame;
pub(crate) use remote_references::RemoteReferences;
pub(super) use supervision_sends::SupervisionSends;
pub(crate) use watching::{Registration, Watching};
