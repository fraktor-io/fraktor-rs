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

//! Per-parent children container, supervision records, and per-actor metadata.
//!
//! Mirrors Pekko's `ChildrenContainer` (`actor/dungeon/ChildrenContainer.scala`)
//! and `Children` (`actor/dungeon/Children.scala`): each parent owns its own
//! child map, restart records, dying set, wait reason, function references, and
//! child-name counter, taking no system-wide lock when children start or stop.

mod actor_node;
mod child_record;
mod child_stats;
mod container;
mod hub;
mod reserve_error;
mod reserved_name;
mod wait_reason;

pub(crate) use actor_node::ActorNode;
pub(super) use child_record::ChildRecord;
pub(super) use child_stats::ChildStats;
pub(super) use container::ChildrenState;
pub(crate) use hub::ChildrenHub;
pub(super) use hub::DeferredDrops;
pub(super) use reserve_error::ReserveError;
pub(super) use reserved_name::ReservedName;
pub(super) use wait_reason::WaitReason;
