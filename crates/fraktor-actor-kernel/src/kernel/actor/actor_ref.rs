// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Actor reference handle types.

mod actor_ref_value;
mod actor_uid;
mod creator_key;
mod endpoint;
mod parent_cell;
mod single_child;
mod uid_selector;
mod weak_actor_ref;

pub(crate) use actor_ref_value::next_actor_id;
pub(crate) use actor_ref_value::next_actor_ref;
pub(crate) use actor_ref_value::next_actor_uid;
pub use actor_ref_value::ActorRef;
pub(crate) use actor_ref_value::ActorRefKind;
pub(crate) use actor_ref_value::UNDEFINED_UID;
pub(crate) use actor_uid::ActorUid;
pub(crate) use creator_key::CreatorKey;
pub(crate) use endpoint::DeadLettersEndpoint;
pub(crate) use endpoint::Endpoint;
pub(crate) use endpoint::GatedBoundary;
pub(crate) use endpoint::RoutedBoundary;
pub(crate) use endpoint::SystemRoute;
pub(crate) use parent_cell::ParentCell;
pub(crate) use single_child::SingleChild;
pub(crate) use uid_selector::UidSelector;
pub use weak_actor_ref::WeakActorRef;
