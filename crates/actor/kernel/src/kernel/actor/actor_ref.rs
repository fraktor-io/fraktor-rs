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

mod actor_ref_core;
mod actor_ref_identity;
mod actor_ref_impl;
mod actor_uid;
mod creator_key;
mod endpoint;
mod erased_classic_ref_handle;
mod function_refs;
mod parent_cell;
mod remote_ref_endpoint;
mod single_child;
mod tree_access;
mod uid_selector;
mod weak_actor_ref;

use crate::kernel::sync::Arc;
pub(crate) use actor_ref_core::ActorRefCore;
pub(crate) use actor_ref_identity::ActorRefIdentity;
pub(crate) use actor_ref_impl::next_actor_id;
pub(crate) use actor_ref_impl::next_actor_ref;
pub(crate) use actor_ref_impl::next_actor_uid;
pub(crate) use actor_ref_impl::ActorRefKind;
pub(crate) use actor_ref_impl::UNDEFINED_UID;
pub(crate) use actor_uid::ActorUid;
pub(crate) use creator_key::CreatorKey;
pub(crate) use endpoint::DeadLettersEndpoint;
pub(crate) use endpoint::Endpoint;
pub(crate) use endpoint::RemoteEndpoint;
pub(crate) use endpoint::RoutedBoundary;
pub(crate) use endpoint::SystemRoute;
#[doc(hidden)]
pub use erased_classic_ref_handle::ErasedClassicRefHandle;
pub(crate) use parent_cell::ParentCell;
pub use remote_ref_endpoint::RemoteRefEndpoint;
pub(crate) use single_child::SingleChild;
pub(crate) use uid_selector::UidSelector;
pub use weak_actor_ref::WeakActorRef;

/// A handle that lets a caller address one actor.
///
/// Mirrors `org.apache.pekko.actor.ActorRef`. It carries an identifier, a
/// generation number, the path of the actor, and where its messages go: the
/// actor's mailbox, or a shard boundary for a handle without a cell behind
/// it. A handle to a re-created actor carries a new identifier, so it does
/// not compare equal to the handle of the actor it replaced. Equality and
/// hashing use the identifier and generation for local handles, and the path
/// and incarnation UID for unresolved remote references created with
/// [`ActorRef::for_remote_path`]; the endpoint never takes part in comparing
/// two handles.
///
/// A handle is one pointer, and its clones share what it points to. The handle
/// that [`ActorRef::no_sender`] returns points to nothing, as the `null` of
/// Pekko's `Actor.noSender` does, so a message without a sender counts no
/// reference.
pub struct ActorRef {
  core: Option<Arc<ActorRefCore>>,
}
