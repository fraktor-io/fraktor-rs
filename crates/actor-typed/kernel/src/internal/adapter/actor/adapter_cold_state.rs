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

//! Cold per-incarnation context state allocated lazily for a typed actor.

use alloc::{boxed::Box, sync::Arc, vec::Vec};
use core::{
  any::{Any, TypeId},
  cell::OnceCell,
};

use fraktor_actor_kernel::kernel::{drop_one_by_one::DropOneByOne, message::Message};

use crate::{
  actor_ref::ActorRef,
  behavior::Behavior,
  context::{EffectorScope, ErasedMessageAdapter},
  internal::{
    adapter::{logger::KernelActorLogger, KernelActorSystemView},
    context::erased::FailedUnstash,
    timer::{actor::ActorTimers, ErasedTimerPayload},
  },
};

/// The type of a message, and the function of the user that adapts one.
type RegisteredMessageAdapter = (TypeId, ErasedMessageAdapter<Box<dyn Any + Send>>);

/// The type of a message, and what turns one into the payload that its message
/// adapter takes.
pub(crate) type MessageAdapterExtractor = (TypeId, fn(Message) -> Result<Box<dyn Any + Send>, Message>);

/// Cold per-incarnation context state behind [`ActorAdapterState`](super::ActorAdapterState).
///
/// Allocated on first use so leaf actors that never access timers, message
/// adapters, logger, system view, `self_ref`, receive timeout, stash failure
/// recovery, or effector scopes pay only one 8-byte pointer in `ActorAdapter`.
///
/// Mirrors Pekko's lazy `_ctx: ActorContextAdapter[T]` (`ActorAdapter.scala:71-77`)
/// and `ActorContextImpl` (`ActorContextImpl.scala:109-126`).
///
/// The values of the user in here go while the actor ends, maybe behind a behavior whose drop
/// panicked. So each of them keeps the panic of its own drop inside ([`DropOneByOne`]).
pub(crate) struct ActorAdapterColdState<T: 'static> {
  pub(crate) message_adapters: DropOneByOne<Vec<RegisteredMessageAdapter>>,
  pub(crate) message_adapter_extractors: Vec<MessageAdapterExtractor>,
  pub(crate) message_adapter_ref: Option<ActorRef<Box<dyn Any + Send>>>,
  pub(crate) timers: Option<Arc<ActorTimers<ErasedTimerPayload>>>,
  /// The message the behavior set last with `set_receive_timeout`, kept
  /// until it cancels the timeout, as `ActorContextAdapter.receiveTimeoutMsg`.
  pub(crate) receive_timeout_message: DropOneByOne<Option<ErasedTimerPayload>>,
  pub(crate) nested_on_failure: DropOneByOne<Vec<(usize, Box<dyn Any + Send>)>>,
  pub(crate) effector_scope: EffectorScope,
  /// The behavior of the failed unstash whose failure a supervisor or the actor handles, until the
  /// actor moves on.
  pub(crate) on_failure: DropOneByOne<Option<Behavior<T>>>,
  /// The behaviors that failed in an unstash in this turn.
  pub(crate) failed_unstashes: DropOneByOne<Vec<FailedUnstash<T>>>,
  /// Post-stop callback deferred when an initial behavior stops during `pre_start`.
  pub(crate) post_stop_callback: DropOneByOne<Option<Arc<dyn Fn() + Send + Sync>>>,
  /// Made the first time the behavior asks for it.
  pub(crate) logger: OnceCell<Box<KernelActorLogger>>,
  /// Made the first time the behavior asks for it, so not before the system is
  /// ready (`ActorAdapter.scala:71-72`).
  pub(crate) system: OnceCell<Box<KernelActorSystemView>>,
  /// The erased reference to the actor itself for a behavior inside an
  /// interceptor, whose view of the context restores the message type.
  pub(crate) erased_self_ref: OnceCell<ActorRef<Box<dyn Any + Send>>>,
}

impl<T: 'static> ActorAdapterColdState<T> {
  /// Creates empty cold state on first context use.
  pub(crate) fn new() -> Self {
    Self {
      message_adapters: DropOneByOne::default(),
      message_adapter_extractors: Vec::new(),
      message_adapter_ref: None,
      timers: None,
      receive_timeout_message: DropOneByOne::default(),
      nested_on_failure: DropOneByOne::default(),
      effector_scope: EffectorScope::default(),
      on_failure: DropOneByOne::default(),
      failed_unstashes: DropOneByOne::default(),
      post_stop_callback: DropOneByOne::default(),
      logger: OnceCell::new(),
      system: OnceCell::new(),
      erased_self_ref: OnceCell::new(),
    }
  }

  /// Returns how many interceptors of `on_failure` are around the behavior that the unstash ran, or
  /// `None` when no unstash keeps one.
  pub(crate) fn kept_behavior_depth(&self) -> Option<usize> {
    let around = self.nested_on_failure.iter().map(|(depth, _)| *depth).max();
    self.on_failure.is_some().then(|| around.unwrap_or(0))
  }
}
