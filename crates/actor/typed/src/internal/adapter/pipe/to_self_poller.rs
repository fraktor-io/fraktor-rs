// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The extension that holds the system's poller actor of piped futures.

use alloc::{format, string::String, sync::Arc};
use core::sync::atomic::AtomicUsize;

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef as ClassicActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::WeakActorSystem;
use fraktor_actor_kernel::kernel::actor::error::ActorCreationError;
use fraktor_actor_kernel::kernel::actor::extension::Extension;
use fraktor_actor_kernel::kernel::actor::ActorContext as ClassicActorContext;
use fraktor_actor_kernel::kernel::actor::Props as ClassicProps;
use spin::Mutex;

use crate::{
  context::PipeHandle,
  internal::adapter::{
    pipe::PipeHandles, pipe::PipeHandlesReleaseGuard, pipe::PipePollActor, pipe::PipeToSelfPollerId,
  },
};

/// The mailbox of the poller actor, unbounded whatever the system's default
/// mailbox: a hand-over a full mailbox refused would drop the run and release
/// the future of a running system, a loss Pekko, which has no poller, never
/// has.
const MAILBOX: &str = "pekko.actor.mailbox.unbounded-queue-based";

/// The name the poller actor takes under `/system`, or that it takes with a
/// number after it when another actor holds the name.
const NAME: &str = "pipe-to-self";

/// Holds the poller actor this extension started, so that only that actor
/// is ever handed a run, and the handles of the futures piped in the
/// system, which the actor releases when it stops.
///
/// When another actor already holds the name, the poller actor takes the
/// name with the first number after it that is free, so that every system
/// that starts actors has a poller of its own that releases the futures as
/// it stops; a run is never handed to an actor this extension did not
/// start. The extension holds no actor only when the system no longer
/// starts actors.
pub(crate) struct PipeToSelfPoller {
  actor: Option<ClassicActorRef>,
  handles: Arc<Mutex<PipeHandles>>,
  handing: Arc<AtomicUsize>,
}

impl PipeToSelfPoller {
  /// Returns the poller of the system `context` runs in immediately if it
  /// already exists or if this caller creates it; otherwise attaches
  /// `on_complete` to receive the poller once the in-progress creation
  /// finishes, without blocking or spinning on any host.
  pub(crate) fn of_or_then<S: Send + 'static>(
    context: &ClassicActorContext<'_>,
    state: S,
    on_complete: impl FnOnce(S, Option<Arc<Self>>) + Send + 'static,
  ) -> Option<(S, Option<Arc<Self>>)> {
    let system = context.system();
    system
      .register_extension_then(
        &PipeToSelfPollerId,
        state,
        |system| Ok(Self::start(system)),
        move |state, result| on_complete(state, result.ok()),
      )
      .map(|(state, result)| (state, result.ok()))
  }

  /// Starts the poller actor of `system`, or holds none when the system no
  /// longer starts actors.
  pub(crate) fn start(system: &WeakActorSystem) -> Self {
    let handing = Arc::new(AtomicUsize::new(0));
    let started = (0_u32..)
      .find_map(|number| {
        let handles = Arc::new(Mutex::new(PipeHandles::new()));
        let guard = PipeHandlesReleaseGuard::new(Arc::clone(&handles));
        let handing_actor = Arc::clone(&handing);
        let props = ClassicProps::new(move || PipePollActor::new(guard.handles(), Arc::clone(&handing_actor)))
          .with_mailbox(MAILBOX);
        let name: String = if number == 0 { NAME.into() } else { format!("{NAME}-{number}") };
        match system.system_actor_of(props, &name) {
          | Ok(actor) => Some(Some((actor, handles))),
          | Err(ActorCreationError::InvalidName(_)) => None,
          | Err(_) => Some(None),
        }
      })
      .flatten();
    match started {
      | Some((actor, handles)) => Self { actor: Some(actor), handles, handing },
      | None => Self { actor: None, handles: Arc::new(Mutex::new(PipeHandles::new())), handing },
    }
  }

  /// Returns the poller actor this extension started, if any.
  pub(crate) fn actor(&self) -> Option<ClassicActorRef> {
    self.actor.clone()
  }

  /// Returns the handle registry shared with the poller actor.
  pub(crate) fn handles(&self) -> Arc<Mutex<PipeHandles>> {
    Arc::clone(&self.handles)
  }

  /// Returns the counter of active wake hand-offs to the poller actor.
  pub(crate) fn handing(&self) -> Arc<AtomicUsize> {
    Arc::clone(&self.handing)
  }

  /// Keeps `handle` for the poller actor to release when it stops, and
  /// returns whether it did: not when there is no poller actor or it has
  /// already stopped.
  pub(crate) fn keep(&self, handle: &PipeHandle) -> bool {
    self.actor.is_some() && self.handles.lock().keep(handle)
  }
}

impl Extension for PipeToSelfPoller {}
