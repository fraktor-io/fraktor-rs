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
use core::{hint, sync::atomic::AtomicUsize};

use fraktor_actor_kernel::kernel::actor::{
  actor_ref::ActorRef as ClassicActorRef,
  actor_system::WeakActorSystem,
  extension::{Extension, ExtensionError},
  ActorContext as ClassicActorContext, ActorCreationError, Props as ClassicProps,
};
use spin::Mutex;

use crate::{
  context::PipeHandle,
  internal::adapter::{PipeHandles, PipeHandlesReleaseGuard, PipePollActor, PipeToSelfPollerId},
};

#[cfg(test)]
#[path = "pipe_to_self_poller_test.rs"]
mod tests;

/// The cause of a request made while another thread creates the poller.
const IN_PROGRESS: &str = "ExtensionInProgress";

/// How many times a request made while another thread creates the poller is
/// tried before the pipe goes without a poller.
const IN_PROGRESS_RETRIES: u32 = 1 << 16;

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
  /// Returns the poller of the system `context` runs in, which starts it
  /// the first time, or `None` when the system cannot be reached now.
  ///
  /// While another caller creates the poller, as on a host that cannot
  /// block, the request is retried a bounded number of times, and gives up
  /// with `None` after the last, which loses the result of a pending future
  /// (#2676 removes the wait).
  pub(crate) fn of(context: &ClassicActorContext<'_>) -> Option<Arc<Self>> {
    let system = context.system();
    Self::retried_while_in_progress(|| {
      system.register_extension_with(&PipeToSelfPollerId, |system| Ok(Self::start(system)))
    })
  }

  /// Runs `request` until it does not answer that the extension is being
  /// created, at most `IN_PROGRESS_RETRIES` times, and returns what it got,
  /// or `None` when it failed or the retries ran out.
  fn retried_while_in_progress<T>(mut request: impl FnMut() -> Result<T, ExtensionError>) -> Option<T> {
    for _ in 0..IN_PROGRESS_RETRIES {
      match request() {
        | Ok(value) => return Some(value),
        | Err(error) if error.cause_name() == IN_PROGRESS => hint::spin_loop(),
        | Err(_) => return None,
      }
    }
    None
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
