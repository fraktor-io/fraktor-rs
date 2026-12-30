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

//! Type-erased handle to a classic [`ActorRef`](super::ActorRef)'s shared core.

use core::any::Any;

use super::{actor_ref_impl::no_sender_core, ActorRef, ActorRefCore, Endpoint, UNDEFINED_UID};
use crate::kernel::{
  actor::actor_path::ActorPath,
  dispatch::mailbox::Mailbox,
  message::{Envelope, Message},
  sync::Arc,
};

/// Opaque type-erased view of a classic [`ActorRef`]'s inner allocation.
///
/// Lets `fraktor-actor-typed-kernel` embed a classic actor reference with zero
/// extra heap allocations on targets with pointer-sized atomics while keeping
/// internal synchronization primitives behind `dyn Any` so downstream
/// `HashSet`/`HashMap` keys of typed `ActorRef<T>` do not trigger
/// `clippy::mutable_key_type`.
#[doc(hidden)]
#[derive(Clone)]
pub struct ErasedClassicRefHandle {
  core: Option<Arc<dyn Any + Send + Sync>>,
}

impl ErasedClassicRefHandle {
  /// Coerces `target`'s inner `Arc<ActorRefCore>` into a type-erased handle
  /// without allocating on targets with pointer-sized atomics, or returns
  /// `None` on targets without pointer-sized atomics.
  #[must_use]
  pub fn from_actor_ref(target: ActorRef) -> Option<Self> {
    #[cfg(target_has_atomic = "ptr")]
    {
      Some(Self { core: target.core.map(|core| core as Arc<dyn Any + Send + Sync>) })
    }
    #[cfg(not(target_has_atomic = "ptr"))]
    {
      drop(target);
      None
    }
  }

  fn core_ref(&self) -> &ActorRefCore {
    if let Some(any) = self.core.as_deref() {
      if let Some(core) = any.downcast_ref::<ActorRefCore>() {
        return core;
      }
    }
    no_sender_core()
  }

  /// Recovers the classic [`ActorRef`] handle with zero heap allocations.
  #[must_use]
  pub fn to_classic(&self) -> ActorRef {
    #[cfg(target_has_atomic = "ptr")]
    {
      let core = self.core.as_ref().and_then(|arc| Arc::clone(arc).downcast::<ActorRefCore>().ok());
      ActorRef { core }
    }
    #[cfg(not(target_has_atomic = "ptr"))]
    {
      ActorRef { core: None }
    }
  }

  /// Borrows the actor's path directly from the shared core without cloning.
  #[must_use]
  pub fn path_ref(&self) -> &ActorPath {
    &self.core_ref().identity.path
  }

  /// Returns the actor's incarnation UID directly from the shared core.
  #[must_use]
  pub fn uid(&self) -> i32 {
    match self.core.as_deref() {
      | Some(any) => any.downcast_ref::<ActorRefCore>().map_or(UNDEFINED_UID, |core| core.identity.uid.get()),
      | None => UNDEFINED_UID,
    }
  }

  /// Sends `message` to this actor with `Actor.noSender`.
  ///
  /// Fast-paths plain mailbox enqueues directly on the borrowed `ActorRefCore`
  /// so hot-path tells avoid cloning and dropping the shared `Arc`.
  #[inline]
  pub fn tell_no_sender(&self, message: Message) {
    let message = match &self.core_ref().endpoint {
      | Endpoint::Mailbox(mailbox) if !mailbox.verifies_sends => {
        match mailbox.push_plainly(Envelope::without_recipient(message, ActorRef { core: None })) {
          | Ok(false) => return,
          | Ok(true) => {
            let target = self.to_classic();
            target.catch_send(mailbox, || target.report_refusal(Mailbox::dispatch_pushed(mailbox), mailbox));
            return;
          },
          | Err(envelope) => {
            let target = self.to_classic();
            target.send_rejected_plain_envelope(mailbox, envelope);
            return;
          },
        }
      },
      | _ => message,
    };
    let target = self.to_classic();
    target.send_message(message, ActorRef { core: None });
  }
}
