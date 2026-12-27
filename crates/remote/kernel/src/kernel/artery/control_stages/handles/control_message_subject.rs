// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Registration is serialized with message delivery on the inbound interpreter.

use alloc::boxed::Box;

use fraktor_actor_kernel::kernel::sync::Arc;
use fraktor_stream_kernel::kernel::stage::callback::{AsyncCallback, AsyncFeedback};

/// Receives a borrowed control message, or `None` on subject completion.
pub type ControlMessageObserver<M> = Arc<dyn Fn(Option<&M>) + Send + Sync>;

pub(crate) type Registration<M> = (ControlMessageObserver<M>, Option<Box<dyn FnOnce() + Send>>);

/// Side channel for one inbound junction (Control.scala:94-108).
pub struct ControlMessageSubject<M> {
  attach: AsyncCallback<Registration<M>>,
  detach: AsyncCallback<ControlMessageObserver<M>>,
}

impl<M> Clone for ControlMessageSubject<M> {
  fn clone(&self) -> Self {
    Self { attach: self.attach.clone(), detach: self.detach.clone() }
  }
}

impl<M: 'static> ControlMessageSubject<M> {
  pub(crate) const fn new(
    attach: AsyncCallback<Registration<M>>,
    detach: AsyncCallback<ControlMessageObserver<M>>,
  ) -> Self {
    Self { attach, detach }
  }

  /// Completes after the interpreter has appended this observer.
  #[must_use]
  pub fn attach(&self, observer: ControlMessageObserver<M>) -> AsyncFeedback {
    self.attach.invoke_with_feedback((observer, None))
  }

  pub(crate) fn attach_and_signal(&self, observer: ControlMessageObserver<M>, ready: AsyncCallback<bool>) {
    let pending = Pending(Some(ready));
    self.attach.invoke((observer, Some(Box::new(move || pending.registered()))));
  }

  /// Removes all registrations of the given observer by identity.
  pub fn detach(&self, observer: ControlMessageObserver<M>) {
    self.detach.invoke(observer);
  }
}

// The inbound interpreter can stop between preStart and execution of the registration.
// Dropping the queued callback must also release delivery's wait for the subject.
struct Pending(Option<AsyncCallback<bool>>);

impl Pending {
  fn registered(mut self) {
    if let Some(ready) = self.0.take() {
      ready.invoke(true);
    }
  }
}

impl Drop for Pending {
  fn drop(&mut self) {
    if let Some(ready) = self.0.take() {
      ready.invoke(false);
    }
  }
}
