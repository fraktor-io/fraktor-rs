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

//! Notice of a journal call that ends without an answer.

use fraktor_actor_typed::actor_ref::ActorRef;

use crate::internal::StoreMessage;

/// Tells the store actor that its journal call is lost, unless the call answered first.
///
/// A panic drops the call's future and this guard with it.
pub(crate) struct JournalCallGuard<E: Send + 'static> {
  store: Option<ActorRef<StoreMessage<E>>>,
}

impl<E: Send + 'static> JournalCallGuard<E> {
  pub(crate) const fn new(store: ActorRef<StoreMessage<E>>) -> Self {
    Self { store: Some(store) }
  }

  pub(crate) fn disarm(mut self) {
    self.store = None;
  }
}

impl<E: Send + 'static> Drop for JournalCallGuard<E> {
  fn drop(&mut self) {
    if let Some(store) = self.store.take() {
      store.tell(StoreMessage::CallLost);
    }
  }
}
