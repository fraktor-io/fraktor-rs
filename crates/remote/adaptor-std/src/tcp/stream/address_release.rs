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

//! The promise that a listener has freed its address (`unbindPromise`, `TcpStages.scala:77`).

use std::{
  future::Future,
  mem::replace,
  pin::Pin,
  sync::{Arc, Mutex, PoisonError},
  task::{Context, Poll, Waker},
};

enum Address {
  /// With those that wait for its end.
  Held(Vec<Waker>),
  Free,
}

/// Ready once the address of a listener is free. A clone waits for the same listener.
#[derive(Clone)]
pub(super) struct AddressRelease(Arc<Mutex<Address>>);

impl AddressRelease {
  pub(super) fn new() -> Self {
    Self(Arc::new(Mutex::new(Address::Held(Vec::new()))))
  }

  /// Answers everyone who waits. Only the first call finds somebody.
  pub(super) fn complete(&self) {
    let address = {
      let mut address = self.0.lock().unwrap_or_else(PoisonError::into_inner);
      replace(&mut *address, Address::Free)
    };
    if let Address::Held(waiting) = address {
      waiting.into_iter().for_each(Waker::wake);
    }
  }
}

impl Future for AddressRelease {
  type Output = ();

  fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<()> {
    let waker = context.waker().clone();
    let (is_free, unused) = {
      let mut address = self.0.lock().unwrap_or_else(PoisonError::into_inner);
      match &mut *address {
        | Address::Free => (true, Some(waker)),
        | Address::Held(waiting) if waiting.iter().any(|registered| registered.will_wake(&waker)) => {
          (false, Some(waker))
        },
        | Address::Held(waiting) => {
          waiting.push(waker);
          (false, None)
        },
      }
    };
    drop(unused);
    if is_free {
      Poll::Ready(())
    } else {
      Poll::Pending
    }
  }
}
