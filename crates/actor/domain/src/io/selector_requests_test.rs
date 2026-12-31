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

//! Unit tests for [`SelectorRequests`](super::SelectorRequests).

use alloc::vec::Vec;

use crate::io::{ConnectWait, Readiness, ReadyAnswer, SelectorRequests};

const BOTH: [bool; 2] = [false, true];

/// The requests as the thread of a selector keeps them. Each has a number.
struct Kept {
  /// The connect that goes on, with the request that waits for its end.
  connecting: Option<Option<u64>>,
  accept: Option<u64>,
  read: Option<u64>,
  write: Option<u64>,
}

impl Kept {
  /// Every combination: a connect that is absent, unasked or asked, and each other request with and without a number.
  fn all() -> Vec<Self> {
    let mut all = Vec::new();
    for connecting in [None, Some(None), Some(Some(4))] {
      for bits in 0..8 {
        let request = |bit: u64| (bits & bit != 0).then_some(bit);
        all.push(Self { connecting, accept: request(1), read: request(2), write: request(4) });
      }
    }
    all
  }

  fn requests(&self) -> SelectorRequests {
    let connect = match self.connecting {
      | None => ConnectWait::NoConnect,
      | Some(None) => ConnectWait::Unasked,
      | Some(Some(_)) => ConnectWait::Asked,
    };
    SelectorRequests { connect, accept: self.accept.is_some(), read: self.read.is_some(), write: self.write.is_some() }
  }

  /// The expression that the thread of the selector had before the decision moved here.
  fn waits(&self) -> Readiness {
    match &self.connecting {
      | Some(op) => Readiness { read: false, write: op.is_some() },
      | None => Readiness { read: self.accept.or(self.read).is_some(), write: self.write.is_some() },
    }
  }

  /// The steps that the thread of the selector had before the decision moved here.
  fn answered(&mut self, ready: Readiness) -> ReadyAnswer {
    let nothing = ReadyAnswer::Transfer(Readiness::default());
    if !ready.is_any() {
      return nothing;
    }
    if self.connecting.is_some() {
      return ReadyAnswer::Connect;
    }
    if self.accept.take_if(|_| ready.read).is_some() {
      return ReadyAnswer::Accept;
    }
    let write = self.write.take_if(|_| ready.write);
    let read = self.read.take_if(|_| ready.read);
    ReadyAnswer::Transfer(Readiness { read: read.is_some(), write: write.is_some() })
  }
}

#[test]
fn waits_as_the_thread_did_for_all_requests() {
  let all = Kept::all();
  assert_eq!(all.len(), 24);
  for kept in all {
    assert_eq!(kept.requests().waits(), kept.waits(), "{:?}", kept.requests());
  }
}

#[test]
fn answers_as_the_thread_did_for_all_requests_and_readinesses() {
  for read in BOTH {
    for write in BOTH {
      let ready = Readiness { read, write };
      for mut kept in Kept::all() {
        let requests = kept.requests();
        assert_eq!(requests.answered(ready), kept.answered(ready), "{requests:?} and {ready:?}");
      }
    }
  }
}

/// `TcpOutgoingConnection.scala:108-128`.
#[test]
fn waits_for_nothing_but_the_connect_until_it_has_ended() {
  let connects = [
    (ConnectWait::NoConnect, Readiness { read: true, write: true }),
    (ConnectWait::Unasked, Readiness { read: false, write: false }),
    (ConnectWait::Asked, Readiness { read: false, write: true }),
  ];
  for (connect, waits) in connects {
    assert_eq!(SelectorRequests { connect, accept: false, read: true, write: true }.waits(), waits, "{connect:?}");
  }
}
