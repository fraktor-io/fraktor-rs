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

//! Sockets for the tests of the selector.

#[cfg(unix)]
use std::os::unix::net::UnixStream;
use std::time::Duration;

use fraktor_actor_domain::io::Readiness;
use fraktor_actor_port::io::ids::{ChannelKey, SelectorId};
use socket2::Socket;

use super::sys::SocketSet;
use crate::tests::dilated;

/// Two connected sockets that are not of the Internet and do not block.
#[cfg(unix)]
pub fn pair() -> (Socket, Socket) {
  let ends = UnixStream::pair().expect("a pair");
  for end in [&ends.0, &ends.1] {
    end.set_nonblocking(true).expect("an open socket");
  }
  (ends.0.into(), ends.1.into())
}

/// Waits until `socket` is ready for a part of `waits`.
pub fn wait_for(socket: &Socket, waits: Readiness) {
  let (mut set, _waker) = SocketSet::open().expect("an empty group");
  set.ask(ChannelKey::new(SelectorId::new(0), 0, 0), socket, waits);
  assert_eq!(set.wait(dilated(Duration::from_secs(10))).expect("the host waits").len(), 1, "it is ready");
}
