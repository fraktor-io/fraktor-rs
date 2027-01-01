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

//! UDP on the sockets of the operating system.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, PoisonError, Weak};

use fraktor_actor_port::io::errors::{IoError, IoErrorKind, IoPhase};
use fraktor_actor_port::io::ids::{ChannelKey, OperationId, SelectorId};
use fraktor_actor_port::io::udp::{UdpOpenRequest, UdpSocketChannel, UdpTransport};
use fraktor_actor_port::io::{IoEvent, IoEventSink, IoSelector};

use super::{open, StdDatagramChannel};
use crate::io::selector::{Registration, SelectorCore, SocketCell, StdIoSelector};
use crate::io::sys::closed_error;

/// UDP on the sockets of the operating system. Each selector has a thread of its own.
///
/// A socket for a [`SimpleSender`](UdpOpenRequest::SimpleSender) reaches IPv4 and IPv6 where the host has both.
///
/// A selector keeps its id until it is shut down, and the transport opens no other one with that id. Actor systems
/// number their selectors from 0, so each of them needs a transport of its own.
#[derive(Default)]
pub struct StdUdpTransport {
  selectors: Mutex<BTreeMap<SelectorId, Weak<SelectorCore>>>,
}

impl StdUdpTransport {
  /// Makes the transport. It has nothing until a selector is opened.
  #[must_use]
  pub const fn new() -> Self {
    Self { selectors: Mutex::new(BTreeMap::new()) }
  }

  fn selector(&self, id: SelectorId) -> Option<Arc<SelectorCore>> {
    self.selectors.lock().unwrap_or_else(PoisonError::into_inner).get(&id)?.upgrade()
  }

  /// Gives `id` to `core`, unless a selector has it that runs. Otherwise the sockets of that one would go to `core`.
  fn claim(&self, id: SelectorId, core: &Arc<SelectorCore>) -> Result<(), IoError> {
    let mut selectors = self.selectors.lock().unwrap_or_else(PoisonError::into_inner);
    selectors.retain(|_, core| core.strong_count() > 0);
    let holder = selectors.get(&id).and_then(Weak::upgrade);
    let is_free = holder.as_ref().is_none_or(|holder| !holder.is_running());
    if is_free {
      selectors.insert(id, Arc::downgrade(core));
    }
    drop(selectors);
    if is_free {
      return Ok(());
    }
    let description = format!("the transport has a selector {} that runs", id.number());
    Err(IoError::new(IoErrorKind::Other, IoPhase::Open).with_description(description))
  }
}

impl UdpTransport for StdUdpTransport {
  fn open_selector(&self, id: SelectorId, sink: Box<dyn IoEventSink>) -> Result<Box<dyn IoSelector>, IoError> {
    let selector = StdIoSelector::open(id, sink)?;
    self.claim(id, selector.core())?;
    Ok(Box::new(selector))
  }

  fn open(
    &self,
    key: ChannelKey,
    op: OperationId,
    request: UdpOpenRequest,
  ) -> Result<Box<dyn UdpSocketChannel>, IoError> {
    let core = self.selector(key.selector()).ok_or(closed_error(IoPhase::Open))?;
    let place = core.reserve(key, IoPhase::Open)?;
    let opened = open(&request)?;
    let (local, socket) = (opened.local, SocketCell::new(opened.socket));
    let started = match opened.peer {
      | Some(remote) => IoEvent::Connected { key, op, remote, local },
      | None => IoEvent::Bound { key, op, local },
    };
    place.register(Registration::started(socket.clone(), started))?;
    Ok(Box::new(StdDatagramChannel::new(socket, opened.peer, opened.is_ipv6)))
  }
}
