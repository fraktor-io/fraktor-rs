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

//! A datagram socket for its actor.

use std::io::{ErrorKind, Result as IoResult};
use std::mem::MaybeUninit;
use std::net::SocketAddr;
use std::ptr::from_mut;

use fraktor_actor_port::io::errors::{IoError, IoErrorKind, IoPhase};
use fraktor_actor_port::io::udp::outcomes::{UdpRecvOutcome, UdpSendOutcome};
use fraktor_actor_port::io::udp::UdpSocketChannel;
use socket2::{MaybeUninitSlice, Socket};

use crate::io::selector::SocketCell;
use crate::io::sys::{address_in_family, retried, shown_address};

/// A datagram socket for its actor, which receives and sends on its own thread.
pub struct StdDatagramChannel {
  socket: SocketCell,
  peer: Option<SocketAddr>,
  is_ipv6: bool,
}

impl StdDatagramChannel {
  /// The datagrams of `socket`, with everyone or with `peer` alone.
  pub const fn new(socket: SocketCell, peer: Option<SocketAddr>, is_ipv6: bool) -> Self {
    Self { socket, peer, is_ipv6 }
  }
}

impl UdpSocketChannel for StdDatagramChannel {
  fn try_send_to(&mut self, datagram: &[u8], target: SocketAddr) -> Result<UdpSendOutcome, IoError> {
    let target = address_in_family(target, self.is_ipv6).into();
    sent(retried(self.socket.lock().as_ref(), IoPhase::Write, |socket| socket.send_to(datagram, &target)))
  }

  fn try_send(&mut self, datagram: &[u8]) -> Result<UdpSendOutcome, IoError> {
    sent(retried(self.socket.lock().as_ref(), IoPhase::Write, |socket| socket.send(datagram)))
  }

  fn try_recv(&mut self, buffer: &mut [u8]) -> Result<UdpRecvOutcome, IoError> {
    let peer = self.peer;
    retried(self.socket.lock().as_ref(), IoPhase::Read, |socket| receive(socket, buffer, peer))
  }
}

fn sent(result: Result<usize, IoError>) -> Result<UdpSendOutcome, IoError> {
  match result {
    | Ok(_) => Ok(UdpSendOutcome::Sent),
    | Err(error) if error.kind() == IoErrorKind::WouldBlock => Ok(UdpSendOutcome::WouldBlock),
    | Err(error) => Err(error),
  }
}

fn receive(socket: &Socket, buffer: &mut [u8], peer: Option<SocketAddr>) -> IoResult<UdpRecvOutcome> {
  // SAFETY: `MaybeUninit<u8>` has the layout of `u8`, and the socket writes only bytes that it received.
  let buffer = unsafe { &mut *(from_mut(buffer) as *mut [MaybeUninit<u8>]) };
  // This form tells the sender of a datagram that does not fit on Windows too.
  match socket.recv_from_vectored(&mut [MaybeUninitSlice::new(buffer)]) {
    | Ok((len, _, sender)) => {
      let peer = peer.map_or_else(|| shown_address(&sender), Ok)?;
      Ok(UdpRecvOutcome::Received { len, peer })
    },
    | Err(error) => match (error.kind(), peer) {
      | (ErrorKind::WouldBlock, _) => Ok(UdpRecvOutcome::WouldBlock),
      // Winsock tells of a refused datagram by a reset.
      | (ErrorKind::ConnectionRefused | ErrorKind::ConnectionReset, Some(_)) => Ok(UdpRecvOutcome::PeerUnreachable),
      // An earlier datagram to someone found no receiver. That is nothing about the next one.
      | (ErrorKind::ConnectionReset, None) => Ok(UdpRecvOutcome::WouldBlock),
      | _ => Err(error),
    },
  }
}
