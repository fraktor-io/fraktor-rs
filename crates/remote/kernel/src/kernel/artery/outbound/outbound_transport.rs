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

//! The connection of an outbound stream, with its restarts (`ArteryTcpTransport.scala:122-242`).

use alloc::{format, string::String};
use core::sync::atomic::{AtomicBool, Ordering};

use fraktor_actor_kernel::kernel::{
  actor::logging::LogLevel,
  bytes::byte_string::ByteString,
  sync::{Arc, SpinLockFactory},
};
use fraktor_actor_port::sync::LockFactory;
use fraktor_remote_kernel_domain::framing::{FrameLength, StreamId};
use fraktor_stream_kernel::{
  async_time::restart::{RestartFlow, RestartSettings},
  kernel::{
    attributes::Attributes,
    dsl::{Flow, Sink, Source},
    error::StreamError,
    flow_control::{KillSwitch, KillSwitches, SharedKillSwitch},
    operators::{
      recover::{RecoverSource, RecoverWithStage},
      sink::SinkCompletion,
      MapStage,
    },
    traversal::{Keep, NotUsed},
  },
};

use super::{OutboundStopError, TransportShutdownError};
use crate::kernel::{
  artery::{artery_settings::ArterySettings, tcp::ConnectionFlows},
  sync::LockCell,
};

/// The restarts of a message stream before it fails as a whole.
const MESSAGE_STREAM_RESTARTS: i32 = 3;

type IdleSwitch = Arc<LockCell<Option<SharedKillSwitch>>>;

/// Sends the frames of the streams of one association to its peer.
#[derive(Clone)]
pub struct OutboundTransport {
  flows: ConnectionFlows,
  settings: ArterySettings,
  host: String,
  port: u16,
  /// Ends the connection of the control stream and leaves the stream alone (`controlIdleKillSwitch`).
  control_idle: IdleSwitch,
}

impl OutboundTransport {
  /// The transport to the peer at `host` and `port`.
  #[must_use]
  pub fn new(flows: ConnectionFlows, settings: ArterySettings, host: impl Into<String>, port: u16) -> Self {
    let control_idle = Arc::new(LockCell::new(SpinLockFactory.new_lock(), None));
    Self { flows, settings, host: host.into(), port, control_idle }
  }

  pub(super) const fn settings(&self) -> &ArterySettings {
    &self.settings
  }

  /// Closes the connection of the control stream. The next message opens a new one. Returns whether there
  /// was a connection (`Association.scala:731-741`).
  pub(super) fn stop_idle_control(&self) -> bool {
    let Some(switch) = self.control_idle.with(Option::take) else { return false };
    switch.abort(StreamError::from_error(OutboundStopError::Idle));
    true
  }

  /// Writes each element as one frame of `stream`. It opens the connection when the first one comes, and it
  /// opens a new one after a failure (`outboundTransportSink`).
  ///
  /// Only the control stream may do so without a limit. The others fail or complete after three restarts in
  /// a row, and the frames that are inside a connection when it ends are lost.
  #[must_use]
  pub fn sink(&self, stream: StreamId) -> Sink<ByteString, SinkCompletion> {
    let backoff = self.settings.advanced().values().outbound_restart_backoff;
    let max_restarts = if stream == StreamId::Control { i32::MAX } else { MESSAGE_STREAM_RESTARTS };
    let restarts = RestartSettings::new(backoff, backoff * 5, 0.1).with_max_restarts(max_restarts, backoff);
    let (transport, has_failed) = (self.clone(), AtomicBool::new(false));
    let connection = RestartFlow::with_backoff(restarts, move || {
      let level = if has_failed.swap(true, Ordering::Relaxed) { LogLevel::Debug } else { LogLevel::Warning };
      transport.connection(stream, level)
    })
    // Silences the log of the restarts.
    .add_attributes(Attributes::log_levels(LogLevel::Off, LogLevel::Off, LogLevel::Off));
    let peer = format!("{}:{}", self.host, self.port);
    let unexpected = MapStage::try_new(move |_: ByteString| {
      Err::<NotUsed, _>(StreamError::from_message(format!(
        "Unexpected incoming bytes in outbound connection to [{peer}]"
      )))
    });
    Flow::from_function(framed).via(connection).via_stage(unexpected).to_mat(Sink::ignore(), Keep::right)
  }

  fn connection(&self, stream: StreamId, on_failure: LogLevel) -> Flow<ByteString, ByteString, NotUsed> {
    // A restarted connection must have a kill switch of its own.
    let idle = (stream == StreamId::Control).then(|| KillSwitches::shared("outboundControlStreamIdleKillSwitch"));
    let (transport, opened) = (self.clone(), idle.clone());
    let connect = Flow::lazy_flow(move || {
      if let Some(switch) = &opened {
        let replaced = transport.control_idle.with(|slot| slot.replace(switch.clone()));
        drop(replaced);
      }
      let header = transport.settings.advanced().tcp_magic().connection_header(stream);
      Flow::prepend(Source::single(bytes(&header))).via(transport.flows.outbound(&transport.host, transport.port))
    });
    let is_shutdown = |error: &StreamError| error.downcast_ref::<TransportShutdownError>().is_some();
    let name = format!("outbound connection to [{}:{}], {stream:?} stream", self.host, self.port);
    let identity = Flow::from_function(|frame: ByteString| frame);
    let input = match idle {
      | Some(switch) => identity.via_stage(switch.flow()),
      | None => identity,
    };
    input
      .via(connect)
      .via_stage(RecoverWithStage::with_retries(1, move |error| is_shutdown(error).then(RecoverSource::empty)))
      .via_stage(Flow::log(name))
      .add_attributes(Attributes::log_levels(LogLevel::Off, LogLevel::Debug, on_failure))
  }
}

fn bytes(array: &[u8]) -> ByteString {
  ByteString::from_array(array, 0, array.len())
}

/// Puts the length in front of `message` (`TcpFraming.encodeFrameHeader`). The encoder keeps it below
/// `maximum-frame-size`, which is at most `Int.MaxValue`.
fn framed(message: ByteString) -> ByteString {
  let length = u32::try_from(message.len()).unwrap_or(u32::MAX);
  bytes(&FrameLength::encode_header(length)).concat(&message)
}
