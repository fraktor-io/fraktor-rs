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

//! Sans-IO TLS bidi stage driving a [`TlsEnginePort`] (`TlsGraphStage`,
//! `impl/io/TlsGraphStage.scala:65-842`).

use alloc::{boxed::Box, vec::Vec};

use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
use fraktor_stream_port::tls::{TlsEnginePort, TlsSession};
use fraktor_stream_port::PortIoError;

use super::{
  tls_stage_core::{VerifySession, CIPHER_IN, CIPHER_OUT, PLAIN_IN, PLAIN_OUT},
  TlsClosing, TlsInbound, TlsStageCore,
};
use crate::kernel::{
  attributes::Attributes,
  error::StreamError,
  graph_ops::GraphStage,
  io::port_call,
  operators::SharedCore,
  shape::{BidiShape, FlowShape, Inlet, Outlet},
  stage::{callback::AsyncCallback, CreateContext, InHandler, OutHandler, StageContext, StageLogic},
  sync::Arc,
  traversal::NotUsed,
};

// TlsGraphStage.scala:1267-1274
const TLS_INPUT_BUFFER_INITIAL: u32 = 16;
const TLS_INPUT_BUFFER_MAX: u32 = 64;

type CodecFactory = dyn Fn() -> Result<Box<dyn TlsEnginePort>, PortIoError> + Send + Sync;

/// Sans-IO TLS stage between plaintext and transport bytes (`TlsGraphStage`).
///
/// The top channel encrypts plaintext from the user into transport bytes and the bottom channel
/// decrypts transport bytes into [`TlsInbound`] elements. Each materialization creates its own
/// codec through the factory.
#[derive(Clone)]
pub struct TlsStage {
  closing: TlsClosing,
  codec_factory: Arc<CodecFactory>,
  verify_session: Arc<VerifySession>,
  attributes: Attributes,
}

impl TlsStage {
  /// Creates a TLS stage that obtains a fresh codec from `codec_factory` on every
  /// materialization, and accepts every session (`TLS.apply(createSSLEngine, closing)`).
  ///
  /// # Panics
  /// Panics only if the built-in input buffer sizes violate the stream buffer constraints.
  #[must_use]
  pub fn new(
    closing: TlsClosing,
    codec_factory: impl Fn() -> Result<Box<dyn TlsEnginePort>, PortIoError> + Send + Sync + 'static,
  ) -> Self {
    Self {
      closing,
      codec_factory: Arc::from(Box::new(codec_factory) as Box<CodecFactory>),
      verify_session: Arc::from(Box::new(|_: &TlsSession| Ok(())) as Box<VerifySession>),
      attributes: Attributes::name("tlsGraphStage")
        .and(&Attributes::async_boundary())
        .and(&Attributes::input_buffer(TLS_INPUT_BUFFER_INITIAL, TLS_INPUT_BUFFER_MAX).expect("valid TLS buffer sizes"))
        .and(&Attributes::unbatched_input()),
    }
  }

  /// Asks `verify_session` about the session once the handshake has finished
  /// (`TLS.apply(createSSLEngine, verifySession, closing)`, `TLS.scala:127-137`).
  ///
  /// An error fails the stage with that same error before any plaintext passes, and before the
  /// last bytes of the handshake reach the peer (`TlsGraphStage.scala:451-452`, `591-610`).
  #[must_use]
  pub fn with_verify_session(
    mut self,
    verify_session: impl Fn(&TlsSession) -> Result<(), StreamError> + Send + Sync + 'static,
  ) -> Self {
    self.verify_session = Arc::from(Box::new(verify_session) as Box<VerifySession>);
    self
  }

  fn create_logic(
    &self,
    in_connections: Vec<usize>,
    out_connections: Vec<usize>,
    cx: &CreateContext<'_>,
  ) -> StageLogic {
    let mut logic = StageLogic::new(in_connections, out_connections);
    logic.set_label("tlsGraphStage");
    logic.set_attributes(cx.inherited());
    let core = SharedCore::new(TlsStageCore::new(self.closing, self.verify_session.clone()), "TlsStage");
    let turn_core = core.clone();
    let turn = logic.async_callback(move |cx, (): ()| drive(&turn_core, cx, |core, cx| core.run_turn(cx)));
    let start_core = core.clone();
    let factory = self.codec_factory.clone();
    logic.set_pre_start(move |cx| {
      drive(&start_core, cx, |core, cx| {
        core.set_turn(turn);
        core.start(cx, port_call(|| factory()))
      })
    });
    let stop_core = core.clone();
    logic.set_post_stop_fallible(move || {
      stop_core.run(|core| {
        core.release();
        Ok(())
      })
    });
    logic.set_in_handler(PLAIN_IN.index(), Box::new(UserSide { core: core.clone() }));
    logic.set_out_handler(PLAIN_OUT.index(), Box::new(UserSide { core: core.clone() }));
    logic.set_in_handler(CIPHER_IN.index(), Box::new(TransportSide { core: core.clone() }));
    logic.set_out_handler(CIPHER_OUT.index(), Box::new(TransportSide { core }));
    logic
  }
}

/// Runs `event` on the core, then queues a turn when another transition is possible.
fn drive(
  core: &SharedCore<TlsStageCore>,
  cx: &mut StageContext<'_>,
  event: impl FnOnce(&mut TlsStageCore, &mut StageContext<'_>) -> Result<(), StreamError>,
) -> Result<(), StreamError> {
  let turn: Option<AsyncCallback<()>> = core.run(|state| {
    event(state, cx)?;
    Ok(state.request_turn(cx))
  })?;
  if let Some(turn) = turn {
    turn.invoke(());
  }
  Ok(())
}

fn fail(core: &SharedCore<TlsStageCore>, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
  drive(core, cx, |state, cx| {
    state.fail(cx, error);
    Ok(())
  })
}

/// Plaintext input and plaintext output.
struct UserSide {
  core: SharedCore<TlsStageCore>,
}

impl InHandler for UserSide {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    drive(&self.core, cx, TlsStageCore::on_user_push)
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    drive(&self.core, cx, |state, _| {
      state.on_user_finish();
      Ok(())
    })
  }

  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    fail(&self.core, cx, error)
  }
}

impl OutHandler for UserSide {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    drive(&self.core, cx, TlsStageCore::pump_inbound)
  }

  fn on_downstream_finish(
    &mut self,
    cx: &mut StageContext<'_>,
    _cause: Option<StreamError>,
  ) -> Result<(), StreamError> {
    drive(&self.core, cx, TlsStageCore::on_user_cancel)
  }
}

/// Transport input and transport output.
struct TransportSide {
  core: SharedCore<TlsStageCore>,
}

impl InHandler for TransportSide {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    drive(&self.core, cx, TlsStageCore::on_transport_push)
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    drive(&self.core, cx, |state, cx| {
      state.on_transport_finish(cx);
      Ok(())
    })
  }

  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    fail(&self.core, cx, error)
  }
}

impl OutHandler for TransportSide {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    drive(&self.core, cx, |state, cx| {
      state.on_transport_pull(cx);
      Ok(())
    })
  }

  fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, cause: Option<StreamError>) -> Result<(), StreamError> {
    // A failed transport cancels its inlet before failing its outlet (GraphStage.scala:963-978).
    // Across islands the cancellation can reach us before the matching transport input failure.
    if let Some(error) = cause.filter(|err| !StageContext::cancel_cause_kind(Some(err)).is_normal_cancellation()) {
      return fail(&self.core, cx, error);
    }
    drive(&self.core, cx, |state, _| {
      state.on_transport_cancel();
      Ok(())
    })
  }
}

impl GraphStage for TlsStage {
  type Mat = NotUsed;
  type Shape = BidiShape<ByteString, ByteString, ByteString, TlsInbound>;

  fn initial_attributes(&self) -> Attributes {
    self.attributes.clone()
  }

  fn inlet_count(&self) -> usize {
    2
  }

  fn outlet_count(&self) -> usize {
    2
  }

  fn shape(&self, stage: usize) -> Self::Shape {
    BidiShape::new(
      FlowShape::new(Inlet::new(stage, PLAIN_IN.index()), Outlet::new(stage, CIPHER_OUT.index())),
      FlowShape::new(Inlet::new(stage, CIPHER_IN.index()), Outlet::new(stage, PLAIN_OUT.index())),
    )
  }

  fn create_logic_and_materialized_value(
    &self,
    in_connections: Vec<usize>,
    out_connections: Vec<usize>,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    Ok((self.create_logic(in_connections, out_connections, cx), NotUsed))
  }
}
