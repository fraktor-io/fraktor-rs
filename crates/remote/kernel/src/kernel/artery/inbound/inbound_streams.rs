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

//! The control, ordinary and large streams that every inbound connection feeds
//! (`ArteryTcpTransport.scala:277-489`, `ArteryTransport.scala:603-641`).

use alloc::{boxed::Box, format, vec, vec::Vec};
use core::{fmt::Debug, sync::atomic::AtomicBool};

use fraktor_actor_kernel::kernel::{
  actor::{logging::LogLevel, scheduler::TaskExecutor},
  bytes::byte_string::ByteString,
  pattern::detached::DetachedFuture,
  sync::{Arc, SpinLockFactory},
};
use fraktor_actor_port::sync::LockFactory;
use fraktor_remote_domain::{
  framing::{FrameLimits, StreamId},
  outbound_stream::{OutboundRestart, OutboundStreamEnd},
  RestartWindow,
};
use fraktor_remote_port::RemoteClockPort;
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  dsl::{Flow, RunnableGraph, Sink, Source},
  error::{AbruptTerminationError, StreamError},
  flow_control::{KillSwitch, KillSwitches, SharedKillSwitch},
  graph_ops::{
    junction::{Broadcast, Partition},
    GraphDsl, GraphFragment,
  },
  hub::{merge::MergeHub, partition::PartitionHub},
  io::tcp::TcpConnectionHandle,
  materializer::StreamMaterializer,
  operators::sink::SinkCompletion,
  shape::FlowShape,
  sync::Weak,
  traversal::{Keep, NotUsed},
};

use super::{inbound_run::stream_ended, DiscardStage, FramingStage, InboundListener, InboundRun, StreamFrame};
use crate::kernel::{
  artery::{
    artery_settings::ArterySettings,
    outbound::{TransportKillSwitch, TransportShutdownError},
  },
  sync::LockCell,
};

type Decoder<M> = dyn Fn(StreamId) -> Flow<StreamFrame, M, NotUsed> + Send + Sync;
type Receiver<M> = dyn Fn(StreamId) -> Sink<M, SinkCompletion> + Send + Sync;

fn wiring(error: impl Debug) -> StreamError {
  StreamError::from_message(format!("The graph of an inbound connection is wrong: {error:?}"))
}

/// The three inbound streams of a transport, which run all the time, and the flow that attaches a connection.
///
/// Each stream is a merge hub, the kill switches, the decoder and a sink. With several `inbound-lanes`, the ordinary
/// stream has a hub behind the decoder that spreads the messages over them.
///
/// A connection that fails leaves the streams alone. When a stream fails, all of them and all connections end, and the
/// streams start again (`attachInboundStreamRestart`).
pub struct InboundStreams<M> {
  own: Weak<Self>,
  settings: ArterySettings,
  transport_switch: TransportKillSwitch,
  decoder: Box<Decoder<M>>,
  /// The index of the lane of a message (`inboundLanePartitioner`).
  lane_of: Arc<dyn Fn(&M) -> usize + Send + Sync>,
  receiver: Box<Receiver<M>>,
  listener: Arc<dyn InboundListener>,
  materializer: StreamMaterializer,
  control_materializer: StreamMaterializer,
  executor: Arc<dyn TaskExecutor>,
  clock: Box<dyn RemoteClockPort + Send + Sync>,
  restarts: LockCell<RestartWindow>,
  run: LockCell<Option<InboundRun>>,
  has_large_stream: bool,
}

impl<M> InboundStreams<M> {
  /// Ends the streams and every connection in order (`inboundKillSwitch.shutdown()`,
  /// `ArteryTcpTransport.scala:501`).
  pub fn shut_down(&self) {
    if let Some(run) = self.run.with(|run| run.clone()) {
      run.kill_switch.shutdown();
    }
  }
}

impl<M: Send + 'static> InboundStreams<M> {
  /// The streams of the transport with `settings`. They take connections after [`run`](Self::run).
  ///
  /// `decoder` makes the part of a stream in front of its lanes, and `receiver` the part of each lane. `lane_of`
  /// chooses the lane of an ordinary message, modulo the number of lanes. `executor` hears the ends of the streams.
  /// `has_large_stream` is `false` without large message destinations.
  #[must_use]
  pub fn new(
    (settings, transport_switch): (ArterySettings, TransportKillSwitch),
    decoder: impl Fn(StreamId) -> Flow<StreamFrame, M, NotUsed> + Send + Sync + 'static,
    (lane_of, receiver): (
      impl Fn(&M) -> usize + Send + Sync + 'static,
      impl Fn(StreamId) -> Sink<M, SinkCompletion> + Send + Sync + 'static,
    ),
    listener: Arc<dyn InboundListener>,
    (materializer, executor): (StreamMaterializer, Arc<dyn TaskExecutor>),
    clock: impl RemoteClockPort + Send + Sync + 'static,
    has_large_stream: bool,
  ) -> Arc<Self> {
    let advanced = settings.advanced();
    let values = advanced.values();
    let timeout = u64::try_from(values.inbound_restart_timeout.as_nanos()).unwrap_or(u64::MAX);
    let max_restarts = i32::try_from(values.inbound_max_restarts).unwrap_or(i32::MAX);
    let restarts = RestartWindow::new(max_restarts, timeout, clock.now_nanos());
    let control_materializer = materializer.with_attributes(advanced.control_stream_materializer_attributes());
    let materializer = materializer.with_attributes(advanced.materializer_attributes());
    let lane_of: Box<dyn Fn(&M) -> usize + Send + Sync> = Box::new(lane_of);
    Arc::new_cyclic(|own| Self {
      own: Weak::clone(own),
      settings,
      transport_switch,
      decoder: Box::new(decoder),
      lane_of: Arc::from(lane_of),
      receiver: Box::new(receiver),
      listener,
      materializer,
      control_materializer,
      executor,
      clock: Box::new(clock),
      restarts: LockCell::new(SpinLockFactory.new_lock(), restarts),
      run: LockCell::new(SpinLockFactory.new_lock(), None),
      has_large_stream,
    })
  }

  /// Runs the streams (`runInboundStreams`). A transport does it once, and a failure of a stream does it again.
  ///
  /// # Errors
  ///
  /// Returns [`TransportShutdownError`] after the shutdown has begun, or what keeps a stream from starting.
  pub fn run(&self) -> Result<(), StreamError> {
    let kill_switch = KillSwitches::shared("inboundKillSwitch");
    let started = self.start(&kill_switch).inspect_err(|error| kill_switch.abort(error.clone()))?;
    let ends = started.completed.clone();
    let previous = self.run.with(|run| run.replace(started.clone()));
    drop(previous);
    for lanes in ends {
      self.hear_end(&started, lanes);
    }
    Ok(())
  }

  /// Runs `connection` into the streams (`connection.handleWith(inboundConnectionFlow)`).
  ///
  /// # Errors
  ///
  /// Returns [`TransportShutdownError`] when no stream has run yet, or what keeps the connection from starting. The
  /// connection is closed then.
  pub fn attach(
    &self,
    connection: Flow<ByteString, ByteString, TcpConnectionHandle>,
  ) -> Result<TcpConnectionHandle, StreamError> {
    let streams = self.run.with(|run| run.as_ref().map(|run| run.connection.clone()));
    let streams = streams.ok_or_else(|| StreamError::from_error(TransportShutdownError))?;
    let joined = connection.graph().clone().join(streams.graph().clone());
    let mut builder = GraphDsl::new();
    let closed = joined.add_to(&mut builder).and_then(|((), handle)| builder.build(handle));
    RunnableGraph::from_graph(closed.map_err(wiring)?).run(&self.materializer)
  }

  /// Waits for the end of the streams that run, whether they fail or not
  /// (`streamsCompleted`, `ArteryTransport.scala:735-744`). Only a shutdown can trust it, because the streams may
  /// start again.
  pub async fn streams_completed(&self) {
    let run = self.run.with(|run| run.clone());
    if let Some(run) = run {
      run.all_ended().await;
    }
  }

  fn start(&self, kill_switch: &SharedKillSwitch) -> Result<InboundRun, StreamError> {
    let (control, control_end) = self.run_stream(StreamId::Control, kill_switch, &self.control_materializer)?;
    let (ordinary, ordinary_ends) = self.run_ordinary(kill_switch)?;
    let (large, large_end) = if self.has_large_stream {
      let (sink, completed) = self.run_stream(StreamId::Large, kill_switch, &self.materializer)?;
      (sink, vec![vec![completed]])
    } else {
      let listener = Arc::clone(&self.listener);
      let warns = Flow::from_function(move |_: StreamFrame| listener.large_message_dropped());
      (warns.to_mat(Sink::ignore(), |_, _| NotUsed), vec![])
    };
    let completed = [vec![control_end], ordinary_ends].into_iter().chain(large_end).collect();
    let connection = self.connection_flow(kill_switch, [control, ordinary, large])?;
    let has_ended = Arc::new(AtomicBool::new(false));
    Ok(InboundRun { kill_switch: kill_switch.clone(), connection, completed, has_ended })
  }

  /// What a stream has in front of its lanes (`MergeHub.source`, `inboundFlow`).
  fn decoded(
    &self,
    stream: StreamId,
    kill_switch: &SharedKillSwitch,
    lanes: &SharedKillSwitch,
  ) -> Result<Source<M, Sink<StreamFrame, NotUsed>>, StreamError> {
    if self.transport_switch.is_shutdown() {
      return Err(StreamError::from_error(TransportShutdownError));
    }
    let hub = MergeHub::default().source().add_attributes(Attributes::log_levels(
      LogLevel::Debug,
      LogLevel::Debug,
      LogLevel::Off,
    ));
    let hub = hub.via_stage(kill_switch.flow()).via_stage(lanes.flow());
    Ok(hub.via_stage(self.transport_switch.switch().flow()).via((self.decoder)(stream)))
  }

  /// A stream with one lane.
  fn run_stream(
    &self,
    stream: StreamId,
    kill_switch: &SharedKillSwitch,
    materializer: &StreamMaterializer,
  ) -> Result<(Sink<StreamFrame, NotUsed>, SinkCompletion), StreamError> {
    let source = self.decoded(stream, kill_switch, &KillSwitches::shared("laneKillSwitch"))?;
    source.to_mat((self.receiver)(stream), Keep::both).run(materializer)
  }

  /// The ordinary stream with its `inbound-lanes` (`runInboundOrdinaryMessagesStream`).
  fn run_ordinary(
    &self,
    kill_switch: &SharedKillSwitch,
  ) -> Result<(Sink<StreamFrame, NotUsed>, Vec<SinkCompletion>), StreamError> {
    let lanes = self.settings.advanced().values().inbound_lanes;
    if lanes == 1 {
      let (sink, completed) = self.run_stream(StreamId::Ordinary, kill_switch, &self.materializer)?;
      return Ok((sink, vec![completed]));
    }
    let lane_switch = KillSwitches::shared("laneKillSwitch");
    let lane_of = Arc::clone(&self.lane_of);
    let buffer_size = self.settings.advanced().inbound_hub_buffer_size();
    let partitioner = move |_: usize, message: &M| Ok(Some(lane_of(message) % lanes));
    let hub = PartitionHub::new(partitioner, lanes, buffer_size)?;
    let source = self.decoded(StreamId::Ordinary, kill_switch, &lane_switch)?;
    let (sink, messages) = source.to_mat(hub.sink(), Keep::both).run(&self.materializer)?;
    let mut completed: Vec<SinkCompletion> = Vec::with_capacity(lanes);
    for _ in 0..lanes {
      let lane = messages.clone().to_mat((self.receiver)(StreamId::Ordinary), Keep::right);
      let lane = lane.run(&self.materializer).inspect_err(|error| lane_switch.abort(error.clone()))?;
      completed.push(lane);
    }
    // A lane that fails ends the others. They never complete by themselves.
    for lane in &completed {
      let lane_switch = lane_switch.clone();
      DetachedFuture::start(lane.clone(), Arc::clone(&self.executor)).on_complete(
        move |end| {
          if let Ok(Err(reason)) = end {
            lane_switch.abort(reason);
          }
        },
        Arc::clone(&self.executor),
      );
    }
    Ok((sink, completed))
  }

  /// `newInboundConnectionFlow` (`ArteryTcpTransport.scala:324-367`): the frames of a connection go to the stream of
  /// their header, and nothing comes back.
  fn connection_flow(
    &self,
    kill_switch: &SharedKillSwitch,
    streams: [Sink<StreamFrame, NotUsed>; 3],
  ) -> Result<Flow<ByteString, ByteString, NotUsed>, StreamError> {
    let to_stream = Partition::new(3, |frame: &StreamFrame| match frame.stream {
      | StreamId::Control => 0,
      | StreamId::Ordinary => 1,
      | StreamId::Large => 2,
    });
    let to_stream = to_stream.map_err(StreamError::from_error)?;
    // `alsoTo` cancels the connection when the streams have gone.
    let also_to = Broadcast::new(2, true).map_err(StreamError::from_error)?;
    let answer = GraphFragment::create(move |builder| {
      let (also_to, to_stream) = (builder.add(also_to), builder.add(to_stream));
      let nothing = builder.add(DiscardStage);
      builder.connect(also_to.outlets()[0], nothing.inlet())?;
      builder.connect(also_to.outlets()[1], to_stream.inlet())?;
      for (outlet, stream) in to_stream.outlets().iter().zip(&streams) {
        let (inlet, _) = stream.graph().add_to(builder)?;
        builder.connect(*outlet, inlet)?;
      }
      Ok((FlowShape::new(also_to.inlet(), nothing.outlet()), builder.not_used()))
    });
    let advanced = self.settings.advanced();
    let values = advanced.values();
    let limit = |size: usize| u32::try_from(size).unwrap_or(u32::MAX);
    let limits = FrameLimits::new(limit(values.maximum_frame_size), limit(values.maximum_large_frame_size));
    let framing = FramingStage::new(advanced.tcp_magic_values().to_vec(), limits);
    let bytes = Flow::from_function(|bytes: ByteString| bytes).via_stage(kill_switch.flow());
    Ok(bytes.via_stage(framing).via(Flow::from_graph(answer.map_err(wiring)?)))
  }

  fn hear_end(&self, run: &InboundRun, lanes: Vec<SinkCompletion>) {
    let (own, run) = (Weak::clone(&self.own), run.clone());
    DetachedFuture::start(stream_ended(lanes), Arc::clone(&self.executor)).on_complete(
      move |end| {
        let Some(streams) = own.upgrade().filter(|_| run.is_first_end()) else { return };
        // The outer failure is the one of an executor that has stopped with its system.
        let end = match end {
          | Ok(end) => end,
          | Err(error) => Err(StreamError::from_error(AbruptTerminationError::new(format!("{error}")))),
        };
        if let Err(cause) = end {
          streams.on_failure(run, &cause);
        }
      },
      Arc::clone(&self.executor),
    );
  }

  /// `attachInboundStreamRestart` (`ArteryTransport.scala:609-641`). The rule for a failed outbound stream without a
  /// stop is the one of the inbound streams, too.
  fn on_failure(&self, run: InboundRun, cause: &StreamError) {
    let end = if cause.downcast_ref::<TransportShutdownError>().is_some() {
      OutboundStreamEnd::TransportShutdown
    } else if cause.downcast_ref::<AbruptTerminationError>().is_some() {
      OutboundStreamEnd::Terminated
    } else {
      OutboundStreamEnd::Failed
    };
    if end.restart(self.transport_switch.is_shutdown()) != OutboundRestart::Counted {
      return;
    }
    if !self.allows_restart() {
      self.listener.terminate(cause);
      return;
    }
    self.listener.restarts(cause);
    run.kill_switch.shutdown();
    let own = Weak::clone(&self.own);
    // Nothing of the old run is left when the new one starts.
    DetachedFuture::start(run.all_ended(), Arc::clone(&self.executor)).on_complete(
      move |_| {
        let Some(streams) = own.upgrade() else { return };
        match streams.run() {
          | Err(error) if error.downcast_ref::<TransportShutdownError>().is_none() => {
            streams.listener.terminate(&error);
          },
          | _ => {},
        }
      },
      Arc::clone(&self.executor),
    );
  }

  fn allows_restart(&self) -> bool {
    let now = self.clock.now_nanos();
    self.restarts.with(|window| {
      let (next, allowed) = window.record_restart(now);
      *window = next;
      allowed
    })
  }
}
