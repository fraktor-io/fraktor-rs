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

//! The control, ordinary and large streams of one association (`Association.scala:772-1165`).

use alloc::{boxed::Box, format, vec::Vec};
use core::{future::poll_fn, mem::replace};

use fraktor_actor_kernel::kernel::{
  actor::scheduler::TaskExecutor,
  bytes::byte_string::ByteString,
  pattern::detached::DetachedFuture,
  sync::{Arc, SpinLockFactory},
};
use fraktor_actor_port::sync::LockFactory;
use fraktor_remote_kernel_domain::{
  framing::StreamId,
  outbound_stream::{OutboundRestart, OutboundStreamEnd},
  RestartWindow,
};
use fraktor_remote_port::RemoteClockPort;
use fraktor_stream_kernel::kernel::{
  dsl::{Flow, Source},
  error::{AbruptTerminationError, StreamError},
  flow_control::KillSwitches,
  graph_ops::GraphFragment,
  materializer::StreamMaterializer,
  operators::sink::SinkCompletion,
  sync::Weak,
  traversal::{Keep, NotUsed},
};

use super::{
  lane::{LaneClaim, LaneQueue, OutboundLane, OutboundRun},
  OutboundListener, OutboundOfferError, OutboundStopError, OutboundTransport, TransportKillSwitch,
  TransportShutdownError,
};
use crate::kernel::{
  artery::send_queue::{SendQueueBuffer, SendQueueError, SendQueueHandle, SendQueueStage},
  sync::LockCell,
};

#[cfg(test)]
#[path = "outbound_streams_test.rs"]
mod tests;

/// Turns the messages of a stream into the frames of its connection.
type Encoder<T> = dyn Fn(StreamId) -> Flow<T, ByteString, NotUsed> + Send + Sync;

/// What happens to a message that is offered to a lane.
enum Offered<T> {
  Done(Result<(), (OutboundOfferError, T)>),
  /// The message waits, and the caller has the claim to start the stream.
  Starts,
  ToRunning(SendQueueHandle<T>, T),
}

/// The three outbound streams of an association, their queues, restarts and kill switches.
///
/// Each stream is a send queue, a kill switch of its own, the kill switch of the transport, the encoder and
/// an [`OutboundTransport`]. The connection inside a stream restarts first. When the stream itself ends, the
/// next message starts it again. All three streams share one restart counter.
pub struct OutboundStreams<T> {
  own: Weak<Self>,
  transport: OutboundTransport,
  transport_switch: TransportKillSwitch,
  encoder: Box<Encoder<T>>,
  listener: Arc<dyn OutboundListener<T>>,
  materializer: StreamMaterializer,
  control_materializer: StreamMaterializer,
  executor: Arc<dyn TaskExecutor>,
  clock: Box<dyn RemoteClockPort + Send + Sync>,
  restarts: LockCell<RestartWindow>,
  /// In the order in which they start. The control stream comes first (`Association.scala:772-781`).
  lanes: [OutboundLane<T>; 3],
}

impl<T: Send + 'static> OutboundStreams<T> {
  /// The streams over `transport`. They take messages at once and start with [`associate`](Self::associate).
  ///
  /// `encoder` makes the part of a stream between its queue and its connection. `executor` hears the ends of
  /// the streams. Every stream runs on `materializer`, whose attributes choose the dispatcher.
  /// `has_large_stream` is `false` without large message destinations.
  #[must_use]
  pub fn new(
    transport: OutboundTransport,
    transport_switch: TransportKillSwitch,
    encoder: impl Fn(StreamId) -> Flow<T, ByteString, NotUsed> + Send + Sync + 'static,
    listener: Arc<dyn OutboundListener<T>>,
    (materializer, executor): (StreamMaterializer, Arc<dyn TaskExecutor>),
    clock: impl RemoteClockPort + Send + Sync + 'static,
    has_large_stream: bool,
  ) -> Arc<Self> {
    let advanced = transport.settings().advanced();
    let values = advanced.values();
    let timeout = u64::try_from(values.outbound_restart_timeout.as_nanos()).unwrap_or(u64::MAX);
    let max_restarts = i32::try_from(values.outbound_max_restarts).unwrap_or(i32::MAX);
    let restarts = RestartWindow::new(max_restarts, timeout, clock.now_nanos());
    let lanes = [
      OutboundLane::new(StreamId::Control, values.outbound_control_queue_size, true),
      OutboundLane::new(StreamId::Ordinary, values.outbound_message_queue_size, true),
      OutboundLane::new(StreamId::Large, values.outbound_large_message_queue_size, has_large_stream),
    ];
    let control_materializer = materializer.with_attributes(advanced.control_stream_materializer_attributes());
    let materializer = materializer.with_attributes(advanced.materializer_attributes());
    Arc::new_cyclic(|own| Self {
      own: Weak::clone(own),
      transport,
      transport_switch,
      encoder: Box::new(encoder),
      listener,
      materializer,
      control_materializer,
      executor,
      clock: Box::new(clock),
      restarts: LockCell::new(SpinLockFactory.new_lock(), restarts),
      lanes,
    })
  }

  /// Starts the streams, the control stream first (`associate`, `Association.scala:766-781`). A stream that
  /// another caller starts, or that has run before, is left alone. While the control stream has never run, the one
  /// caller that starts it starts the others, too, and nobody waits for that caller.
  ///
  /// # Errors
  ///
  /// Returns [`TransportShutdownError`] after the shutdown has begun, or what keeps a stream from starting.
  /// More than one of `outbound-lanes` is an error, because the ordinary stream has a single encoder.
  pub fn associate(&self) -> Result<(), StreamError> {
    let lanes = self.transport.settings().advanced().values().outbound_lanes;
    if lanes > 1 {
      return Err(StreamError::from_message(format!("outbound-lanes = {lanes} is not supported, only 1 is")));
    }
    let claim = |lane| LaneClaim::waiting(lane, &self.transport_switch).map_err(StreamError::from_error);
    let [control, others @ ..] = &self.lanes;
    let control_claim = claim(control)?;
    if control_claim.is_none() && !control.has_run() {
      return Ok(());
    }
    // All claims come before the first start, so another caller finds nothing to start in between.
    let others: Vec<_> = others.iter().map(claim).collect::<Result<_, _>>()?;
    control_claim.into_iter().chain(others.into_iter().flatten()).try_for_each(|mut claim| self.start(&mut claim))
  }

  /// Adds `message` to the queue of `stream`. It starts a stream that has ended.
  ///
  /// # Errors
  ///
  /// Returns `message` with the reason when the stream does not take it.
  pub fn offer(&self, stream: StreamId, message: T) -> Result<(), (OutboundOfferError, T)> {
    let lane = self.lane(stream);
    let offered = lane.queue.with(|queue| match queue {
      | LaneQueue::Disabled => Offered::Done(Err((OutboundOfferError::Disabled, message))),
      | LaneQueue::Removed => Offered::Done(Err((OutboundOfferError::Removed, message))),
      | LaneQueue::Running(running) => Offered::ToRunning(running.clone(), message),
      | LaneQueue::Waiting(buffer) | LaneQueue::Starting(buffer) => {
        Offered::Done(buffer.offer(message).map_err(|message| (OutboundOfferError::Full, message)))
      },
      | LaneQueue::Lazy(_) if self.transport_switch.is_shutdown() => {
        Offered::Done(Err((OutboundOfferError::ShuttingDown, message)))
      },
      | LaneQueue::Lazy(buffer) => match buffer.offer(message) {
        | Err(message) => Offered::Done(Err((OutboundOfferError::Full, message))),
        | Ok(()) => {
          *queue = LaneQueue::Starting(replace(buffer, SendQueueBuffer::new(0)));
          lane.begin_start();
          Offered::Starts
        },
      },
    });
    match offered {
      | Offered::Done(result) => result,
      | Offered::ToRunning(running, message) => running.offer(message).map_err(|(error, message)| match error {
        | SendQueueError::Full => (OutboundOfferError::Full, message),
        | _ => (OutboundOfferError::Stopped, message),
      }),
      | Offered::Starts => {
        let mut claim = LaneClaim::restarted(lane);
        if let Err(cause) = self.start(&mut claim) {
          self.discard_unstarted(claim, &cause);
        }
        Ok(())
      },
    }
  }

  /// Sends one message of `make` to each stream that runs, and returns how many there were. An ended stream
  /// does not start for it (`sendToAllQueues`, `Association.scala:530-549`), not even one that ends during `make`.
  ///
  /// The transport does it for the flush before a shutdown, and the count is the number of the
  /// acknowledgements to wait for.
  pub fn send_to_running(&self, excludes_control: bool, mut make: impl FnMut() -> T) -> u32 {
    let lanes = self.lanes.iter().filter(|lane| !(excludes_control && lane.stream == StreamId::Control));
    let takes = |queue: &mut LaneQueue<T>| {
      matches!(queue, LaneQueue::Waiting(_) | LaneQueue::Starting(_) | LaneQueue::Running(_))
    };
    let mut sent = 0;
    for lane in lanes.filter(|lane| lane.queue.with(takes)) {
      if Self::offer_if_running(lane, make()) {
        sent += 1;
      }
    }
    sent
  }

  /// Adds `message` to the queue of a stream that has not ended, and never starts one. Returns whether there was
  /// such a queue. Pekko counts a message that a full queue refuses, too (`Association.scala:536-540`).
  fn offer_if_running(lane: &OutboundLane<T>, message: T) -> bool {
    // What is left of the message drops outside of the lock.
    let (is_running, left) = lane.queue.with(|queue| match queue {
      | LaneQueue::Waiting(buffer) | LaneQueue::Starting(buffer) => (true, buffer.offer(message).err().map(Err)),
      | LaneQueue::Running(running) => (true, Some(Ok((running.clone(), message)))),
      | LaneQueue::Lazy(_) | LaneQueue::Disabled | LaneQueue::Removed => (false, Some(Err(message))),
    });
    if let Some(Ok((running, message))) = left {
      drop(running.offer(message));
    }
    is_running
  }

  /// Stops an idle stream. The control stream keeps its state and only closes its connection
  /// (`Association.scala:708-745`). Returns whether there was something to stop.
  pub fn stop_idle(&self, stream: StreamId) -> bool {
    if stream == StreamId::Control {
      return self.transport.stop_idle_control();
    }
    self.lane(stream).stop(OutboundStopError::Idle)
  }

  /// Stops every stream to a quarantined peer (`abortQuarantined`, `Association.scala:663-677`).
  pub fn stop_quarantined(&self) {
    for lane in &self.lanes {
      lane.stop(OutboundStopError::Quarantined);
    }
  }

  /// Stops every stream for good, after the association was removed
  /// (`removedAfterQuarantined`, `Association.scala:627-647`).
  pub fn remove(&self) {
    for lane in &self.lanes {
      let previous = lane.queue.with(|queue| match queue {
        | LaneQueue::Disabled => LaneQueue::Disabled,
        | _ => replace(queue, LaneQueue::Removed),
      });
      self.discard(lane.stream, previous);
    }
    self.stop_quarantined();
  }

  /// Waits for the end of every stream that has run, whether it failed or not
  /// (`streamsCompleted`, `Association.scala:1139-1147`). A stream that somebody starts at the moment counts, too.
  /// Only a shutdown can trust it, because a stream may start again.
  pub async fn streams_completed(&self) {
    // A start leaves its run in the lane before it settles, so the runs are read afterwards.
    for lane in &self.lanes {
      poll_fn(|context| lane.poll_settled(context.waker())).await;
    }
    let completions: Vec<SinkCompletion> =
      self.lanes.iter().filter_map(|lane| lane.run.with(|run| run.as_ref().map(|run| run.completed.clone()))).collect();
    for completed in completions {
      drop(completed.await);
    }
  }

  fn lane(&self, stream: StreamId) -> &OutboundLane<T> {
    match stream {
      | StreamId::Control => &self.lanes[0],
      | StreamId::Ordinary => &self.lanes[1],
      | StreamId::Large => &self.lanes[2],
    }
  }

  /// Runs the stream of a claimed lane and gives it the queue that waits (`runOutboundControlStream` and the
  /// others). It fails when the shutdown has begun after the claim.
  fn start(&self, claim: &mut LaneClaim<'_, T>) -> Result<(), StreamError> {
    let lane = claim.lane;
    let stream = lane.stream;
    let (name, materializer) = match stream {
      | StreamId::Control => ("outboundControlStreamKillSwitch", &self.control_materializer),
      | StreamId::Ordinary => ("outboundMessagesKillSwitch", &self.materializer),
      | StreamId::Large => ("outboundLargeMessagesKillSwitch", &self.materializer),
    };
    let kill_switch = KillSwitches::shared(name);
    let listener = Arc::clone(&self.listener);
    let queue = SendQueueStage::new(move |pending: Vec<T>| {
      if !pending.is_empty() {
        listener.dropped(stream, pending);
      }
    });
    let blueprint = Source::from_graph(GraphFragment::from_stage(queue))
      .via_stage(kill_switch.flow())
      .via_stage(self.transport_switch.switch().flow())
      .via((self.encoder)(stream))
      .to_mat(self.transport.sink(stream), Keep::both);
    if self.transport_switch.is_shutdown() {
      return Err(StreamError::from_error(TransportShutdownError));
    }
    let (running, completed) = blueprint.run(materializer)?;
    let run = OutboundRun { kill_switch: Some(kill_switch), completed: completed.clone(), stopping: None };
    let previous = lane.run.with(|slot| slot.replace(run));
    drop(previous);
    match claim.run(&running) {
      | Ok(()) => running.wake(),
      | Err(buffer) => self.discard(stream, LaneQueue::Waiting(buffer)),
    }
    self.hear_end(stream, completed);
    // The association may have been removed while the stream started.
    if lane.queue.with(|queue| matches!(queue, LaneQueue::Removed)) {
      lane.stop(OutboundStopError::Quarantined);
    }
    Ok(())
  }

  /// Hands the messages of `queue` to the listener.
  fn discard(&self, stream: StreamId, queue: LaneQueue<T>) {
    if let LaneQueue::Waiting(mut buffer) | LaneQueue::Starting(mut buffer) | LaneQueue::Lazy(mut buffer) = queue {
      if !buffer.is_empty() {
        self.listener.dropped(stream, buffer.drain_all());
      }
    }
  }

  /// The claimed stream did not start. The next message tries again, unless the transport shuts down.
  fn discard_unstarted(&self, mut claim: LaneClaim<'_, T>, cause: &StreamError) {
    claim.forgo();
    self.make_lazy(claim.lane);
    if cause.downcast_ref::<TransportShutdownError>().is_none() {
      self.listener.restarts(claim.lane.stream, Some(cause));
    }
  }

  fn hear_end(&self, stream: StreamId, completed: SinkCompletion) {
    let own = Weak::clone(&self.own);
    let ended = move |end| {
      if let Some(streams) = own.upgrade() {
        // The outer failure is the one of an executor that has stopped with its system.
        let end = match end {
          | Ok(end) => end,
          | Err(error) => Err(StreamError::from_error(AbruptTerminationError::new(format!("{error}")))),
        };
        streams.on_end(stream, end.err());
      }
    };
    DetachedFuture::start(completed, Arc::clone(&self.executor)).on_complete(ended, Arc::clone(&self.executor));
  }

  /// `attachOutboundStreamRestart` (`Association.scala:965-1082`).
  fn on_end(&self, stream: StreamId, cause: Option<StreamError>) {
    let lane = self.lane(stream);
    let is_removed = lane.queue.with(|queue| matches!(queue, LaneQueue::Removed));
    let is_closed = self.transport_switch.is_shutdown() || is_removed;
    let stopping = lane.run.with(|run| run.as_ref().and_then(|run| run.stopping));
    let end = ending(cause.as_ref(), stopping);
    if end.quarantines(stream == StreamId::Control, is_closed) {
      let cause = cause.as_ref().map_or_else(Default::default, |cause| format!("{cause}"));
      self.listener.quarantine(format!("Outbound control stream restarted. {cause}"));
    }
    match (end.restart(is_closed), &cause) {
      | (OutboundRestart::Counted, Some(cause)) if !self.allows_restart() => self.listener.terminate(stream, cause),
      | (OutboundRestart::Lazy | OutboundRestart::Counted, _) => {
        self.make_lazy(lane);
        self.listener.restarts(stream, cause.as_ref());
      },
      | (OutboundRestart::Never, _) => {},
    }
  }

  fn allows_restart(&self) -> bool {
    let now = self.clock.now_nanos();
    self.restarts.with(|window| {
      let (next, allowed) = window.record_restart(now);
      *window = next;
      allowed
    })
  }

  /// The next message starts the stream (`lazyRestart`).
  fn make_lazy(&self, lane: &OutboundLane<T>) {
    let fresh = LaneQueue::Lazy(SendQueueBuffer::new(lane.capacity));
    let previous = lane.queue.with(|queue| match queue {
      | LaneQueue::Removed => fresh,
      | _ => replace(queue, fresh),
    });
    self.discard(lane.stream, previous);
  }
}

/// Reads the end of a stream from its failure and from the reason the association had to stop it.
fn ending(cause: Option<&StreamError>, stopping: Option<OutboundStopError>) -> OutboundStreamEnd {
  let Some(cause) = cause else { return OutboundStreamEnd::Completed };
  if cause.downcast_ref::<TransportShutdownError>().is_some() {
    return OutboundStreamEnd::TransportShutdown;
  }
  if cause.downcast_ref::<AbruptTerminationError>().is_some() {
    return OutboundStreamEnd::Terminated;
  }
  match cause.downcast_ref::<OutboundStopError>().copied().or(stopping) {
    | Some(OutboundStopError::Idle) => OutboundStreamEnd::StoppedIdle,
    | Some(OutboundStopError::Quarantined) => OutboundStreamEnd::StoppedQuarantined,
    | None => OutboundStreamEnd::Failed,
  }
}
