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
use core::{future::poll_fn, mem::replace, time::Duration};

use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;
use fraktor_actor_kernel::kernel::{
  actor::scheduler::{Scheduler, TaskExecutor},
  bytes::byte_string::ByteString,
  pattern::detached::DetachedFuture,
  sync::{Arc, SpinLockFactory},
};
use fraktor_actor_port::sync::LockFactory;
use fraktor_remote_domain::{
  association_state::{OutboundSendDecision, RemoteUidState},
  framing::StreamId,
  outbound_stream::{IdleAction, IdleAssociation, OutboundRestart, OutboundStreamEnd},
  RestartWindow,
};
use fraktor_remote_port::RemoteClockPort;
use fraktor_stream_kernel::kernel::{
  dsl::{Flow, Source},
  error::{AbruptTerminationError, StreamError},
  flow_control::{
    monitor::{WatchTerminationFlow, WatchTerminationFuture},
    KillSwitch, KillSwitches, SharedKillSwitch,
  },
  graph_ops::{GraphFlow, GraphFragment},
  hub::merge::MergeHub,
  materializer::StreamMaterializer,
  operators::recover::{RecoverSource, RecoverWithStage},
  sync::Weak,
  traversal::{Keep, NotUsed},
};

use super::{
  lane::{LaneClaim, LaneQueue, OutboundLane, OutboundRun, RunCompletion},
  AssociationTimers, OutboundListener, OutboundOfferError, OutboundStopError, OutboundTransport, TimedAssociation,
  TransportKillSwitch, TransportShutdownError,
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

/// The queue of the first lane of a run, the ones of the other lanes, and the end of the run.
type RunningLanes<T> = (SendQueueHandle<T>, DropOneByOne<Vec<SendQueueHandle<T>>>, RunCompletion);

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
/// an [`OutboundTransport`]. With several `outbound-lanes`, the ordinary stream has a queue and an encoder for each
/// of them, and a merge hub in front of the one connection.
///
/// The connection inside a stream restarts first. When the stream itself ends, the next message starts it again. All
/// three streams share one restart counter.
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
  timers: AssociationTimers,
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
      OutboundLane::new(StreamId::Control, values.outbound_control_queue_size, 1),
      OutboundLane::new(StreamId::Ordinary, values.outbound_message_queue_size, values.outbound_lanes),
      OutboundLane::new(StreamId::Large, values.outbound_large_message_queue_size, usize::from(has_large_stream)),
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
      timers: AssociationTimers::new(),
    })
  }

  /// Lets the timers of `association` run on `scheduler`. Comes before [`associate`](Self::associate), because the
  /// idle timer starts with the control stream (`Association.scala:815`).
  ///
  /// The idle timer stops the streams that nobody has used for `stop-idle-outbound-after`, and quarantines the peer
  /// after `quarantine-idle-outbound-after` (`setupIdleTimer`, `Association.scala:687-747`).
  pub fn use_timers(&self, scheduler: Arc<dyn Scheduler>, association: Weak<dyn TimedAssociation>) {
    self.timers.attach(scheduler, association);
  }

  /// Starts the streams, the control stream first (`associate`, `Association.scala:766-781`). A stream that
  /// another caller starts, or that has run before, is left alone. While the control stream has never run, the one
  /// caller that starts it starts the others, too, and nobody waits for that caller.
  ///
  /// # Errors
  ///
  /// Returns [`TransportShutdownError`] after the shutdown has begun, or what keeps a stream from starting.
  pub fn associate(&self) -> Result<(), StreamError> {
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

  /// Adds `message` to the queue with `queue_index` (`queues(queueIndex).offer`, `Association.scala:457-463`): `0` for
  /// the control stream, `1` for the large one, and from `2` on one for each of the `outbound-lanes`. The
  /// [`StreamLaneDecision`](crate::kernel::large_message::StreamLaneDecision) of a message has the index.
  ///
  /// It starts a stream that has ended. The ordinary stream only starts again with a message for its first lane, and
  /// the other lanes refuse their messages until then (`Association.scala:926-931`, `984-985`).
  ///
  /// # Panics
  ///
  /// Panics when there is no queue with this index.
  ///
  /// # Errors
  ///
  /// Returns `message` with the reason when the stream does not take it.
  pub fn offer(&self, queue_index: usize, message: T) -> Result<(), (OutboundOfferError, T)> {
    let (lane, queue) = self.queue(queue_index);
    let offered = queue.with(|queue| match queue {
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

  /// Sends one message of `make` to each queue whose stream runs, and returns how many there were. An ended stream
  /// does not start for it (`sendToAllQueues`, `Association.scala:530-549`), not even one that ends during `make`.
  /// The later lanes of an ended ordinary stream still count, because only its first lane waits for a restart.
  ///
  /// The transport does it for the flush before a shutdown, and the count is the number of the
  /// acknowledgements to wait for.
  pub fn send_to_running(&self, excludes_control: bool, mut make: impl FnMut() -> T) -> u32 {
    let [control, ordinary, large] = &self.lanes;
    let queues = control.queues().chain(large.queues()).chain(ordinary.queues()).skip(usize::from(excludes_control));
    let takes = |queue: &mut LaneQueue<T>| {
      matches!(queue, LaneQueue::Waiting(_) | LaneQueue::Starting(_) | LaneQueue::Running(_))
    };
    let mut sent = 0;
    for queue in queues.filter(|queue| queue.with(takes)) {
      if Self::offer_if_running(queue, make()) {
        sent += 1;
      }
    }
    sent
  }

  /// Adds `message` to the queue of a stream that has not ended, and never starts one. Returns whether there was
  /// such a queue. Pekko counts a message that a full queue refuses, too (`Association.scala:536-540`).
  fn offer_if_running(queue: &LockCell<LaneQueue<T>>, message: T) -> bool {
    // What is left of the message drops outside of the lock.
    let (is_running, left) = queue.with(|queue| match queue {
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

  /// Stops the streams after `stop-quarantined-after-idle`, if the peer is still quarantined then. The association
  /// calls it for each quarantine (`setupStopQuarantinedTimer`, `Association.scala:655-661`).
  pub fn stop_quarantined_later(&self) {
    let own = Weak::clone(&self.own);
    let stop = move |association: &dyn TimedAssociation| {
      let is_quarantined = association.uid_state() == RemoteUidState::UidQuarantined;
      if let Some(streams) = own.upgrade().filter(|_| is_quarantined) {
        streams.stop_quarantined();
      }
    };
    let after = self.transport.settings().advanced().values().stop_quarantined_after_idle;
    self.timers.book_quarantined(after, stop, &self.executor);
  }

  /// Takes [`stop_quarantined_later`](Self::stop_quarantined_later) back, because the peer has a new incarnation
  /// (`Association.scala:313`).
  pub fn keep_running(&self) {
    self.timers.cancel_quarantined();
  }

  /// Stops every stream to a quarantined peer (`abortQuarantined`, `Association.scala:663-677`).
  pub fn stop_quarantined(&self) {
    self.timers.cancel_idle();
    for lane in &self.lanes {
      lane.stop(OutboundStopError::Quarantined);
    }
  }

  /// Stops every stream for good, after the association was removed
  /// (`removedAfterQuarantined`, `Association.scala:627-647`).
  pub fn remove(&self) {
    for lane in &self.lanes {
      for queue in lane.queues() {
        let previous = queue.with(|queue| match queue {
          | LaneQueue::Disabled => LaneQueue::Disabled,
          | _ => replace(queue, LaneQueue::Removed),
        });
        self.discard(lane.stream, previous);
      }
    }
    self.timers.cancel_all();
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
    let completions: Vec<RunCompletion> =
      self.lanes.iter().filter_map(|lane| lane.run.with(|run| run.as_ref().map(|run| run.completed.clone()))).collect();
    for completed in completions {
      drop(completed.all().await);
    }
  }

  fn lane(&self, stream: StreamId) -> &OutboundLane<T> {
    match stream {
      | StreamId::Control => &self.lanes[0],
      | StreamId::Ordinary => &self.lanes[1],
      | StreamId::Large => &self.lanes[2],
    }
  }

  /// The queue with `index`, and its stream (`Association.scala:122-124`).
  fn queue(&self, index: usize) -> (&OutboundLane<T>, &LockCell<LaneQueue<T>>) {
    let (stream, lane) = match index {
      | OutboundSendDecision::CONTROL_QUEUE_INDEX => (StreamId::Control, 0),
      | OutboundSendDecision::LARGE_QUEUE_INDEX => (StreamId::Large, 0),
      | _ => (StreamId::Ordinary, index - OutboundSendDecision::ORDINARY_QUEUE_INDEX),
    };
    let stream = self.lane(stream);
    let Some(queue) = stream.queues().nth(lane) else { panic!("there is no outbound queue with the index {index}") };
    (stream, queue)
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
    let source = Source::from_graph(GraphFragment::from_stage(queue))
      .via_stage(kill_switch.flow())
      .via_stage(self.transport_switch.switch().flow())
      .via((self.encoder)(stream));
    if self.transport_switch.is_shutdown() {
      return Err(StreamError::from_error(TransportShutdownError));
    }
    lane.renew_later_queues();
    let (running, later, completed) = if lane.has_one_queue() {
      let (running, completed) = source.to_mat(self.transport.sink(stream), Keep::both).run(materializer)?;
      (running, DropOneByOne::default(), RunCompletion::new(Vec::new(), completed))
    } else {
      self.run_lanes(lane, source, &kill_switch, materializer).inspect_err(|error| kill_switch.abort(error.clone()))?
    };
    let run = OutboundRun { kill_switch: Some(kill_switch), completed: completed.clone(), stopping: None };
    let previous = lane.run.with(|slot| slot.replace(run));
    drop(previous);
    match claim.run(&running) {
      | Ok(()) => running.wake(),
      | Err(buffer) => self.discard(stream, LaneQueue::Waiting(buffer)),
    }
    for stopped in lane.run_later_queues(&later) {
      self.discard(stream, stopped);
    }
    self.hear_end(stream, completed);
    if stream == StreamId::Control {
      self.book_idle_timer();
    }
    // The association may have been removed while the stream started.
    if lane.queue.with(|queue| matches!(queue, LaneQueue::Removed)) {
      self.timers.cancel_all();
      lane.stop(OutboundStopError::Quarantined);
    }
    Ok(())
  }

  /// `setupIdleTimer` (`Association.scala:687-747`).
  fn book_idle_timer(&self) {
    let values = self.transport.settings().advanced().values();
    let stop_after = values.stop_idle_outbound_after;
    let initial_delay = values.tcp.connection_timeout.max(stop_after) + Duration::from_secs(1);
    let own = Weak::clone(&self.own);
    let tick = move |association: &dyn TimedAssociation| {
      if let Some(streams) = own.upgrade() {
        streams.on_idle_tick(association);
      }
    };
    self.timers.book_idle((initial_delay, stop_after / 2), tick, &self.executor);
  }

  fn on_idle_tick(&self, association: &dyn TimedAssociation) {
    let values = self.transport.settings().advanced().values();
    let quarantine_after = values.quarantine_idle_outbound_after;
    let nanos = |duration: Duration| u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX);
    let idle = || IdleAssociation::at(self.clock.now_nanos(), association.last_used_nanos(), association.uid_state());
    match idle().on_tick(nanos(values.stop_idle_outbound_after), nanos(quarantine_after)) {
      | IdleAction::Nothing => {},
      | IdleAction::StopStreams => {
        for lane in &self.lanes {
          self.stop_idle(lane.stream);
        }
      },
      | IdleAction::Quarantine => {
        association.quarantine(format!("Idle longer than quarantine-idle-outbound-after [{quarantine_after:?}]"));
        if idle().stops_without_uid(nanos(quarantine_after)) {
          self.stop_quarantined();
        }
      },
    }
  }

  /// Runs `source` once for each lane, all of them into one connection (`Association.scala:878-913`). Returns the queue
  /// of the first lane, and the ones of the others. Parts that run when it fails are left to the kill switch.
  fn run_lanes(
    &self,
    lane: &OutboundLane<T>,
    source: Source<ByteString, SendQueueHandle<T>>,
    kill_switch: &SharedKillSwitch,
    materializer: &StreamMaterializer,
  ) -> Result<RunningLanes<T>, StreamError> {
    let (hub, transport) = MergeHub::default()
      .source()
      .via_stage(kill_switch.flow())
      .to_mat(self.transport.sink(lane.stream), Keep::both)
      .run(materializer)?;
    let watch = Flow::from_graph(GraphFlow::from_flow_stage(WatchTerminationFlow::new()));
    let blueprint = source
      .via_mat(watch, Keep::both)
      // The merge hub would log the failure.
      .via_stage(RecoverWithStage::new(|_| Some(RecoverSource::empty())))
      .to(hub);
    let (first, first_end) = blueprint.run(materializer)?;
    let later: Vec<(SendQueueHandle<T>, WatchTerminationFuture)> =
      lane.queues().skip(1).map(|_| blueprint.run(materializer)).collect::<Result<_, _>>()?;
    let (later, later_ends): (Vec<_>, Vec<_>) = later.into_iter().unzip();
    let completed = RunCompletion::new([first_end].into_iter().chain(later_ends).collect(), transport);
    completed.tear_down_together(kill_switch, &self.executor);
    Ok((first, DropOneByOne(later), completed))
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

  fn hear_end(&self, stream: StreamId, completed: RunCompletion) {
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
    DetachedFuture::start(completed.all(), Arc::clone(&self.executor)).on_complete(ended, Arc::clone(&self.executor));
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
      | (OutboundRestart::Counted, Some(cause)) if !self.allows_restart() => {
        self.timers.cancel_all();
        self.listener.terminate(stream, cause);
      },
      | (OutboundRestart::Lazy | OutboundRestart::Counted, _) => {
        self.make_lazy(lane);
        self.listener.restarts(stream, cause.as_ref());
      },
      | (OutboundRestart::Never, Some(_)) => self.timers.cancel_all(),
      | (OutboundRestart::Never, None) => {},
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

  /// The next message for the first lane starts the stream (`lazyRestart`).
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
