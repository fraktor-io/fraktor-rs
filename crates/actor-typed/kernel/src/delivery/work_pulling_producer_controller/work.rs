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

//! A work pulling producer controller while its producer is connected.

use alloc::{
  collections::{BTreeMap, BTreeSet, VecDeque},
  format,
  string::String,
  vec::Vec,
};

use fraktor_actor_kernel::kernel::{
  actor::supervision::ActorError, drop_one_by_one::DropOneByOne, routing::TimeoutError, Done,
};
use fraktor_actor_port::execution_host;
use fraktor_actor_typed_domain::{DurableQueueAttempt, WorkPullingRequest, WorkPullingRoute, WorkPullingWorker};

use super::{
  Command, HandOver, Job, Origin, RequestNext, Settings, Storing, Unconfirmed, WorkPullingProducerController, Worker,
  WorkerStats,
};
use crate::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
  context::ActorContext,
  delivery::{
    self, durable_producer_queue, enforce_local, ConsumerController, DeliveryArgumentError, DeliveryStateError,
    ProducerController,
  },
  logging::LoggerOps,
  props::Props,
};

type Context<'a, T> = dyn ActorContext<WorkPullingProducerController<T>> + 'a;

/// `WorkPullingProducerControllerImpl` with its `State`
/// (`WorkPullingProducerControllerImpl.scala:95-107, 277-704`).
pub(super) struct Work<T: 'static> {
  pub(super) producer_id: String,
  pub(super) self_ref: ActorRef<WorkPullingProducerController<T>>,
  pub(super) durable_queue: Option<ActorRef<durable_producer_queue::Command<T>>>,
  pub(super) settings: Settings,
  pub(super) worker_request_next: ActorRef<delivery::RequestNext<T>>,
  pub(super) request_next: RequestNext<T>,
  /// Messages that no worker could take, up to `buffer_size`.
  pub(super) stash: DropOneByOne<VecDeque<Command<T>>>,
  /// Sequence number of the next message in the durable queue. It stays the same without one.
  pub(super) current_seq_nr: u64,
  /// By the `producer_id` of their producer controllers.
  pub(super) workers: DropOneByOne<BTreeMap<String, Worker<T>>>,
  /// By sequence number in the durable queue.
  pub(super) storing: DropOneByOne<BTreeMap<u64, Storing<T>>>,
  pub(super) producer: ActorRef<RequestNext<T>>,
  /// Whether the producer has an open request.
  pub(super) requested: bool,
}

impl<T: Clone + Send + Sync + 'static> Work<T> {
  pub(super) fn on_command(
    &mut self,
    ctx: &mut Context<'_, T>,
    command: WorkPullingProducerController<T>,
  ) -> Result<Behavior<WorkPullingProducerController<T>>, ActorError> {
    self.receive(ctx, command.0)
  }

  /// Handles one command (`WorkPullingProducerControllerImpl.scala:624-677`).
  fn receive(
    &mut self,
    ctx: &mut Context<'_, T>,
    command: Command<T>,
  ) -> Result<Behavior<WorkPullingProducerController<T>>, ActorError> {
    match command {
      | Command::Start(producer) => self.start(ctx, producer)?,
      | Command::GetWorkerStats(reply_to) => reply_to.tell(WorkerStats { number_of_workers: self.workers.len() }),
      | Command::Job(job) => self.on_job(ctx, job)?,
      | Command::CurrentWorkers(current) => self.on_current_workers(ctx, &current),
      | Command::WorkerRequestNext(next) => return self.on_worker_request_next(ctx, next),
      | Command::Ack { out_key, seq_nr } => {
        if !self.on_ack(ctx, &out_key, seq_nr) {
          return Ok(Behaviors::unhandled());
        }
      },
      | Command::AskTimeout { out_key, seq_nr } => {
        ctx.log().debug2("Message seqNr [{}] sent to worker [{}] timed out. It will be redelivered.", seq_nr, out_key)
      },
      | Command::StoreMessageSentCompleted { seq_nr } => self.on_stored(ctx, seq_nr)?,
      | Command::StoreMessageSentFailed { seq_nr, attempt } => self.on_store_failed(ctx, seq_nr, attempt)?,
      | Command::DurableQueueTerminated => return Err(DeliveryStateError::DurableQueueTerminated.into()),
      | Command::LoadStateReply(_) | Command::LoadStateFailed(_) => {
        return Err(ActorError::message("Unexpected message: the state of the durable queue is loaded."));
      },
    }
    Ok(Behaviors::same())
  }

  /// Gives every waiting message one more turn. It may go back into the stash.
  pub(super) fn unstash_all(&mut self, ctx: &mut Context<'_, T>) -> Result<(), ActorError> {
    for _ in 0..self.stash.len() {
      if let Some(command) = self.stash.pop_front() {
        self.receive(ctx, command)?;
      }
    }
    Ok(())
  }

  /// `WorkPullingProducerControllerImpl.scala:616-622`.
  fn start(
    &mut self,
    ctx: &mut Context<'_, T>,
    producer: ActorRef<RequestNext<T>>,
  ) -> Result<(), DeliveryArgumentError> {
    enforce_local(&producer)?;
    ctx.log().debug_n("Register new Producer [{:?}], currentSeqNr [{}].", &[&producer.path(), &self.current_seq_nr]);
    self.producer = producer;
    if self.requested {
      self.producer.tell(self.request_next.clone());
    }
    Ok(())
  }

  /// Sends or stores a message for one of the workers with demand, or lets it wait
  /// (`WorkPullingProducerControllerImpl.scala:304-340, 414-468`).
  fn on_job(&mut self, ctx: &mut Context<'_, T>, job: Job<T>) -> Result<(), ActorError> {
    let was_stashed = matches!(job.origin, Origin::Stash);
    let worker = self.select_worker();
    let size = self.stash.len();
    let route = WorkPullingRoute::decide(
      self.durable_queue.is_some(),
      self.requested,
      was_stashed,
      worker.is_some(),
      size >= self.settings.buffer_size,
    );
    match (route, worker) {
      | (WorkPullingRoute::Refuse, _) => return Err(DeliveryStateError::NotRequested.into()),
      | (WorkPullingRoute::Overflow, _) => return Err(DeliveryArgumentError::BufferFull { size }.into()),
      | (WorkPullingRoute::Send, Some(out_key)) => {
        self.deliver(ctx, &out_key, self.current_seq_nr, job.message, job.reply_to, was_stashed)?;
      },
      | (WorkPullingRoute::Store, Some(out_key)) => self.store_first(ctx, out_key, job),
      | (WorkPullingRoute::Stash, _) | (_, None) => self.wait(ctx, job),
    }
    Ok(())
  }

  /// A message that is not stored yet does not count as stashed later
  /// (`WorkPullingProducerControllerImpl.scala:333-338, 435-441, 460-466`).
  fn wait(&mut self, ctx: &Context<'_, T>, mut job: Job<T>) {
    ctx.log().debug_n("Stashing message, seqNr [{}]", &[&self.current_seq_nr]);
    if self.durable_queue.is_none() {
      if matches!(job.origin, Origin::Producer) {
        self.requested = false;
      }
      job.origin = Origin::Stash;
    }
    self.stash.push_back(Command::Job(job));
  }

  /// Chooses a random worker with demand that no message is stored for right now
  /// (`WorkPullingProducerControllerImpl.scala:398-412`).
  fn select_worker(&self) -> Option<String> {
    let preselected: BTreeSet<&str> = self.storing.values().map(|storing| storing.out_key.as_str()).collect();
    let eligible: Vec<&String> = self
      .workers
      .iter()
      .filter(|(key, worker)| {
        WorkPullingWorker::is_eligible(worker.ask_next_to.is_some(), preselected.contains(key.as_str()))
      })
      .map(|(key, _)| key)
      .collect();
    let index = WorkPullingWorker::choose(execution_host().random_u64(), eligible.len() as u64)?;
    eligible.get(usize::try_from(index).ok()?).map(|key| (*key).clone())
  }

  /// Hands a message to the producer controller of a worker, and asks the producer for the next one
  /// when another worker has demand (`WorkPullingProducerControllerImpl.scala:342-391`).
  fn deliver(
    &mut self,
    ctx: &mut Context<'_, T>,
    out_key: &str,
    total_seq_nr: u64,
    message: T,
    reply_to: Option<ActorRef<Done>>,
    was_stashed: bool,
  ) -> Result<(), ActorError> {
    let with_demand = self.workers.values().filter(|worker| worker.ask_next_to.is_some()).count();
    let next = WorkPullingRequest::after_message(
      self.durable_queue.is_some(),
      self.requested,
      was_stashed,
      with_demand >= 2,
      self.stash.is_empty(),
    )
    .ok_or(DeliveryStateError::NotRequested)?;
    let copy = message.clone();
    let Some(worker) = self.workers.get_mut(out_key) else {
      return Ok(());
    };
    let Some(ask_next_to) = worker.ask_next_to.take() else {
      return Ok(());
    };
    let seq_nr = worker.seq_nr;
    worker.unconfirmed.push(Unconfirmed { total_seq_nr, out_seq_nr: seq_nr, message, reply_to });
    let out_key = String::from(out_key);
    ctx.ask(
      &ask_next_to,
      self.settings.internal_ask_timeout,
      move |reply_to| delivery::MessageWithConfirmation { message: copy, reply_to },
      move |confirmed| {
        WorkPullingProducerController(match confirmed {
          | Ok(seq_nr) => Command::Ack { out_key: out_key.clone(), seq_nr },
          | Err(_) => Command::AskTimeout { out_key: out_key.clone(), seq_nr },
        })
      },
    );
    self.ask_producer(next);
    Ok(())
  }

  fn ask_producer(&mut self, next: WorkPullingRequest) {
    if next == WorkPullingRequest::Ask {
      self.producer.tell(self.request_next.clone());
    }
    self.requested = next.is_open();
  }

  /// Stores a message for the worker that gets it afterwards
  /// (`WorkPullingProducerControllerImpl.scala:414-434, 445-459`).
  fn store_first(&mut self, ctx: &mut Context<'_, T>, out_key: String, job: Job<T>) {
    let Some(worker) = self.workers.get(&out_key) else {
      return;
    };
    let hand_over = match job.origin {
      | Origin::DurableQueue(hand_over) => Some(hand_over),
      | Origin::Producer | Origin::Stash => None,
    };
    let seq_nr = self.current_seq_nr;
    let storing = Storing {
      message: job.message,
      qualifier: worker.qualifier.clone(),
      out_key,
      reply_to: job.reply_to,
      hand_over,
      timestamp_millis: now_millis(),
    };
    self.store(ctx, seq_nr, storing.message_sent(seq_nr), DurableQueueAttempt::FIRST);
    self.storing.insert(seq_nr, storing);
    self.current_seq_nr = seq_nr.saturating_add(1);
  }

  /// Asks the durable queue to store `sent` (`WorkPullingProducerControllerImpl.scala:694-702`).
  fn store(
    &self,
    ctx: &mut Context<'_, T>,
    seq_nr: u64,
    sent: durable_producer_queue::MessageSent<T>,
    attempt: DurableQueueAttempt,
  ) {
    let Some(durable_queue) = &self.durable_queue else {
      return;
    };
    ctx.ask(
      durable_queue,
      self.settings.producer_controller_settings.durable_queue_request_timeout,
      move |reply_to| durable_producer_queue::Command::StoreMessageSent { sent, reply_to },
      move |stored: Result<durable_producer_queue::StoreMessageSentAck, _>| {
        WorkPullingProducerController(match stored {
          | Ok(_) => Command::StoreMessageSentCompleted { seq_nr },
          | Err(_) => Command::StoreMessageSentFailed { seq_nr, attempt },
        })
      },
    );
  }

  /// Sends a message that is stored, or stores it for another worker when the chosen one has left
  /// in the meantime (`WorkPullingProducerControllerImpl.scala:316-326, 470-490`).
  fn on_stored(&mut self, ctx: &mut Context<'_, T>, seq_nr: u64) -> Result<(), ActorError> {
    let Some(stored) = self.storing.remove(&seq_nr) else {
      return Err(DeliveryStateError::NoPreselectedWorker { seq_nr }.into());
    };
    if let Some(reply_to) = stored.reply_to {
      reply_to.tell(Done);
    }
    let was_hand_over = stored.hand_over.is_some();
    if let Some(HandOver { qualifier, seq_nr }) = stored.hand_over {
      self.store_confirmed(seq_nr, qualifier);
    }
    if self.workers.contains_key(&stored.out_key) {
      return self.deliver(ctx, &stored.out_key, seq_nr, stored.message, None, was_hand_over);
    }
    let hand_over = HandOver { qualifier: stored.qualifier, seq_nr };
    self.send_to_self(Job { message: stored.message, reply_to: None, origin: Origin::DurableQueue(hand_over) });
    Ok(())
  }

  /// Stores a message again that the durable queue did not acknowledge in time, until the attempts
  /// are used up (`WorkPullingProducerControllerImpl.scala:680-692`).
  fn on_store_failed(
    &self,
    ctx: &mut Context<'_, T>,
    seq_nr: u64,
    failed: DurableQueueAttempt,
  ) -> Result<(), ActorError> {
    let Some(storing) = self.storing.get(&seq_nr) else {
      return Err(DeliveryStateError::NoPreselectedWorker { seq_nr }.into());
    };
    let DurableQueueAttempt(attempt) = failed;
    let Some(next) = failed.retry(self.settings.producer_controller_settings.durable_queue_retry_attempts) else {
      let gave_up = format!("StoreMessageSentFailed seqNr [{seq_nr}] failed after [{attempt}] attempts, giving up.");
      ctx.log().error(&gave_up);
      return Err(TimeoutError::new(gave_up).into());
    };
    ctx.log().warn2("StoreMessageSent seqNr [{}] failed, attempt [{}], retrying.", seq_nr, attempt);
    self.store(ctx, seq_nr, storing.message_sent(seq_nr), next);
    Ok(())
  }

  /// Takes the confirmation of a worker, or returns false when it is gone. The producer gets its
  /// replies, and the durable queue the last confirmed sequence
  /// (`WorkPullingProducerControllerImpl.scala:492-527`).
  fn on_ack(&mut self, ctx: &Context<'_, T>, out_key: &str, confirmed: u64) -> bool {
    let Some(worker) = self.workers.get_mut(out_key) else {
      return false;
    };
    let mut last = None;
    worker.unconfirmed.retain(|sent| {
      let is_confirmed = WorkPullingWorker::is_confirmed(sent.out_seq_nr, confirmed);
      if is_confirmed {
        if let Some(reply_to) = &sent.reply_to {
          reply_to.tell(Done);
        }
        last = Some(sent.total_seq_nr);
      }
      !is_confirmed
    });
    if let Some(seq_nr) = last {
      ctx.log().trace2("Received Ack seqNr [{}] from worker [{}].", confirmed, &worker.qualifier);
      let qualifier = worker.qualifier.clone();
      self.store_confirmed(seq_nr, qualifier);
    }
    true
  }

  /// Can be written behind, because messages are delivered at least once.
  fn store_confirmed(&self, seq_nr: u64, confirmation_qualifier: String) {
    if let Some(durable_queue) = &self.durable_queue {
      durable_queue.tell(durable_producer_queue::Command::StoreMessageConfirmed {
        seq_nr,
        confirmation_qualifier,
        timestamp_millis: now_millis(),
      });
    }
  }

  /// A worker has demand (`WorkPullingProducerControllerImpl.scala:529-566`).
  fn on_worker_request_next(
    &mut self,
    ctx: &mut Context<'_, T>,
    next: delivery::RequestNext<T>,
  ) -> Result<Behavior<WorkPullingProducerController<T>>, ActorError> {
    if !self.on_ack(ctx, &next.producer_id, next.confirmed_seq_nr) {
      // The worker is gone.
      return Ok(Behaviors::unhandled());
    }
    if let Some(worker) = self.workers.get_mut(&next.producer_id) {
      worker.seq_nr = next.current_seq_nr;
      worker.ask_next_to = Some(next.ask_next_to);
    }
    if self.stash.is_empty() {
      self.ask_producer(WorkPullingRequest::after_demand(self.requested));
    } else {
      ctx.log().debug2("Unstash [{}] after RequestNext from worker [{}]", self.stash.len(), &next.producer_id);
      self.unstash_all(ctx)?;
    }
    Ok(Behaviors::same())
  }

  /// Compares the listing of the receptionist with the known workers
  /// (`WorkPullingProducerControllerImpl.scala:568-614`).
  fn on_current_workers(&mut self, ctx: &mut Context<'_, T>, current: &[ActorRef<ConsumerController<T>>]) {
    let added: Vec<_> = current
      .iter()
      .filter(|consumer| !self.workers.values().any(|worker| worker.consumer_controller == **consumer))
      .cloned()
      .collect();
    let gone = self.workers.extract_if(.., |_, worker| !current.contains(&worker.consumer_controller));
    let removed: DropOneByOne<Vec<_>> = DropOneByOne(gone.collect());
    for consumer in added {
      self.add_worker(ctx, consumer);
    }
    for (out_key, worker) in removed {
      self.remove_worker(ctx, &out_key, worker);
    }
  }

  fn add_worker(&mut self, ctx: &mut Context<'_, T>, consumer: ActorRef<ConsumerController<T>>) {
    let uuid = random_uuid();
    let out_key = format!("{}-{uuid}", self.producer_id);
    ctx.log().debug_n("Registered worker [{}], with producerId [{}].", &[&consumer.path(), &out_key]);
    let controller = ProducerController::with_settings(out_key.clone(), self.settings.producer_controller_settings);
    let producer_controller = ctx.spawn_with_props(controller, &uuid, Props::empty().with_dispatcher_same_as_parent());
    producer_controller.tell(ProducerController::start(self.worker_request_next.clone()));
    producer_controller.tell(ProducerController::register_consumer(consumer.clone()));
    self.workers.insert(
      out_key,
      Worker {
        producer_controller,
        consumer_controller: consumer,
        qualifier: uuid,
        seq_nr: 0,
        unconfirmed: DropOneByOne::default(),
        ask_next_to: None,
      },
    );
  }

  /// What the worker has not confirmed goes to the other workers. It takes the way through the
  /// mailbox, because the order of the messages does not matter.
  fn remove_worker(&self, ctx: &mut Context<'_, T>, out_key: &str, worker: Worker<T>) {
    ctx
      .log()
      .debug_n("Deregistered worker [{}], with producerId [{}].", &[&worker.consumer_controller.path(), &out_key]);
    ctx.stop(&worker.producer_controller);
    if let [first, .., last] | [first @ last] = worker.unconfirmed.as_slice() {
      ctx.log().debug_n(
        "Resending unconfirmed from deregistered worker with producerId [{}], from seqNr [{}] to [{}].",
        &[&out_key, &first.out_seq_nr, &last.out_seq_nr],
      );
    }
    for sent in worker.unconfirmed {
      let job = if self.durable_queue.is_some() {
        let hand_over = HandOver { qualifier: worker.qualifier.clone(), seq_nr: sent.total_seq_nr };
        Job { message: sent.message, reply_to: None, origin: Origin::DurableQueue(hand_over) }
      } else {
        Job { message: sent.message, reply_to: sent.reply_to, origin: Origin::Stash }
      };
      self.send_to_self(job);
    }
  }

  fn send_to_self(&self, job: Job<T>) {
    self.self_ref.tell(WorkPullingProducerController(Command::Job(job)));
  }
}

/// Draws a version 4 UUID, as `UUID.randomUUID` does (`WorkPullingProducerControllerImpl.scala:574`).
fn random_uuid() -> String {
  let host = execution_host();
  let high = (host.random_u64() & !0xF000) | 0x4000;
  let low = (host.random_u64() & !(0b11 << 62)) | (0b10 << 62);
  format!(
    "{:08x}-{:04x}-{:04x}-{:04x}-{:012x}",
    high >> 32,
    (high >> 16) & 0xFFFF,
    high & 0xFFFF,
    low >> 48,
    low & 0xFFFF_FFFF_FFFF
  )
}

/// `System.currentTimeMillis`, or 0 on a host without a wall clock.
fn now_millis() -> i64 {
  execution_host().wall_clock_millis().unwrap_or_default()
}
