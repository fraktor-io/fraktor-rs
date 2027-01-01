// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Messages that panic as a queue lets go of them (#4089).
//!
//! Not a port of a Pekko case: Pekko leaves the messages to the garbage collector, which fails nobody.

use alloc::{boxed::Box, vec::Vec};
use core::{
  num::NonZeroUsize,
  sync::atomic::{AtomicUsize, Ordering},
  time::Duration,
};

use fraktor_actor_domain::actor::Address;

use crate::kernel::{
  actor::{
    actor_path::{ActorPath, RootActorPath},
    actor_ref::next_actor_ref,
    dispatch_settings::CapacityLimit,
  },
  dispatch::{
    calling_thread::CallingThreadQueue,
    mailbox::{Mailbox, MailboxCell, MailboxRun, Next},
    message_queue::{
      BlockingBoundedQueue, BoundedControlAwareQueue, BoundedQueue, ControlAwareQueue, LoggerQueue, MessageQueue,
      SingleConsumerQueue, UnboundedQueue,
    },
    RunLimits, SystemMessage, Throughput,
  },
  executor::FunctionBoundary,
  message::{Envelope, Message},
  sync::{Arc, SpinLockFactory},
  tests::{in_a_child_process, Bomb, Bombs},
};

use super::calling_thread::{ManualExecutor, ManualTask};

struct Control(#[expect(dead_code, reason = "only its drop matters")] Bomb);

fn is_control(message: &Message) -> bool {
  message.downcast_ref::<Control>().is_some()
}

fn envelope(message: Message) -> Envelope {
  let root = RootActorPath::new(Address::new("fraktor", "queue-drop-test"));
  Envelope::without_recipient(
    message,
    next_actor_ref(ActorPath::from_root(root), Arc::new(FunctionBoundary::ignoring())),
  )
}

/// `queue` with two control messages and two others.
fn filled<Q: MessageQueue>(queue: Q, bombs: &Bombs) -> Q {
  for _ in 0..2 {
    assert!(queue.enqueue(envelope(Message::new(bombs.bomb()))).is_ok(), "there is room");
    assert!(queue.enqueue(envelope(Message::new(Control(bombs.bomb())))).is_ok(), "there is room");
  }
  queue
}

#[test]
fn a_bounded_queue() {
  in_a_child_process(module_path!(), "a_bounded_queue", |bombs| {
    bombs.go_with(4, || filled(BoundedQueue::new(4, &SpinLockFactory), bombs));
  });
}

#[test]
fn a_blocking_bounded_queue() {
  in_a_child_process(module_path!(), "a_blocking_bounded_queue", |bombs| {
    bombs.go_with(4, || filled(BlockingBoundedQueue::new(4, Duration::ZERO, &SpinLockFactory), bombs));
  });
}

#[test]
fn a_control_aware_queue() {
  in_a_child_process(module_path!(), "a_control_aware_queue", |bombs| {
    bombs.go_with(4, || filled(ControlAwareQueue::new(is_control, &SpinLockFactory), bombs));
  });
}

#[test]
fn a_control_aware_queue_with_its_function() {
  in_a_child_process(module_path!(), "a_control_aware_queue_with_its_function", |bombs| {
    bombs.go_with(5, || {
      let held = bombs.bomb();
      let is_control = move |message: &Message| {
        held.touch();
        is_control(message)
      };
      filled(ControlAwareQueue::new(is_control, &SpinLockFactory), bombs)
    });
  });
}

#[test]
fn a_bounded_control_aware_queue() {
  in_a_child_process(module_path!(), "a_bounded_control_aware_queue", |bombs| {
    bombs.go_with(4, || filled(BoundedControlAwareQueue::new(4, is_control, &SpinLockFactory), bombs));
  });
}

#[test]
fn a_bounded_control_aware_queue_with_its_function() {
  in_a_child_process(module_path!(), "a_bounded_control_aware_queue_with_its_function", |bombs| {
    bombs.go_with(5, || {
      let held = bombs.bomb();
      let is_control = move |message: &Message| {
        held.touch();
        is_control(message)
      };
      filled(BoundedControlAwareQueue::new(4, is_control, &SpinLockFactory), bombs)
    });
  });
}

#[test]
fn a_logger_queue() {
  in_a_child_process(module_path!(), "a_logger_queue", |bombs| {
    bombs.go_with(4, || filled(LoggerQueue::new(&SpinLockFactory), bombs));
  });
}

#[test]
fn a_single_consumer_queue_with_a_bound() {
  in_a_child_process(module_path!(), "a_single_consumer_queue_with_a_bound", |bombs| {
    let bound = CapacityLimit::Limited(NonZeroUsize::new(4).expect("not zero"));
    bombs.go_with(4, || filled(SingleConsumerQueue::new(bound, &SpinLockFactory), bombs));
  });
}

#[test]
fn an_unbounded_queue_whose_consumer_holds_the_messages() {
  in_a_child_process(module_path!(), "an_unbounded_queue_whose_consumer_holds_the_messages", |bombs| {
    bombs.go_with(4, || {
      let queue = filled(UnboundedQueue::new(&SpinLockFactory), bombs);
      assert_eq!(queue.number_of_messages(), 4, "counting moves the messages to the consumer");
      queue
    });
  });
}

#[test]
fn an_unbounded_queue_whose_consumer_has_not_looked() {
  in_a_child_process(module_path!(), "an_unbounded_queue_whose_consumer_has_not_looked", |bombs| {
    bombs.go_with(4, || filled(UnboundedQueue::new(&SpinLockFactory), bombs));
  });
}

/// A full queue of context 0, for which two messages of context 1 wait since a gather.
fn overflowing(bombs: &Bombs) -> CallingThreadQueue {
  let context = Arc::new(AtomicUsize::new(0));
  let calling = Arc::clone(&context);
  let queue = CallingThreadQueue::with_initial(
    Arc::new(BoundedQueue::new(0, &SpinLockFactory)),
    Box::new(|| Arc::new(UnboundedQueue::new(&SpinLockFactory))),
    Arc::new(move || calling.load(Ordering::SeqCst)),
    Box::new(|_| Some(true)),
    &SpinLockFactory,
  );
  context.store(1, Ordering::SeqCst);
  let queue = filled(queue, bombs);
  context.store(0, Ordering::SeqCst);
  queue.gather_other_threads();
  assert_eq!(queue.number_of_messages(), 4);
  assert!(queue.has_own_messages(), "the messages wait for context 0");
  queue
}

#[test]
fn a_calling_thread_queue_with_overflow() {
  in_a_child_process(module_path!(), "a_calling_thread_queue_with_overflow", |bombs| {
    bombs.go_with(4, || overflowing(bombs));
  });
}

struct Cell(#[expect(dead_code, reason = "only its drop matters")] Bomb);

impl MailboxCell for Cell {
  type Env<'a> = ();

  fn invoke(&mut self, _env: &mut (), _mailbox: &Mailbox<Self>, _envelope: Envelope) -> Next {
    Next::Continue
  }

  fn system_invoke(&mut self, _env: &mut (), _mailbox: &Mailbox<Self>, _message: SystemMessage) {}
}

/// Work driven by hand that holds the last reference to two mailboxes, each with its cell.
fn waiting_runs(bombs: &Bombs) -> Arc<ManualExecutor<Cell>> {
  let manual = Arc::new(ManualExecutor::new(0, None, &SpinLockFactory));
  for _ in 0..2 {
    let mailbox = Mailbox::for_actor(
      Arc::new(UnboundedQueue::new(&SpinLockFactory)),
      RunLimits::new(Throughput::new(1)),
      Arc::downgrade(&manual),
      Mailbox::<Cell>::recording_refused_route(),
    );
    mailbox.install_cell(Cell(bombs.bomb()));
    assert!(manual.submit(ManualTask::Run(MailboxRun::new(Arc::new(mailbox)))).is_none());
  }
  manual
}

#[test]
fn a_list_of_work_driven_by_hand() {
  in_a_child_process(module_path!(), "a_list_of_work_driven_by_hand", |bombs| {
    bombs.go_with(2, || waiting_runs(bombs));
    bombs.go_with(2, || waiting_runs(bombs).close());
  });
}

#[test]
fn a_drain_hands_the_messages_over_in_order() {
  let queues: [Box<dyn MessageQueue>; 6] = [
    Box::new(BoundedQueue::new(4, &SpinLockFactory)),
    Box::new(BlockingBoundedQueue::new(4, Duration::ZERO, &SpinLockFactory)),
    Box::new(ControlAwareQueue::new(|_| false, &SpinLockFactory)),
    Box::new(BoundedControlAwareQueue::new(4, |_| false, &SpinLockFactory)),
    Box::new(LoggerQueue::new(&SpinLockFactory)),
    Box::new(UnboundedQueue::new(&SpinLockFactory)),
  ];
  for queue in queues {
    (0..4_u32).for_each(|id| assert!(queue.enqueue(envelope(Message::new(id))).is_ok()));
    let ids: Vec<_> = queue.drain().iter().filter_map(|held| held.message().downcast_ref::<u32>().copied()).collect();
    assert_eq!(ids, [0, 1, 2, 3]);
    assert!(!queue.has_messages());
  }
}
