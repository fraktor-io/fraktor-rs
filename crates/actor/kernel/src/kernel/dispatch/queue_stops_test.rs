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

//! What the replays of a mailbox share: threads that stop where their mailbox
//! calls its queue, and a queue that sends a system message to its own mailbox
//! from there, as a queue of the user may (#2528).

use alloc::format;
use alloc::string::String;
use alloc::vec::Vec;
use core::cell::RefCell;
use core::result;
use core::sync::atomic::{AtomicBool, Ordering};
use core::time::Duration;
use std::io;
use std::sync::mpsc::{self, RecvTimeoutError};
use std::sync::{Mutex, OnceLock};
use std::thread::{self, JoinHandle};
use std::thread_local;

use quint_connect::Result;

use super::{Keeper, Mailbox};
use crate::kernel::dispatch::message_queue::{ClassifiedEnvelope, MessageQueue};
use crate::kernel::dispatch::SystemMessage;
use crate::kernel::message::Envelope;
use crate::kernel::sync::{Arc, Weak};
use crate::kernel::tests::dilated;

pub(super) fn mismatch(what: String) -> io::Error {
  io::Error::other(what)
}

/// Where a thread of a replay stops.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum At {
  /// Inside `classify`.
  Classify,
  /// Inside the queue, which does not hold the message yet.
  Put,
  /// Inside the queue, which holds the message.
  HasPut,
  /// Inside the log handler that gets the report of a failed send.
  Report,
  /// Inside `drain`, before the queue gives anything away.
  Drain,
  /// Inside `drain`, after the queue emptied itself and before returning.
  HasDrained,
}

struct Stops {
  at: &'static [At],
  reached: mpsc::Sender<At>,
  go_on: mpsc::Receiver<()>,
}

thread_local! {
  static STOPS: RefCell<Option<Stops>> = const { RefCell::new(None) };
}

/// Stops the calling thread until its replay lets it go on, or is gone.
/// Returns whether this is a thread that stops there.
pub(super) fn stop(at: At) -> bool {
  STOPS.with_borrow(|stops| {
    let Some(stops) = stops.as_ref().filter(|stops| stops.at.contains(&at)) else { return false };
    match stops.reached.send(at) {
      | Ok(()) | Err(_) => {},
    }
    match stops.go_on.recv() {
      | Ok(()) | Err(_) => {},
    }
    true
  })
}

/// A thread that works on the mailbox and stops on its way.
pub(super) struct Stopping<T> {
  reached: mpsc::Receiver<At>,
  go_on: Option<mpsc::Sender<()>>,
  thread: Option<JoinHandle<T>>,
}

impl<T> Drop for Stopping<T> {
  fn drop(&mut self) {
    drop(self.go_on.take());
    if let Some(thread) = self.thread.take() {
      drop(thread.join());
    }
  }
}

impl<T: Send + 'static> Stopping<T> {
  pub(super) fn start(at: &'static [At], work: impl FnOnce() -> T + Send + 'static) -> Self {
    let (reached_tx, reached) = mpsc::channel();
    let (go_on, go_on_rx) = mpsc::channel();
    let thread = thread::spawn(move || {
      STOPS.set(Some(Stops { at, reached: reached_tx, go_on: go_on_rx }));
      let done = work();
      drop(STOPS.take());
      done
    });
    Self { reached, go_on: Some(go_on), thread: Some(thread) }
  }

  /// Waits for the next stop of the thread, or `None` once it has done its work.
  pub(super) fn next_stop(&self) -> Result<Option<At>> {
    match self.reached.recv_timeout(dilated(Duration::from_secs(5))) {
      | Ok(at) => Ok(Some(at)),
      | Err(RecvTimeoutError::Disconnected) => Ok(None),
      | Err(RecvTimeoutError::Timeout) => Err(mismatch("the thread neither stops nor ends".into()).into()),
    }
  }

  /// Lets the thread go on to its next stop.
  pub(super) fn goes_on(&self) -> Result<Option<At>> {
    self.resume()?;
    self.next_stop()
  }

  /// Returns whether the thread has done its work, without waiting for it.
  pub(super) fn has_ended(&self) -> bool {
    self.thread.as_ref().is_none_or(JoinHandle::is_finished)
  }

  /// Lets the thread continue without waiting for its next stop or exit.
  pub(super) fn resume(&self) -> Result {
    self.go_on.as_ref().ok_or_else(|| mismatch("the thread has already ended".into()))?.send(())?;
    Ok(())
  }

  /// Lets the thread go on from `at` to its end, and returns what it did.
  pub(super) fn ends_from(self, at: At) -> Result<T> {
    match self.next_stop()? {
      | Some(stopped) if stopped == at => {},
      | other => return Err(mismatch(format!("the thread is at {other:?}, not at {at:?}")).into()),
    }
    match self.goes_on()? {
      | None => self.ends(),
      | Some(other) => Err(mismatch(format!("the thread stops once more, at {other:?}")).into()),
    }
  }

  /// Returns what the thread did, once it has no stop left.
  pub(super) fn ends(mut self) -> Result<T> {
    drop(self.go_on.take());
    self
      .thread
      .take()
      .ok_or_else(|| mismatch("the thread was already joined".into()))?
      .join()
      .map_err(|_| mismatch("the thread panicked".into()).into())
  }
}

/// What the mailbox said to the last system message of its own queue.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) enum Answer {
  #[default]
  NotAsked,
  Taken,
  TurnedAway,
  /// The mailbox never answers: only a broken model says so.
  Never,
}

impl Answer {
  pub(super) fn of_the_model(answer: i64) -> Self {
    match answer {
      | 0 => Self::NotAsked,
      | 1 => Self::Taken,
      | 2 => Self::TurnedAway,
      | 3 => Self::Never,
      | other => panic!("unexpected answer {other} of the mailbox"),
    }
  }
}

/// Closes `mailbox`, and ends its balancing team when it has one, as the end
/// of the system does. Returns what the queue still held.
pub(super) fn close_for_good(mailbox: &Mailbox<Keeper>) -> Vec<Envelope> {
  let mut drained: Vec<_> = mailbox.close().messages.into_iter().collect();
  drained.extend(mailbox.team.iter().flat_map(|team| team.end()));
  drained
}

/// The way of a queue back to its own mailbox.
#[derive(Default)]
pub(super) struct WayBack {
  mailbox: OnceLock<Weak<Mailbox<Keeper>>>,
  answer: Mutex<Answer>,
  closes_inside: AtomicBool,
  drained_inside: Mutex<Option<Vec<Envelope>>>,
}

impl WayBack {
  pub(super) fn lead_to(&self, mailbox: &Arc<Mailbox<Keeper>>) {
    assert!(self.mailbox.set(Arc::downgrade(mailbox)).is_ok(), "a queue has one mailbox");
  }

  pub(super) fn answer(&self) -> Answer {
    *self.answer.lock().unwrap()
  }

  /// Lets the thread that `sending` holds inside the queue close the mailbox
  /// there, as a queue that stops its own actor on a calling-thread dispatcher
  /// does. Returns what the close drained, once that thread stops at `at` again.
  ///
  /// A close that waited for the senders inside the queue would wait for its
  /// own thread, and the stop would never come.
  pub(super) fn close_inside<T: Send + 'static>(&self, sending: &Stopping<T>, at: At) -> Result<Vec<Envelope>> {
    self.closes_inside.store(true, Ordering::SeqCst);
    if sending.goes_on()? != Some(at) {
      return Err(mismatch(format!("the sender did not come back to {at:?} from its own close")).into());
    }
    let drained = self.drained_inside.lock().unwrap().take();
    drained.ok_or_else(|| mismatch("the sender closed nothing".into()).into())
  }

  /// Stops a thread of a replay inside the queue, and then sends a system
  /// message to the queue's own mailbox. An open mailbox takes it; it is
  /// taken off again, so that the run has only normal messages to look at.
  ///
  /// The mailbox holds no lock around any call into its queue (#2439), so
  /// probing the cell slot and sending a system message always returns.
  /// Returns whether this thread stopped at `at`.
  pub(super) fn call_back(&self, at: At) -> bool {
    if !stop(at) {
      return false;
    }
    let mailbox = self.mailbox.get().and_then(Weak::upgrade).expect("the mailbox of the queue");
    while self.closes_inside.swap(false, Ordering::SeqCst) {
      let drained = Self::without_stops(|| close_for_good(&mailbox));
      *self.drained_inside.lock().unwrap() = Some(drained);
      stop(at);
    }
    let stops = STOPS.take();
    let _ = mailbox.has_cell();
    let answer = match mailbox.system_enqueue(SystemMessage::Suspend) {
      | Ok(()) => {
        drop(mailbox.system.take());
        Answer::Taken
      },
      | Err(_) => Answer::TurnedAway,
    };
    STOPS.set(stops);
    *self.answer.lock().unwrap() = answer;
    true
  }

  /// Runs `body` with this thread's `STOPS` paused so re-entrant sends do not
  /// trigger outer queue stops.
  pub(super) fn without_stops<R>(body: impl FnOnce() -> R) -> R {
    let stops = STOPS.take();
    let result = body();
    STOPS.set(stops);
    result
  }
}

/// `queue`, which calls its mailbox back from every call that puts a message
/// on it and from its drain, on a thread that stops there. It notes a sender
/// that asks it for room.
pub(super) struct CallingQueue {
  pub(super) queue: Arc<dyn MessageQueue>,
  pub(super) way_back: Arc<WayBack>,
  pub(super) asked_for_room: AtomicBool,
}

impl CallingQueue {
  pub(super) fn new(queue: Arc<dyn MessageQueue>) -> Self {
    Self { queue, way_back: Arc::default(), asked_for_room: AtomicBool::new(false) }
  }

  fn put<R>(&self, put: impl FnOnce() -> R) -> R {
    self.way_back.call_back(At::Put);
    let outcome = put();
    stop(At::HasPut);
    outcome
  }
}

impl MessageQueue for CallingQueue {
  fn classify(&self, envelope: Envelope) -> ClassifiedEnvelope {
    self.queue.classify(envelope)
  }

  fn enqueue_classified(&self, envelope: ClassifiedEnvelope) -> result::Result<(), Envelope> {
    self.put(|| self.queue.enqueue_classified(envelope))
  }

  fn enqueue_first(&self, envelopes: Vec<Envelope>) -> result::Result<(), Vec<Envelope>> {
    self.put(|| self.queue.enqueue_first(envelopes))
  }

  fn wait_for_room(&self, spent: &mut Duration) -> bool {
    self.asked_for_room.store(true, Ordering::Relaxed);
    self.queue.wait_for_room(spent)
  }

  fn wake_waiting_senders(&self) {
    self.queue.wake_waiting_senders();
  }

  fn dequeue(&self) -> Option<Envelope> {
    self.queue.dequeue()
  }

  fn has_messages(&self) -> bool {
    self.queue.has_messages()
  }

  fn number_of_messages(&self) -> usize {
    self.queue.number_of_messages()
  }

  fn drain(&self) -> Vec<Envelope> {
    self.way_back.call_back(At::Drain);
    let drained = self.queue.drain();
    stop(At::HasDrained);
    drained
  }

  fn closes_on_drain(&self) -> bool {
    self.queue.closes_on_drain()
  }
}
