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

//! The state a test and the state machine it drives hold between them.

use alloc::string::String;
use alloc::vec::Vec;
use core::any::Any;
use core::mem;
use core::time::Duration;

use portable_atomic::AtomicBool;

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::WeakActorSystem;
use crate::kernel::actor::fsm::FsmStopReason;
use crate::kernel::actor::test_support::fsm::FsmControl;
use crate::kernel::actor::test_support::fsm::FsmStateTimerRecord;
use crate::kernel::actor::test_support::fsm::FsmSyncProbe;
use crate::kernel::actor::test_support::fsm::FsmTimerRecord;
use crate::kernel::actor::test_support::fsm::SyncSetState;
use crate::kernel::actor::test_support::fsm::SyncSetStateReply;
use crate::kernel::message::Message;
use crate::kernel::sync::{Arc, LockCell, SpinLockFactory};
use fraktor_actor_port::sync::LockFactory;

#[cfg(test)]
#[path = "handle_test.rs"]
mod tests;

/// How a snapshot copies the machine's data, set up by the machine when
/// it attaches: the snapshot is the port's replacement for the reference
/// Pekko's `stateData` hands out, so it holds a copy, and the copy is
/// made through this when the machine writes its state.
///
/// The copy is shared behind its type, so a reader takes it out of the
/// handle's lock and copies it again with the lock released: the data's
/// own `Clone` may read the same handle.
pub type FsmDataCloner<D> = Arc<dyn Fn(&D) -> Arc<dyn Any + Send + Sync> + Send + Sync>;

/// The state name and data a snapshot holds. A reader copies the shared
/// pointers under the handle's lock and the values themselves only after
/// releasing it, so the state's and the data's own `Clone` run outside
/// the lock.
type FsmSnapshot<S> = (Arc<S>, Arc<dyn Any + Send + Sync>);

struct FsmShared<S, D> {
  snapshot: Option<FsmSnapshot<S>>,
  /// Set by `clear_snapshot` when the instance stops, cleared when a new
  /// instance attaches. The snapshot is kept meanwhile and reads as
  /// empty only once the actor's mailbox has closed.
  snapshot_released: bool,
  data_cloner: Option<FsmDataCloner<D>>,
  timers: Vec<(String, FsmTimerRecord)>,
  state_timer: Option<FsmStateTimerRecord>,
  state_timer_active: bool,
  processed_sequence: u64,
  next_sequence: u64,
  generation: u64,
  actor_ref: Option<ActorRef>,
  started: bool,
  state_names: Arc<Vec<S>>,
}

/// The handle a test and a state machine hold between them.
///
/// The machine writes its current state name and data here when it is
/// attached and after every move it makes, mirrors the timers it holds,
/// and reports the control messages it has processed; the test reads the
/// same values back, which is the grip `TestFSMRef` has on the machine
/// in place of the actor itself. One handle serves one machine for its
/// whole life: when the machine restarts, the fresh instance attaches to
/// the same handle again, so the sequence numbers and the generation
/// counter run on across the restart while the snapshot and the timer
/// records start over.
///
/// Mirrors the state `org.apache.pekko.testkit.TestFSMRef` reads from the
/// actor it wraps.
pub struct FsmHandle<S, D> {
  shared: Arc<LockCell<FsmShared<S, D>>>,
}

impl<S, D> Clone for FsmHandle<S, D> {
  fn clone(&self) -> Self {
    Self { shared: self.shared.clone() }
  }
}

impl<S, D> Default for FsmHandle<S, D> {
  fn default() -> Self {
    Self::new()
  }
}

impl<S, D> FsmShared<S, D> {
  /// Returns the snapshot a reader sees: none once the instance has
  /// stopped and the actor's mailbox has closed.
  fn readable_snapshot(&self) -> Option<&FsmSnapshot<S>> {
    let stopped = self.snapshot_released && self.actor_ref.as_ref().is_none_or(ActorRef::is_mailbox_closed);
    if stopped {
      return None;
    }
    self.snapshot.as_ref()
  }
}

impl<S, D> FsmHandle<S, D> {
  /// Creates an empty handle: no snapshot, no timers, no actor yet.
  pub fn new() -> Self {
    Self {
      shared: Arc::new(LockCell::new(
        SpinLockFactory.new_lock(),
        "FsmHandle::shared",
        FsmShared {
          snapshot: None,
          snapshot_released: false,
          data_cloner: None,
          timers: Vec::new(),
          state_timer: None,
          state_timer_active: false,
          processed_sequence: 0,
          next_sequence: 0,
          generation: 0,
          actor_ref: None,
          started: false,
          state_names: Arc::new(Vec::new()),
        },
      )),
    }
  }

  /// Returns the state name of the snapshot, or `None` before the
  /// machine has written one and once it has stopped for good.
  pub fn state_name(&self) -> Option<S>
  where
    S: Clone,
  {
    let state = self.shared.with(|shared| shared.readable_snapshot().map(|(state, _)| Arc::clone(state)));
    state.map(|state| S::clone(&state))
  }

  /// Returns a copy of the state data of the snapshot, or `None` before
  /// the machine has written one and once it has stopped for good.
  pub fn state_data(&self) -> Option<D>
  where
    D: Clone + 'static,
  {
    let data = self.shared.with(|shared| shared.readable_snapshot().map(|(_, data)| Arc::clone(data)));
    data.and_then(|data| data.downcast_ref::<D>().cloned())
  }

  /// Returns whether a timer of `name` stands in the machine's table.
  pub fn is_timer_active(&self, name: &str) -> bool {
    self.shared.with(|shared| shared.timers.iter().any(|(used, _)| used == name))
  }

  /// Returns whether the state timer reads as active. As in Pekko, the
  /// state timer still reads as active after it has fired, until the
  /// next ordinary message the machine receives cancels it.
  pub fn is_state_timer_active(&self) -> bool {
    self.shared.with(|shared| shared.state_timer_active)
  }

  /// Returns the timer records the firing side works from.
  pub fn timer_records(&self) -> Vec<(String, FsmTimerRecord)> {
    self.shared.with(|shared| shared.timers.clone())
  }

  /// Returns the record of the armed state timer, if one is armed.
  pub fn state_timer_record(&self) -> Option<FsmStateTimerRecord> {
    self.shared.with(|shared| shared.state_timer)
  }

  /// Returns the highest sequence number among the control messages the
  /// machine has processed.
  pub fn processed_sequence(&self) -> u64 {
    self.shared.with(|shared| shared.processed_sequence)
  }

  /// Hands out the next sequence number for a control message.
  pub fn allocate_sequence(&self) -> u64 {
    self.shared.with(|shared| {
      shared.next_sequence += 1;
      shared.next_sequence
    })
  }

  /// Sends the numbered control message that does nothing and returns
  /// its number. Once [`processed_sequence`](Self::processed_sequence)
  /// reaches the returned number, the machine has processed everything
  /// sent before the sentinel as well, because its mailbox is in order.
  ///
  /// If the mailbox is suspended and retains an instance, the number
  /// already reached is returned. The caller can act on the retained
  /// instance without driving the supervisor or waiting for children.
  pub fn send_sentinel(&self) -> u64
  where
    S: Send + Sync + 'static,
    D: Send + 'static,
  {
    let actor = self.actor_ref();
    if actor
      .as_ref()
      .and_then(ActorRef::mailbox_endpoint)
      .is_some_and(|mailbox| mailbox.is_suspended() && mailbox.cell_is_created() == Some(true))
    {
      return self.processed_sequence();
    }
    let sequence = self.allocate_sequence();
    if let Some(actor) = actor {
      actor.tell(FsmControl::<S, D>::Sentinel { sequence }, actor.no_sender());
    }
    sequence
  }

  /// Records that an instance of the machine has finished its
  /// `pre_start`. The mark stays across restarts.
  pub fn mark_started(&self) {
    self.shared.with(|shared| shared.started = true);
  }

  /// Returns whether an instance of the machine has finished its
  /// `pre_start`. A machine starts in its own run, after the request that
  /// created it has returned, so
  /// `TestFsmRef` runs the dispatcher until this holds or the machine has
  /// stopped.
  pub fn has_started(&self) -> bool {
    self.shared.with(|shared| shared.started)
  }

  /// Records the reference of the machine this handle is attached to,
  /// which the sentinel is sent to.
  pub fn set_actor_ref(&self, actor_ref: ActorRef) {
    let replaced = self.shared.with(|shared| shared.actor_ref.replace(actor_ref));
    drop(replaced);
  }

  /// Returns the reference of the machine this handle is attached to.
  pub fn actor_ref(&self) -> Option<ActorRef> {
    self.shared.with(|shared| shared.actor_ref.clone())
  }

  /// Hands out the next generation. One counter serves the named timers
  /// and the machine's own generation, so a generation is never reused:
  /// a mark struck for an older timer or an older arming of the state
  /// timer can never match again, across restarts included.
  pub fn next_generation(&self) -> u64 {
    self.shared.with(|shared| {
      shared.generation += 1;
      shared.generation
    })
  }

  /// Returns the current generation.
  pub fn generation(&self) -> u64 {
    self.shared.with(|shared| shared.generation)
  }

  /// Starts the handle over for a new instance of the machine: the
  /// snapshot becomes the instance's starting state, the timer records
  /// and the state timer are emptied, and the sequence numbers and the
  /// generation counter run on. The machine calls this when it attaches,
  /// with the way to copy its data.
  pub fn install(&self, snapshot: Option<(&S, &D)>, data_cloner: FsmDataCloner<D>)
  where
    S: Clone,
  {
    let snapshot = snapshot.map(|(state, data)| (Arc::new(state.clone()), data_cloner(data)));
    let replaced = self.shared.with(|shared| {
      shared.snapshot_released = false;
      shared.state_timer = None;
      shared.state_timer_active = false;
      (
        mem::replace(&mut shared.snapshot, snapshot),
        shared.data_cloner.replace(data_cloner),
        mem::take(&mut shared.timers),
      )
    });
    drop(replaced);
  }

  /// Writes the machine's current state into the snapshot. The copies
  /// are made before the lock is taken; the machine is the only writer,
  /// so nothing is written between taking its cloner and storing them.
  pub fn write_snapshot(&self, state: &S, data: &D)
  where
    S: Clone,
  {
    let cloner = self.shared.with(|shared| shared.data_cloner.clone());
    let Some(cloner) = cloner else {
      return;
    };
    let snapshot = (Arc::new(state.clone()), cloner(data));
    let replaced = self.shared.with(|shared| shared.snapshot.replace(snapshot));
    drop(replaced);
  }

  /// Empties the snapshot only, as a stop does: the timer records
  /// follow `terminate` (the named records it cancels are dropped
  /// there, and the state timer's record is left as it stands), and
  /// the sequence numbers and the generation counter run on.
  ///
  /// The machine calls this from `post_stop`, which also runs in a
  /// restart's `pre_restart`. Pekko keeps the instance in the actor
  /// field until `finishTerminate` clears it or `finishRecreate` replaces
  /// it, and `underlyingActor` returns it meanwhile, so the snapshot is
  /// kept and reads as empty only once the actor's mailbox has closed;
  /// the next instance's [`install`](Self::install) replaces it.
  pub fn clear_snapshot(&self) {
    self.shared.with(|shared| shared.snapshot_released = true);
  }

  /// Records the names of the states that have a state function, as
  /// the machine reports them when it attaches: a caller that drives
  /// the machine from outside reads them to tell whether a move it
  /// asks for can take place at all.
  pub fn set_state_names(&self, names: Vec<S>) {
    let replaced = self.shared.with(|shared| mem::replace(&mut shared.state_names, Arc::new(names)));
    drop(replaced);
  }

  /// Returns whether `state` is one of the states that have a state
  /// function, as recorded by [`set_state_names`](Self::set_state_names).
  pub fn has_state_function(&self, state: &S) -> bool
  where
    S: PartialEq,
  {
    let names = self.shared.with(|shared| Arc::clone(&shared.state_names));
    names.iter().any(|name| name == state)
  }

  /// Records a named timer the machine started, replacing the record of
  /// the same name.
  pub fn set_timer_record(&self, name: &str, record: FsmTimerRecord) {
    self.shared.with(|shared| {
      shared.timers.retain(|(used, _)| used != name);
      shared.timers.push((name.into(), record));
    })
  }

  /// Drops the record of a named timer.
  pub fn remove_timer_record(&self, name: &str) {
    self.shared.with(|shared| shared.timers.retain(|(used, _)| used != name));
  }

  /// Records the state timer the machine armed, or clears the record,
  /// and sets whether the state timer reads as active.
  pub fn set_state_timer(&self, record: Option<FsmStateTimerRecord>, active: bool) {
    self.shared.with(|shared| {
      shared.state_timer = record;
      shared.state_timer_active = active;
    })
  }

  /// Moves the machine synchronously, as `TestFSMRef.setState` does:
  /// everything sent to the machine before this call is processed
  /// first, and the move itself then runs on the calling thread
  /// through a direct receive that belongs to this call alone.
  ///
  /// Unlike the queued [`FsmControl::SetState`], this path keeps the
  /// state timer that already stands: a finite `timeout` is armed as
  /// one more reservation beside it, and only a timeout over the
  /// limit is reported back, as `Ok(Some(delay))`, once the move and
  /// the timer flush have succeeded. A timeout of exactly
  /// `i64::MAX` nanoseconds arms nothing new and selects no default.
  /// An omitted timeout selects the timeout the state the move
  /// actually entered was registered with, if it has one, and that
  /// selected timeout is armed or reported over the limit in the
  /// same way.
  ///
  /// A `stop_reason` names the reason the move stops the machine
  /// instead: the move is Pekko's `applyState` on a state that carries
  /// the reason, so no transition is reported, the machine records the
  /// reason, ends its timers, and asks its actor to stop, and the call
  /// returns `Ok(None)` rather than failing on the stop it caused.
  ///
  /// While the machine is suspended, the move is made on its retained
  /// instance at once, as Pekko's `TestFSMRef.setState` applies the
  /// state on `underlyingActor`. Otherwise `drive_until` drives the machine
  /// outside any borrow of the executor until the predicate reads
  /// true; the predicate reports this call's own acknowledgement from
  /// the machine. The call re-checks the acknowledgement itself after
  /// `drive_until` returns, so a driver that returns early makes no
  /// move.
  ///
  /// # Errors
  ///
  /// Returns the failure's message when the machine's handlers fail
  /// during the move, `underlying actor is terminated` when the
  /// machine has stopped or a transition handler requests a stop, and an
  /// error when the machine did not acknowledge or carry out this call.
  pub fn set_state_on_caller(
    &self,
    system: &WeakActorSystem,
    state: Option<S>,
    data: Option<D>,
    timeout: Option<Duration>,
    stop_reason: Option<FsmStopReason>,
    drive_until: impl FnOnce(&dyn Fn() -> bool),
  ) -> Result<Option<Duration>, String>
  where
    S: Clone + PartialEq + Send + Sync + 'static,
    D: Send + 'static,
  {
    let actor_ref = self.actor_ref().ok_or_else(|| String::from("underlying actor is terminated"))?;
    let reply =
      Arc::new(LockCell::new(SpinLockFactory.new_lock(), "SyncSetState::reply", SyncSetStateReply::Unprocessed));
    let request = Message::new(SyncSetState {
      state,
      data: data.map(|data| Arc::new(LockCell::new(SpinLockFactory.new_lock(), "SyncSetState::data", Some(data)))),
      timeout,
      stop_reason,
      reply: reply.clone(),
    });
    let request = match system.run_sync_set_state_on_suspended(&actor_ref, request, reply.clone()) {
      | Ok(result) => return result,
      | Err(request) => request,
    };
    let ack = Arc::new(AtomicBool::new(false));
    let probe = FsmSyncProbe::new(ack.clone());
    actor_ref.tell(probe, actor_ref.no_sender());
    let acknowledged = ack.clone();
    let predicate = move || acknowledged.load(portable_atomic::Ordering::Acquire);
    drive_until(&predicate);
    system.run_sync_set_state(&actor_ref, &ack, request, reply)
  }

  /// Records that the machine processed the control message of
  /// `sequence`, keeping the highest number seen.
  pub fn note_processed(&self, sequence: u64) {
    self.shared.with(|shared| {
      if sequence > shared.processed_sequence {
        shared.processed_sequence = sequence;
      }
    })
  }
}
