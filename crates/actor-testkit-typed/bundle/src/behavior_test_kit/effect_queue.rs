// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The record of the effects of one actor, which every recorder of the actor
//! shares.

use std::{
  collections::VecDeque,
  panic::{catch_unwind, resume_unwind, AssertUnwindSafe},
  sync::{Arc, Condvar, Mutex, PoisonError},
  thread::{self, ThreadId},
};

use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;

use crate::behavior_test_kit::effect::Effect;

/// Records an effect into the queue a queue forwards to.
type Forward<T> = Arc<dyn Fn(Effect<T>) + Send + Sync>;

/// The buffered `(sequence, effect)` entries, optional forwarding target,
/// the thread currently draining buffered entries (if any), the next sequence
/// number to assign, and the count of forwarded entries whose forwarding has
/// completed.
///
/// Guarded by one lock paired with a condition variable so concurrent `push`
/// and `forward_into` preserve FIFO order, lose no effects, never deadlock on
/// same-thread reentrant pushes during draining, and never return from a
/// cross-thread forwarded `push` before its effect is recorded in the target
/// queue.
type QueueState<T> = (DropOneByOne<VecDeque<(u64, Effect<T>)>>, Option<Forward<T>>, Option<ThreadId>, u64, u64);

/// The effects an actor recorded, oldest first.
///
/// Mirrors the `effectQueue` of Pekko's `EffectfulActorContext`. A timer
/// scheduler keeps a handle to the queue of the actor it was made for, and
/// records into it after the context that made it is gone, so the queue of a
/// child that started with its message type erased forwards to the queue of
/// the child's test kit once the test names the type
/// ([`Self::forward_into`]).
pub(crate) struct EffectQueue<T: 'static> {
  shared: Arc<(Mutex<QueueState<T>>, Condvar)>,
}

impl<T: 'static> EffectQueue<T> {
  /// Creates an empty queue.
  pub(crate) fn new() -> Self {
    Self { shared: Arc::new((Mutex::new((DropOneByOne::default(), None, None, 0, 0)), Condvar::new())) }
  }

  /// Records `effect`, after the ones recorded before it.
  ///
  /// When this queue forwards to another queue, this call does not return until
  /// `effect` (and every earlier buffered effect) has been recorded in the
  /// target queue, unless the current thread is already draining this queue
  /// (reentrant push during message mapping, which the outer drain forwards in
  /// order without waiting on itself).
  pub(crate) fn push(&self, effect: Effect<T>) {
    let current = thread::current().id();
    let action = {
      let mut state = self.shared.0.lock().unwrap_or_else(PoisonError::into_inner);
      let (effects, forward, drainer, next_seq, _) = &mut *state;
      let seq = *next_seq;
      *next_seq += 1;
      effects.push_back((seq, effect));
      if forward.is_none() || *drainer == Some(current) {
        return;
      }
      if drainer.is_none() {
        *drainer = Some(current);
        None
      } else {
        Some(seq)
      }
    };
    match action {
      | None => self.drain_forwarded(),
      | Some(seq) => self.wait_until_forwarded(seq),
    }
  }

  /// Takes the oldest recorded effect out of the queue. Its drop keeps a panic inside.
  pub(crate) fn poll(&self) -> DropOneByOne<Option<Effect<T>>> {
    let oldest = self.shared.0.lock().unwrap_or_else(PoisonError::into_inner).0.pop_front();
    DropOneByOne(oldest.map(|(_, effect)| effect))
  }

  /// Returns whether no effect is recorded.
  pub(crate) fn is_empty(&self) -> bool {
    self.shared.0.lock().unwrap_or_else(PoisonError::into_inner).0.is_empty()
  }

  /// Moves the recorded effects into `target`, each mapped by `map`, and makes
  /// every later record of this queue go to `target` the same way.
  pub(crate) fn forward_into<U: Send + 'static>(
    &self,
    target: EffectQueue<U>,
    map: impl Fn(Effect<T>) -> Effect<U> + Send + Sync + 'static,
  ) {
    let current = thread::current().id();
    let forward: Forward<T> = Arc::new(move |effect: Effect<T>| target.push(map(effect)));
    let (previous, action) = {
      let mut state = self.shared.0.lock().unwrap_or_else(PoisonError::into_inner);
      let (effects, forward_slot, drainer, _, _) = &mut *state;
      let previous = forward_slot.replace(forward);
      let action = if effects.is_empty() || *drainer == Some(current) {
        None
      } else if drainer.is_none() {
        *drainer = Some(current);
        Some(None)
      } else {
        effects.back().map(|(seq, _)| Some(*seq))
      };
      (previous, action)
    };
    drop(previous);
    match action {
      | Some(None) => self.drain_forwarded(),
      | Some(Some(seq)) => self.wait_until_forwarded(seq),
      | None => {},
    }
  }

  fn wait_until_forwarded(&self, seq: u64) {
    let current = thread::current().id();
    let should_drain = {
      let mut state = self.shared.0.lock().unwrap_or_else(PoisonError::into_inner);
      loop {
        if state.4 > seq || state.2 == Some(current) {
          break false;
        }
        if state.2.is_none() {
          let (_, _, drainer, _, _) = &mut *state;
          *drainer = Some(current);
          break true;
        }
        state = self.shared.1.wait(state).unwrap_or_else(PoisonError::into_inner);
      }
    };
    if should_drain {
      self.drain_forwarded();
    }
  }

  fn drain_forwarded(&self) {
    loop {
      let next = {
        let mut state = self.shared.0.lock().unwrap_or_else(PoisonError::into_inner);
        let (effects, forward, drainer, _, _) = &mut *state;
        match forward {
          | Some(forward) => match effects.pop_front() {
            | Some((seq, effect)) => Some((Arc::clone(forward), seq, effect)),
            | None => {
              *drainer = None;
              None
            },
          },
          | None => {
            *drainer = None;
            None
          },
        }
      };
      let Some((forward, seq, effect)) = next else {
        self.shared.1.notify_all();
        break;
      };
      match catch_unwind(AssertUnwindSafe(|| forward(effect))) {
        | Ok(()) => {
          {
            let mut state = self.shared.0.lock().unwrap_or_else(PoisonError::into_inner);
            let (_, _, _, _, drained_seq) = &mut *state;
            *drained_seq = seq + 1;
          }
          self.shared.1.notify_all();
        },
        | Err(payload) => {
          {
            let mut state = self.shared.0.lock().unwrap_or_else(PoisonError::into_inner);
            let (_, _, drainer, _, drained_seq) = &mut *state;
            *drained_seq = seq + 1;
            *drainer = None;
          }
          self.shared.1.notify_all();
          resume_unwind(payload);
        },
      }
    }
  }
}

impl<T: 'static> Clone for EffectQueue<T> {
  fn clone(&self) -> Self {
    Self { shared: Arc::clone(&self.shared) }
  }
}
