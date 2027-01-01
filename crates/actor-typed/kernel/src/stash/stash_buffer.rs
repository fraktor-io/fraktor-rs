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

//! A buffer of messages that a behavior keeps aside.

use alloc::{boxed::Box, collections::VecDeque, sync::Arc};
use core::fmt;

use fraktor_actor_kernel::kernel::{actor::supervision::ActorError, drop_one_by_one::DropOneByOne};
use fraktor_actor_port::execution_host;
use spin::{Mutex, MutexGuard};

use crate::{
  behavior::{error::BehaviorProtocolError, Behavior, PartialReceive},
  context::ActorContext,
  stash::{EffectorUnstash, StashOverflowError, UnstashError},
};

/// The messages of a buffer and the unstash it is in.
///
/// A message is read by lending it out: the buffer is locked only to take the
/// message out of its entry and to put it back, and `Clone`, `PartialEq` and
/// the caller's functions run in between, without any lock, so they may use
/// the buffer. A message only has to be `Send` for the buffer to be `Send` and
/// `Sync`, because no two contexts share a reference to it.
use core::mem;
struct StashState<T: 'static> {
  messages: DropOneByOne<VecDeque<StashEntry<T>>>,
  next_key: u64,
  capacity: usize,
  /// The behavior of the unstash in progress, which a nested unstash that
  /// starts with `same` continues with.
  unstashing: Option<Behavior<T>>,
}

/// A bounded FIFO buffer of messages that a behavior stashes to handle later.
///
/// Mirrors `org.apache.pekko.actor.typed.scaladsl.StashBuffer` and its
/// implementation `StashBufferImpl`. A behavior that unstashes may stash into
/// or clear the same buffer while it handles an unstashed message, so the
/// buffer is a handle that clones share. The buffer is only locked to read or
/// change its messages, never while a behavior runs.
pub struct StashBuffer<T: 'static> {
  state: Arc<Mutex<StashState<T>>>,
}

impl<T: 'static> StashBuffer<T> {
  /// Creates an empty buffer that holds up to `capacity` messages.
  ///
  /// Mirrors `StashBuffer(ctx, capacity)`.
  pub fn new(capacity: usize) -> Self {
    let state = StashState { messages: DropOneByOne::default(), next_key: 0, capacity, unstashing: None };
    Self { state: Arc::new(Mutex::new(state)) }
  }

  /// Returns whether the buffer holds no message.
  pub fn is_empty(&self) -> bool {
    self.lock().messages.is_empty()
  }

  /// Returns whether the buffer holds a message.
  pub fn non_empty(&self) -> bool {
    !self.is_empty()
  }

  /// Returns the number of messages in the buffer.
  pub fn size(&self) -> usize {
    self.lock().messages.len()
  }

  /// Returns how many messages the buffer can hold.
  pub fn capacity(&self) -> usize {
    self.lock().capacity
  }

  /// Returns whether the buffer holds as many messages as it can.
  pub fn is_full(&self) -> bool {
    let state = self.lock();
    state.messages.len() == state.capacity
  }

  /// Adds `message` at the tail of the buffer.
  ///
  /// # Panics
  ///
  /// Panics with the message of [`StashOverflowError`] when the buffer is
  /// full, as Pekko throws it; the buffer stays as it was.
  pub fn stash(&self, message: T) -> &Self {
    if let Err(overflow) = self.try_stash(message) {
      panic!("{overflow}");
    }
    self
  }

  /// Adds `message` at the tail of the buffer, or answers why it does not
  /// fit.
  ///
  /// # Errors
  ///
  /// Returns [`StashOverflowError`] when the buffer is full; the buffer
  /// stays as it was. A panic of the drop of `message` does not take its place.
  pub fn try_stash(&self, message: T) -> Result<(), StashOverflowError> {
    let mut state = self.lock();
    if state.messages.len() == state.capacity {
      let overflow = StashOverflowError::new::<T>(state.capacity);
      drop(state);
      drop(DropOneByOne(Some(message)));
      return Err(overflow);
    }
    let key = state.next_key;
    state.next_key += 1;
    state.messages.push_back(StashEntry { key, message: Some(message) });
    Ok(())
  }

  /// Removes every message from the buffer.
  ///
  /// A message whose `Drop` panics fails nobody, as in Pekko, which leaves it to the garbage
  /// collector. The same holds when the last handle to the buffer goes.
  pub fn clear(&self) {
    let cleared = mem::take(&mut self.lock().messages);
    drop(cleared);
  }

  /// Returns whether the buffer holds `message`.
  ///
  /// # Panics
  ///
  /// Panics as [`Self::exists`] does.
  pub fn contains(&self, message: &T) -> bool
  where
    T: PartialEq,
  {
    self.exists(|stashed| stashed == message)
  }

  /// Returns the oldest message, or `None` when the buffer is empty.
  ///
  /// Pekko's `head` throws `NoSuchElementException` on an empty buffer.
  ///
  /// # Panics
  ///
  /// Panics as [`Self::exists`] does.
  pub fn head(&self) -> Option<T>
  where
    T: Clone,
  {
    let (key, taken) = {
      let mut state = self.lock();
      let entry = state.messages.front_mut()?;
      (entry.key, entry.message.take())
    };
    match taken {
      | Some(message) => {
        let lent = StashLoan { buffer: self, key, message: Some(message) };
        lent.message().cloned()
      },
      | None => panic_lent_out(0),
    }
  }

  /// Calls `f` with each message, oldest first.
  ///
  /// `f` sees each message of the buffer when this was called that the
  /// buffer still holds when `f` reaches it, and may use the buffer itself.
  ///
  /// # Panics
  ///
  /// Panics as [`Self::exists`] does.
  pub fn for_each(&self, mut f: impl FnMut(&T)) {
    self.exists(|message| {
      f(message);
      false
    });
  }

  /// Returns whether `predicate` holds for a message, testing the oldest
  /// first.
  ///
  /// # Panics
  ///
  /// Each message is lent out of the buffer while `predicate`, `Clone` or
  /// `PartialEq` reads it. Reading the same message again before it is back,
  /// from those functions or from another thread, panics with the message's
  /// position. In Pekko a single thread may read it again; here a message is
  /// only `Send`, so it cannot be shared while it is read.
  pub fn exists(&self, mut predicate: impl FnMut(&T) -> bool) -> bool {
    // Messages only join at the tail and leave from the head, so the keys in
    // the buffer have no gap.
    let keys = {
      let state = self.lock();
      state.messages.front().map_or(state.next_key, |oldest| oldest.key)..state.next_key
    };
    keys
      .enumerate()
      .any(|(position, key)| self.lend(key, position).is_some_and(|lent| lent.message().is_some_and(&mut predicate)))
  }

  /// Lets `behavior` handle every message the buffer holds now, oldest first,
  /// and returns the behavior that results.
  ///
  /// Mirrors `StashBuffer.unstashAll`.
  ///
  /// Inside an effector it returns earlier, as [`Self::unstash`] says.
  ///
  /// # Panics
  ///
  /// Panics as [`Self::unstash`] does.
  pub fn unstash_all(&self, ctx: &mut dyn ActorContext<T>, behavior: Behavior<T>) -> Behavior<T>
  where
    T: Clone + Send,
  {
    self.try_unstash_all(ctx, behavior).unwrap_or_else(|error| raise(error))
  }

  /// Lets `behavior` handle every message the buffer holds now, oldest first,
  /// propagating [`ActorError`] when a message handler fails.
  ///
  /// Inside an effector it returns earlier, as [`Self::unstash`] says.
  ///
  /// # Errors
  ///
  /// Returns [`ActorError`] as [`Self::try_unstash`] does.
  pub fn try_unstash_all(&self, ctx: &mut dyn ActorContext<T>, behavior: Behavior<T>) -> Result<Behavior<T>, ActorError>
  where
    T: Clone + Send,
  {
    let size = self.size();
    if Self::is_deferred(ctx) {
      return self.defer_unstash(ctx, behavior, size, |message| message);
    }
    self.try_unstash(ctx, behavior, size, |message| message)
  }

  /// Lets `behavior` handle at most `number_of_messages` messages, oldest
  /// first, each passed through `wrap`, and returns the behavior that
  /// results.
  ///
  /// Mirrors `StashBuffer.unstash`. The number is fixed when this is called:
  /// at most the messages the buffer holds then. The call takes the head of
  /// the buffer each time, so a message the behavior stashes while it handles
  /// one goes behind the messages already there and usually waits for the
  /// next call. The buffer is checked before each message, so a clear stops
  /// the call; but when the behavior clears the buffer and then stashes, the
  /// call goes on with what it stashed, until it has taken its number. When
  /// the behavior that handled a message returns a
  /// stopped behavior, or the call starts with one, the messages this call
  /// would still have taken go to the dead letters. When it returns a
  /// deferred behavior, such as `setup`, that starts as stopped, the call
  /// returns it and leaves the rest in the buffer, as Pekko's
  /// `interpretOne` does.
  ///
  /// Inside the `EventSourcedEffector` of `fraktor-persistence-typed-kernel`, the call returns before
  /// `behavior` handles a message. The effector then hands over the messages one by one, each after
  /// the write of the one before, and only then passes the message through `wrap`. Until their turn
  /// the messages stay in the buffer as they were stashed. When `behavior` unstashes from this
  /// buffer again before the first call has taken all its messages, the first call goes on with at
  /// most the messages that the buffer held at that time. Outside an effector it keeps its count.
  ///
  /// # Panics
  ///
  /// Raises the [`ActorError`] that [`Self::try_unstash`] returns, and panics
  /// with the panic of a behavior that fails. The failure of a behavior that handles a message gets
  /// one layer, as Pekko's `UnstashException`. A supervisor and the parent see
  /// the type below one layer (`Supervision.scala:78-79`,
  /// `ActorAdapter.scala:156-166`), so not that of a failure inside an unstash
  /// that another unstash started. From just before it hands a behavior a message
  /// until that behavior returns, the call keeps the behavior with the actor,
  /// unless an unstash further out already keeps one. If the actor instance
  /// is later sent `PreRestart` or `PostStop`, the kept behavior gets it, as
  /// Pekko's `UnstashException` carries it, and no interceptor or supervisor
  /// around the unstash sees it. A failure outside that span, such
  /// as one in the start of a behavior, keeps nothing new.
  ///
  /// Panics before delivering a head that is lent to a reader. For example,
  /// suppose the buffer holds `[1, 2]` and an [`exists`](Self::exists)
  /// predicate is reading `1`. In Pekko 2.0.0, unstashing one message inside
  /// that predicate delivers `1` before the inner call returns and leaves
  /// `[2]`. In Rust the predicate still borrows the head, so this call cannot
  /// transfer ownership of it. If the caller catches the panic and the
  /// predicate finishes, the buffer still holds `[1, 2]`. The next ordinary
  /// one-message unstash delivers `1` once and leaves `[2]`.
  /// With `panic = "abort"`, execution stops at the panic and cannot resume
  /// the predicate or perform that next unstash.
  pub fn unstash(
    &self,
    ctx: &mut dyn ActorContext<T>,
    behavior: Behavior<T>,
    number_of_messages: usize,
    wrap: impl Fn(T) -> T + Send + Sync + 'static,
  ) -> Behavior<T>
  where
    T: Clone + Send,
  {
    self.try_unstash(ctx, behavior, number_of_messages, wrap).unwrap_or_else(|error| raise(error))
  }

  /// Lets `behavior` handle at most `number_of_messages` messages, oldest
  /// first, each passed through `wrap`, propagating [`ActorError`] when a
  /// behavior fails.
  ///
  /// Inside an effector it returns earlier, as [`Self::unstash`] says.
  ///
  /// # Errors
  ///
  /// Returns [`ActorError`] when starting, interpreting, or canonicalizing a
  /// behavior fails, and with [`BehaviorProtocolError::UnhandledUnstashStart`]
  /// when `behavior` starts as `unhandled`. When message handling returns `Err`, the active behavior
  /// remains registered via `keep_behavior_on_failure` for `PreRestart` /
  /// `PostStop` delivery.
  pub fn try_unstash(
    &self,
    ctx: &mut dyn ActorContext<T>,
    behavior: Behavior<T>,
    number_of_messages: usize,
    wrap: impl Fn(T) -> T + Send + Sync + 'static,
  ) -> Result<Behavior<T>, ActorError>
  where
    T: Clone + Send,
  {
    if Self::is_deferred(ctx) {
      return self.defer_unstash(ctx, behavior, number_of_messages, wrap);
    }
    if self.is_empty() {
      return Ok(behavior);
    }
    let _progress = UnstashProgress::enter(self);
    let count = number_of_messages.min(self.size());
    self.interpret_unstashed(ctx, behavior, count, &wrap)
  }

  /// Returns whether an effector carries out the unstashes of `ctx`.
  fn is_deferred(ctx: &mut dyn ActorContext<T>) -> bool {
    ctx.effector_scope().is_some_and(|scope| scope.defers_unstash())
  }

  /// Leaves at most `number_of_messages` messages to the effector, and returns the behavior that
  /// handles the first one.
  ///
  /// The unstash owns `wrap` from the beginning, so its drop fails nobody when nothing is left to the
  /// effector either.
  fn defer_unstash(
    &self,
    ctx: &mut dyn ActorContext<T>,
    behavior: Behavior<T>,
    number_of_messages: usize,
    wrap: impl Fn(T) -> T + Send + Sync + 'static,
  ) -> Result<Behavior<T>, ActorError>
  where
    T: Clone + Send,
  {
    let size = self.size();
    let depth = ctx.as_erased_context().map_or(0, |erased| erased.nesting_depth());
    let unstash = EffectorUnstash::new(self.clone(), wrap, number_of_messages.min(size), size, depth);
    if size == 0 {
      return Ok(behavior);
    }
    let started = behavior.start(ctx)?;
    if started.is_unhandled() {
      return Err(BehaviorProtocolError::UnhandledUnstashStart.into());
    }
    if let Some(scope) = ctx.effector_scope() {
      scope.defer_unstash(unstash);
    }
    Ok(started)
  }

  /// Lets `behavior` handle the oldest message, passed through `wrap`, and returns the behavior that
  /// follows, never `same`.
  pub(crate) fn hand_head_to(
    &self,
    ctx: &mut dyn ActorContext<T>,
    behavior: &Behavior<T>,
    wrap: &dyn Fn(T) -> T,
  ) -> Result<Behavior<T>, ActorError>
  where
    T: Clone,
  {
    let Some(stashed) = self.take_head() else {
      return Ok(behavior.clone());
    };
    let message = wrap(stashed);
    let received = behavior.interpret_message(ctx, message.clone())?;
    Ok(Self::settle(ctx, behavior, message, received))
  }

  /// Returns the behavior after `current` handled `message`, and reports an unhandled message.
  fn settle(
    ctx: &mut dyn ActorContext<T>,
    current: &Behavior<T>,
    message: T,
    received: PartialReceive<T>,
  ) -> Behavior<T> {
    match received {
      | PartialReceive::Unhandled(message) => {
        ctx.on_unhandled(message);
        current.clone()
      },
      | PartialReceive::Handled(next) if next.is_same() => current.clone(),
      | PartialReceive::Handled(next) if next.is_unhandled() => {
        ctx.on_unhandled(message);
        current.clone()
      },
      | PartialReceive::Handled(next) => next,
    }
  }

  /// Returns what tells this buffer from others.
  pub(crate) fn address(&self) -> *const () {
    Arc::as_ptr(&self.state).cast()
  }

  fn interpret_unstashed(
    &self,
    ctx: &mut dyn ActorContext<T>,
    behavior: Behavior<T>,
    count: usize,
    wrap: &dyn Fn(T) -> T,
  ) -> Result<Behavior<T>, ActorError>
  where
    T: Clone,
  {
    let mut remaining = count;
    let started = behavior.start(ctx)?;
    if started.is_unhandled() {
      return Err(BehaviorProtocolError::UnhandledUnstashStart.into());
    }
    let initial = if started.is_same() {
      let unstashing = self.lock().unstashing.clone();
      unstashing.unwrap_or_else(|| ctx.current_behavior())
    } else {
      started.clone()
    };
    if !initial.is_alive() {
      self.send_rest_to_dead_letters(ctx, remaining, wrap);
      return Ok(started);
    }
    let mut current = initial;
    loop {
      let started = current.start(ctx)?;
      let previous = self.lock().unstashing.replace(started.clone());
      drop(previous);
      if !started.is_alive() || remaining == 0 {
        return Ok(started);
      }
      let Some(stashed) = self.take_head() else {
        return Ok(started);
      };
      remaining -= 1;
      let message = wrap(stashed);
      let kept = ctx.keep_behavior_on_failure(&started);
      let result = UnstashError::wrapping(ctx, &started, |ctx| started.interpret_message(ctx, message.clone()))?;
      if kept {
        ctx.forget_behavior_on_failure();
      }
      let next = Self::settle(ctx, &started, message, result);
      if !next.is_alive() {
        self.send_rest_to_dead_letters(ctx, remaining, wrap);
        return Ok(next);
      }
      current = next.canonicalize(&started, ctx)?;
    }
  }

  fn send_rest_to_dead_letters(&self, ctx: &mut dyn ActorContext<T>, mut remaining: usize, wrap: &dyn Fn(T) -> T)
  where
    T: Clone,
  {
    while remaining > 0 {
      let Some(stashed) = self.take_head() else {
        return;
      };
      remaining -= 1;
      ctx.send_to_dead_letters(wrap(stashed));
    }
  }

  /// Removes the oldest message.
  ///
  /// # Panics
  ///
  /// Panics when the message is lent out, as [`Self::exists`] says.
  pub(crate) fn take_head(&self) -> Option<T> {
    let taken = {
      let mut state = self.lock();
      match state.messages.front() {
        | None => return None,
        | Some(entry) if entry.message.is_none() => None,
        | Some(_) => state.messages.pop_front().and_then(|entry| entry.message),
      }
    };
    match taken {
      | Some(message) => Some(message),
      | None => panic_lent_out(0),
    }
  }

  /// Takes the message of the entry `key` out of the buffer until the
  /// returned loan is dropped, or answers `None` when the buffer no longer
  /// holds the entry.
  fn lend(&self, key: u64, position: usize) -> Option<StashLoan<'_, T>> {
    let taken = {
      let mut state = self.lock();
      let entry = state.entry_mut(key)?;
      entry.message.take()
    };
    match taken {
      | Some(message) => Some(StashLoan { buffer: self, key, message: Some(message) }),
      | None => panic_lent_out(position),
    }
  }

  /// Puts a lent message back, or hands it back when its entry is gone.
  fn give_back(&self, key: u64, message: T) -> Option<T> {
    let mut state = self.lock();
    match state.entry_mut(key) {
      | Some(entry) => {
        entry.message = Some(message);
        None
      },
      | None => Some(message),
    }
  }

  fn lock(&self) -> MutexGuard<'_, StashState<T>> {
    self.state.lock()
  }
}

impl<T: 'static> Clone for StashBuffer<T> {
  fn clone(&self) -> Self {
    Self { state: self.state.clone() }
  }
}

impl<T: 'static> fmt::Debug for StashBuffer<T> {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    let state = self.lock();
    write!(formatter, "StashBuffer({}/{})", state.messages.len(), state.capacity)
  }
}

/// Forgets the behavior of the unstash in progress when the outermost unstash
/// returns, as Pekko's `finally` does.
struct UnstashProgress<'a, T: 'static> {
  buffer: &'a StashBuffer<T>,
  outermost: bool,
}

impl<'a, T: 'static> UnstashProgress<'a, T> {
  fn enter(buffer: &'a StashBuffer<T>) -> Self {
    let outermost = buffer.lock().unstashing.is_none();
    Self { buffer, outermost }
  }
}

impl<T: 'static> Drop for UnstashProgress<'_, T> {
  fn drop(&mut self) {
    if self.outermost {
      let forgotten = self.buffer.lock().unstashing.take();
      drop(forgotten);
    }
  }
}

impl<T: 'static> StashState<T> {
  /// Finds the entry `key`; keys grow from the head to the tail.
  fn entry_mut(&mut self, key: u64) -> Option<&mut StashEntry<T>> {
    let index = self.messages.binary_search_by_key(&key, |entry| entry.key).ok()?;
    self.messages.get_mut(index)
  }
}

/// A message of the buffer and the key it is found by while it is lent out.
struct StashEntry<T> {
  key: u64,
  message: Option<T>,
}

/// A message lent out of its buffer; dropping the loan puts it back, also
/// when the reader panics.
struct StashLoan<'a, T: 'static> {
  buffer: &'a StashBuffer<T>,
  key: u64,
  message: Option<T>,
}

impl<T: 'static> StashLoan<'_, T> {
  fn message(&self) -> Option<&T> {
    self.message.as_ref()
  }
}

impl<T: 'static> Drop for StashLoan<'_, T> {
  fn drop(&mut self) {
    if let Some(message) = self.message.take() {
      let removed = self.buffer.give_back(self.key, message);
      drop(removed);
    }
  }
}

/// Raises `error` through the execution host, which keeps its type and its
/// layers.
fn raise(error: ActorError) -> ! {
  execution_host().resume(Box::new(error))
}

fn panic_lent_out(position: usize) -> ! {
  panic!(
    "StashBuffer: the message at position {position} is lent out of the buffer's lock to a Clone, PartialEq or \
     function that reads it; reading the same message again before it is back is not supported"
  )
}
