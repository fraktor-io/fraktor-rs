// SPDX-License-Identifier: Apache-2.0
//
// Copyright 2024-2026 IDEO PLUS LLC
// Copyright 2026 The Fraktor Project Authors
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.

//! What the host of a state-sourced aggregate shares with its handles.

use alloc::{collections::VecDeque, sync::Arc, vec::Vec};
use core::{mem, time::Duration};

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef as ClassicActorRef, scheduler::Cancellable, supervision::ActorError},
  drop_one_by_one::DropOneByOne,
  sync::Arc as KernelArc,
  UserValue,
};
use fraktor_actor_typed_kernel::{
  adapter::typed::{TypedActorContextOps, TypedActorRefOps},
  behavior::Behavior,
  context::ActorContext,
  stash::EffectorUnstash,
};
use fraktor_persistence_kernel::{
  durable_state::DurableStateStore,
  extension::{DurableStateStoreRegistry, Persistence},
};
use fraktor_persistence_port::PersistencePluginId;
use fraktor_persistence_typed_domain::state_effector::{
  StateCommandAdmit, StateEffectorEvent, StateEffectorMachine, StateEffectorPhase, StateEffectorStep,
};
use spin::Mutex;

use super::PendingWrite;
use crate::{
  internal::{AdmitOutcome, Input, SharedStash, WriterIdentity},
  state::StateSourcedEffectorConfig,
  EffectorError,
};

struct CellMeta<M: 'static> {
  machine: StateEffectorMachine,
  /// The behavior that handles commands, from the end of the recovery on.
  current: Option<Behavior<M>>,
  unstashes: DropOneByOne<Vec<EffectorUnstash>>,
  recovery_timer: Option<KernelArc<dyn Cancellable>>,
}

/// One incarnation of a state-sourced aggregate (`BehaviorSetup.scala:40-66`).
///
/// The host owns the cell, and the handles only refer to it. User code never runs under one of the
/// locks: [`lend`](Self::lend) takes the state out for as long as a callback reads it.
pub(crate) struct StateCell<S, M: 'static> {
  config: Arc<StateSourcedEffectorConfig<S>>,
  stash: Arc<SharedStash<M>>,
  store: KernelArc<DurableStateStore>,
  self_classic: ClassicActorRef,
  recovery_permitter: ClassicActorRef,
  recovery_timeout: Duration,
  instance_id: i32,
  /// The state that user code sees, or `None` while a callback reads it. Whoever lets go of it, the
  /// panic of its drop stays inside.
  visible: Mutex<Option<UserValue<S>>>,
  pending: Mutex<Option<PendingWrite<S, M>>>,
  meta: Mutex<CellMeta<M>>,
}

/// Puts a lent state back, also when the reader panics.
struct Lent<'a, S> {
  slot: &'a Mutex<Option<UserValue<S>>>,
  state: Option<UserValue<S>>,
}

impl<S> Drop for Lent<'_, S> {
  fn drop(&mut self) {
    let state = self.state.take();
    let mut slot = self.slot.lock();
    if slot.is_none() {
      *slot = state;
    }
  }
}

impl<S: Send + 'static, M: 'static> StateCell<S, M> {
  /// Finds the recovery permitter, the settings and the store of a new incarnation.
  pub(crate) fn resolve(
    ctx: &mut dyn ActorContext<M>,
    config: Arc<StateSourcedEffectorConfig<S>>,
    stash: Arc<SharedStash<M>>,
  ) -> Result<Self, ActorError> {
    let initial_state = UserValue::new((config.initial_state)());
    let actor_uid = ctx.self_ref().uid();
    let (self_classic, recovery_permitter, recovery_timeout, store, system_uid) = ctx
      .to_classic(|classic| {
        let system = classic.system();
        let persistence = Persistence::get(&system)?;
        let store = DurableStateStoreRegistry::get(&system)?.durable_state_store_for_with_config(
          config.settings.store_plugin_id.as_ref().map_or("", PersistencePluginId::as_str),
          config.settings.store_plugin_config.as_ref(),
        )?;
        let timeout =
          config.settings.recovery_timeout.unwrap_or_else(|| persistence.settings().state_recovery_timeout());
        Ok::<_, ActorError>((classic.self_ref(), persistence.recovery_permitter(), timeout, store, system.uid()))
      })
      .ok_or_else(|| ActorError::message("StateSourcedEffector requires a running actor system"))??;
    let instance_id = WriterIdentity::new(&config.persistence_id, system_uid, actor_uid).instance_id;
    Ok(Self {
      config,
      stash,
      store,
      self_classic,
      recovery_permitter,
      recovery_timeout,
      instance_id,
      visible: Mutex::new(Some(initial_state)),
      pending: Mutex::new(None),
      meta: Mutex::new(CellMeta {
        machine: StateEffectorMachine::new(),
        current: None,
        unstashes: DropOneByOne::default(),
        recovery_timer: None,
      }),
    })
  }
}

impl<S, M: 'static> StateCell<S, M> {
  pub(crate) fn config(&self) -> &StateSourcedEffectorConfig<S> {
    &self.config
  }

  pub(super) fn persistence_id(&self) -> &str {
    &self.config.persistence_id
  }

  pub(super) fn store(&self) -> KernelArc<DurableStateStore> {
    KernelArc::clone(&self.store)
  }

  pub(super) const fn self_classic(&self) -> &ClassicActorRef {
    &self.self_classic
  }

  pub(super) const fn recovery_permitter(&self) -> &ClassicActorRef {
    &self.recovery_permitter
  }

  pub(super) const fn recovery_timeout(&self) -> Duration {
    self.recovery_timeout
  }

  pub(super) const fn instance_id(&self) -> i32 {
    self.instance_id
  }

  /// Returns whether `ctx` is the context of this aggregate.
  pub(crate) fn belongs_to(&self, ctx: &dyn ActorContext<M>) -> bool {
    ctx.self_ref().to_classic().is_some_and(|classic| classic == self.self_classic)
  }

  /// Lends the visible state to `read`, or returns `None` when somebody reads it already.
  pub(crate) fn lend<R>(&self, read: impl FnOnce(&S) -> R) -> Option<R> {
    let state = self.visible.lock().take()?;
    let lent = Lent { slot: &self.visible, state: Some(state) };
    lent.state.as_deref().map(read)
  }

  /// Replaces the visible state. The old one is dropped without a lock, and keeps its panic inside:
  /// the store has confirmed the new one, and the actor goes on with it.
  pub(super) fn show(&self, state: UserValue<S>) {
    let previous = self.visible.lock().replace(state);
    drop(previous);
  }

  pub(super) fn hold_write(&self, write: PendingWrite<S, M>) {
    let previous = self.pending.lock().replace(write);
    drop(previous);
  }

  pub(super) fn take_write(&self) -> Option<PendingWrite<S, M>> {
    self.pending.lock().take()
  }

  /// Moves the machine on.
  pub(super) fn step(&self, event: StateEffectorEvent) -> StateEffectorStep {
    let mut meta = self.meta.lock();
    let (next, step) = meta.machine.step(event);
    meta.machine = next;
    step
  }

  pub(super) fn phase(&self) -> StateEffectorPhase {
    self.meta.lock().machine.phase()
  }

  pub(crate) fn last_revision(&self) -> u64 {
    self.meta.lock().machine.current_revision().value()
  }

  /// Returns whether the aggregate handles commands and has no open write.
  pub(crate) fn ensure_ready(&self) -> Result<(), EffectorError> {
    let meta = self.meta.lock();
    if meta.machine.phase() == StateEffectorPhase::Running && meta.current.is_some() {
      Ok(())
    } else {
      Err(EffectorError::NotReady)
    }
  }

  pub(super) fn current(&self) -> Option<Behavior<M>> {
    self.meta.lock().current.clone()
  }

  pub(super) fn set_current(&self, behavior: Behavior<M>) {
    let previous = self.meta.lock().current.replace(behavior);
    drop(DropOneByOne(previous));
  }

  pub(super) fn set_recovery_timer(&self, timer: KernelArc<dyn Cancellable>) {
    let previous = self.meta.lock().recovery_timer.replace(timer);
    if let Some(previous) = previous {
      previous.cancel();
    }
  }

  pub(super) fn cancel_recovery_timer(&self) {
    let timer = self.meta.lock().recovery_timer.take();
    if let Some(timer) = timer {
      timer.cancel();
    }
  }

  /// Handles, stashes or refuses `input` (`Running.scala:310-317`, `StashManagement.scala:54-72`).
  ///
  /// When the handler of `RecoveryCompleted` failed and a supervisor resumed, no behavior handles
  /// commands. They wait then, as they do in Pekko's `Recovering`.
  pub(super) fn admit(&self, input: Input<M>) -> AdmitOutcome<M> {
    let (stashed, capacity) = self.stash.usage();
    let (verdict, current) = {
      let meta = self.meta.lock();
      let verdict = match meta.machine.admit_command(stashed, capacity) {
        | StateCommandAdmit::HandleNow if meta.current.is_none() && meta.machine.is_poisoned() => {
          StateCommandAdmit::Unhandled
        },
        | verdict => verdict,
      };
      (verdict, meta.current.clone())
    };
    self.settle(verdict, current, input)
  }

  /// The same for a question of a test kit, as [`StateEffectorMachine::admit_question`] decides.
  pub(super) fn admit_question(&self, question: Input<M>) -> AdmitOutcome<M> {
    let (stashed, capacity) = self.stash.usage();
    let (verdict, current) = {
      let meta = self.meta.lock();
      (meta.machine.admit_question(stashed, capacity), meta.current.clone())
    };
    self.settle(verdict, current, question)
  }

  fn settle(&self, verdict: StateCommandAdmit, current: Option<Behavior<M>>, input: Input<M>) -> AdmitOutcome<M> {
    match (verdict, current) {
      | (StateCommandAdmit::HandleNow, Some(current)) => AdmitOutcome::Handle(input, current),
      | (StateCommandAdmit::Stopped, _) => AdmitOutcome::Discard(input),
      | (StateCommandAdmit::Unhandled, _) => AdmitOutcome::Unhandled(input),
      | _ if self.stash.awaits_stop() => AdmitOutcome::Unhandled(input),
      | (StateCommandAdmit::Overflow, _) => AdmitOutcome::Overflow(input),
      | (StateCommandAdmit::Stash | StateCommandAdmit::HandleNow, _) => match self.stash.stash(input) {
        | Ok(()) => AdmitOutcome::Stashed,
        | Err(input) => AdmitOutcome::Overflow(input),
      },
    }
  }

  /// Takes the oldest waiting input when the aggregate can handle one.
  pub(super) fn next_ready(&self) -> Option<Input<M>> {
    if self.phase() == StateEffectorPhase::Running {
      self.stash.pop_front()
    } else {
      None
    }
  }

  /// Returns whether a stop waits behind the commands.
  pub(super) fn awaits_stop(&self) -> bool {
    self.stash.awaits_stop()
  }

  /// Stops after the open write and the waiting commands.
  pub(super) fn stop_after_waiting(&self, stopped: Behavior<M>) {
    self.stash.push_stop(Input::Stop(stopped));
  }

  /// Puts the unstashes that the aggregate just asked for before the older ones.
  pub(super) fn add_unstashes(&self, requests: DropOneByOne<Vec<EffectorUnstash>>) {
    if requests.is_empty() {
      return;
    }
    let mut unstashes = self.take_unstashes();
    for (position, request) in requests.into_iter().enumerate() {
      unstashes.insert(position, request.clone());
      request.limit(&mut unstashes);
    }
    self.meta.lock().unstashes = unstashes;
  }

  /// Takes the unstash whose next message the aggregate may handle now.
  pub(super) fn next_unstash(&self) -> Option<EffectorUnstash> {
    loop {
      let mut unstash = {
        let mut meta = self.meta.lock();
        if meta.machine.phase() != StateEffectorPhase::Running || meta.unstashes.is_empty() {
          return None;
        }
        meta.unstashes.remove(0)
      };
      if unstash.begin_turn() {
        self.meta.lock().unstashes.insert(0, unstash.clone());
        return Some(unstash);
      }
    }
  }

  pub(super) fn take_unstashes(&self) -> DropOneByOne<Vec<EffectorUnstash>> {
    mem::take(&mut self.meta.lock().unstashes)
  }

  /// Returns whether no command waits in either stash (`Running.scala:125-128,379-382`).
  pub(super) fn is_idle(&self) -> bool {
    let unstashes = self.meta.lock().unstashes.clone();
    self.stash.is_empty() && !unstashes.into_iter().any(|mut unstash| unstash.begin_turn())
  }

  pub(super) fn take_waiting(&self) -> DropOneByOne<VecDeque<Input<M>>> {
    self.stash.take_all()
  }

  /// Drops what waits in either stash (`DurableStateBehaviorImpl.scala:164-168`).
  pub(super) fn clear_stashes(&self) {
    self.stash.clear();
  }
}

/// The state, the stash, the write and the behavior hold values of the user side by side in one struct.
/// Each is dropped by itself, so that two that panic do not end the process. All but the behavior do so
/// on their own.
impl<S, M: 'static> Drop for StateCell<S, M> {
  fn drop(&mut self) {
    drop(DropOneByOne(self.meta.get_mut().current.take()));
  }
}
