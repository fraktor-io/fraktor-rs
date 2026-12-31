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

//! Execution context lent to stage handlers during `GraphInterpreter` event processing.

use alloc::{boxed::Box, collections::VecDeque, vec::Vec};
use core::any::Any;

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_stream_domain::{
  interpreter::ChaseBudget,
  lifecycle::{CancelCauseKind, EmittingLifecycleState, ShutdownCounter, StageOutcome},
  port::{PortPhase, PortProtocolError},
};

use super::{
  callback::{AsyncCallback, CallbackHandler, StageAsync, SubstreamPort},
  deferred_cancel::DeferredCancel,
  emission::{Emission, PendingValues},
  stage_logic::StagePartsMut,
  CancellationStrategy, EmitQueue, Reading, SharedSourceMessage,
};
use crate::kernel::{
  buffer::release,
  error::{NoMoreElementsNeededError, StreamError},
  interpreter::{Connection, ElementCell, ElementPayload},
  materializer::SubFusingActorMaterializer,
  shape::{InletId, OutletId},
  stage_actor::{StageActor, StageActorInput, StageActorReceive, StreamSupervisor},
};
use core::mem;

#[cfg(test)]
#[path = "stage_context_test.rs"]
mod tests;

/// Context lent to [`InHandler`](super::InHandler) and [`OutHandler`](super::OutHandler) calls.
pub struct StageContext<'a> {
  connections: &'a mut [Connection],
  event_queue: &'a mut VecDeque<usize>,
  chase_budget: &'a mut ChaseBudget,
  chased_push: &'a mut Option<usize>,
  chased_pull: &'a mut Option<usize>,
  in_connections: &'a [usize],
  out_connections: &'a [usize],
  shutdown: &'a mut ShutdownCounter,
  emitting: &'a mut [EmittingLifecycleState],
  emissions: &'a mut [EmitQueue],
  readings: &'a mut [Option<Box<dyn Reading>>],
  cancellation_strategy: CancellationStrategy,
  deferred_cancels: &'a mut Vec<DeferredCancel>,
  async_parts: &'a mut StageAsync,
  pending_finalizations: &'a mut usize,
}

impl<'a> StageContext<'a> {
  /// Creates a stage context borrowing interpreter internals for one stage invocation.
  pub(crate) fn new(
    connections: &'a mut [Connection],
    event_queue: &'a mut VecDeque<usize>,
    chase_budget: &'a mut ChaseBudget,
    chased_push: &'a mut Option<usize>,
    chased_pull: &'a mut Option<usize>,
    parts: StagePartsMut<'a>,
    pending_finalizations: &'a mut usize,
  ) -> Self {
    let (
      in_connections,
      out_connections,
      shutdown,
      emitting,
      emissions,
      readings,
      cancellation_strategy,
      deferred_cancels,
      async_parts,
    ) = parts;
    Self {
      connections,
      event_queue,
      chase_budget,
      chased_push,
      chased_pull,
      in_connections,
      out_connections,
      shutdown,
      emitting,
      emissions,
      readings,
      cancellation_strategy,
      deferred_cancels,
      pending_finalizations,
      async_parts,
    }
  }

  /// Creates an async callback of this stage while it runs (`getAsyncCallback`,
  /// `GraphStage.scala:1433-1438`); it starts at once, as the stage has started.
  pub fn async_callback<T: Send + 'static>(
    &mut self,
    handler: impl FnMut(&mut StageContext<'_>, T) -> Result<(), StreamError> + Send + 'static,
  ) -> AsyncCallback<T> {
    self.async_parts.callback(Box::new(handler))
  }

  /// Returns the stream supervisor of the materializer running this stage (`Materializer.supervisor`).
  #[must_use]
  pub fn supervisor(&self) -> Option<&StreamSupervisor> {
    self.async_parts.supervisor()
  }

  /// Returns the [`SubFusingActorMaterializer`] bound to this stage's enclosing
  /// [`ActorGraphInterpreter`](crate::kernel::fusing::ActorGraphInterpreter), if hosted inside one
  /// (`GraphStageLogic.subFusingMaterializer`, `GraphStage.scala:1633-1637`).
  #[must_use]
  pub fn sub_fusing_materializer(&self) -> Option<&SubFusingActorMaterializer> {
    self.async_parts.sub_fusing_materializer()
  }

  /// Returns this stage's actor, creating it on the first call and replacing its behaviour on
  /// later ones (`getStageActor`, `GraphStage.scala:1589-1602`). Messages are queued and drained
  /// inside the interpreter (`StageActor.LazyDispatch`).
  ///
  /// # Errors
  ///
  /// Returns an error when the interpreter runs without a [`StreamSupervisor`].
  pub fn get_stage_actor(&mut self, receive: StageActorReceive) -> Result<ActorRef, StreamError> {
    self.async_parts.get_stage_actor(None, receive, false)
  }

  /// Like [`get_stage_actor`](Self::get_stage_actor), but each message is delivered through its
  /// own async callback (`getEagerStageActor`, `GraphStage.scala:1609-1617`).
  ///
  /// # Errors
  ///
  /// Returns an error when the interpreter runs without a [`StreamSupervisor`].
  pub fn get_eager_stage_actor(&mut self, receive: StageActorReceive) -> Result<ActorRef, StreamError> {
    self.async_parts.get_stage_actor(None, receive, true)
  }

  /// Returns this stage's actor once created (`stageActor`).
  #[must_use]
  pub fn stage_actor(&self) -> Option<&StageActor> {
    self.async_parts.stage_actor()
  }

  pub(crate) fn receive_stage_actor_message(&mut self, input: StageActorInput) -> Result<(), StreamError> {
    let Some(actor) = self.async_parts.stage_actor_mut() else {
      return Ok(());
    };
    let Some(mut behaviour) = actor.take_behaviour(&input.message) else {
      return Ok(());
    };
    let result = StreamError::catching(|| behaviour.call(self, input.sender, input.message)).and_then(|result| result);
    if let Some(actor) = self.async_parts.stage_actor_mut() {
      let replaced = actor.restore_behaviour(behaviour);
      release(replaced);
    }
    result
  }

  /// Requests an element on `inlet` (`GraphStage.scala:735-752`, `GraphInterpreter.scala:877-882`).
  ///
  /// # Errors
  /// Returns a protocol error if the inlet is closed or already has a pending pull.
  pub fn pull(&mut self, inlet: InletId) -> Result<(), PortProtocolError> {
    let conn_id = self.in_connections[inlet.index()];
    let transition = self.connections[conn_id].port_state().pull_in()?;
    self.release_ungrabbed(conn_id);
    self.connections[conn_id].set_port_state(transition.state);
    if transition.enqueue {
      if self.chased_pull.is_none() {
        if let Some(next_budget) = self.chase_budget.try_consume() {
          *self.chase_budget = next_budget;
          *self.chased_pull = Some(conn_id);
          self.connections[conn_id].set_chased_pull(true);
          return Ok(());
        }
      }
      self.enqueue_connection(conn_id);
    }
    Ok(())
  }

  /// Drops the element that the inlet of `conn_id` has not grabbed. The signal of the stage follows also when the
  /// destructor panics, as Pekko only overwrites the slot (`GraphInterpreter.scala:127,664-672`).
  fn release_ungrabbed(&mut self, conn_id: usize) {
    let connection = &mut self.connections[conn_id];
    if connection.has_available_element() {
      StreamError::run_cleanup(|| connection.clear_delivered_slot());
    }
  }

  /// Pushes `element` on `outlet` (`GraphStage.scala:872-893`, `GraphInterpreter.scala:870-875`).
  ///
  /// # Errors
  /// Returns a protocol error if the outlet is closed or downstream has not pulled.
  pub fn push<T: Send + 'static>(&mut self, outlet: OutletId, element: T) -> Result<(), PortProtocolError> {
    self.push_with(outlet, |connection| connection.put(element))
  }

  /// Pushes a type-erased element on `outlet`.
  ///
  /// # Errors
  /// Returns a protocol error if the outlet is closed or downstream has not pulled.
  pub fn push_any(&mut self, outlet: OutletId, element: Box<dyn Any + Send>) -> Result<(), PortProtocolError> {
    self.push_with(outlet, |connection| connection.set_slot(Some(element)))
  }

  /// Pushes an element on `outlet` as an [`ElementBatch`](crate::kernel::interpreter::ElementBatch)
  /// stored it.
  pub(crate) fn push_payload(&mut self, outlet: OutletId, payload: ElementPayload) -> Result<(), PortProtocolError> {
    self.push_with(outlet, |connection| connection.put_payload(payload))
  }

  /// Lends the empty cell that `outlet` keeps for the next element, for a
  /// [`push_payload`](Self::push_payload).
  pub(crate) fn lend_cell(&mut self, outlet: OutletId) -> Option<Box<dyn ElementCell>> {
    self.connections[self.out_connections[outlet.index()]].lend_spare()
  }

  /// Gives a lent cell back to `outlet` if no element is in it.
  pub(crate) fn give_back_cell(&mut self, outlet: OutletId, cell: Box<dyn ElementCell>) {
    self.connections[self.out_connections[outlet.index()]].give_back(ElementPayload::Cell(cell));
  }

  /// Runs `store`, which holds the element. If the downstream has cancelled or has not pulled, the element goes
  /// without a panic of its destructor.
  fn push_with(&mut self, outlet: OutletId, store: impl FnOnce(&mut Connection)) -> Result<(), PortProtocolError> {
    let conn_id = self.out_connections[outlet.index()];
    let transition = match self.connections[conn_id].port_state().push_out() {
      | Ok(transition) => transition,
      | Err(refused) => {
        release(store);
        return Err(refused);
      },
    };
    self.connections[conn_id].set_port_state(transition.state);
    if transition.enqueue {
      store(&mut self.connections[conn_id]);
      if self.chased_push.is_none() {
        if let Some(next_budget) = self.chase_budget.try_consume() {
          *self.chase_budget = next_budget;
          *self.chased_push = Some(conn_id);
          self.connections[conn_id].set_chased_push(true);
          return Ok(());
        }
      }
      self.enqueue_connection(conn_id);
    } else {
      release(store);
    }
    Ok(())
  }

  /// Emits `element` on `outlet`, suspending in the emit queue if `outlet` is not yet
  /// available (`GraphStage.scala:1241-1255`).
  ///
  /// # Errors
  /// Propagates the protocol error if the outlet rejects an immediate push.
  pub fn emit<T: Send + 'static>(&mut self, outlet: OutletId, element: T) -> Result<(), PortProtocolError> {
    if self.is_available_out(outlet) {
      return self.push(outlet, element);
    }
    self.suspend(outlet, Emission::single(Box::new(element)));
    Ok(())
  }

  /// Emits `element` on `outlet` like [`emit`](Self::emit), and runs `and_then` once it is pushed
  /// (`emit(out, elem, andThen)`, `GraphStage.scala:1241-1247`).
  ///
  /// The queue that `and_then` finds and leaves is the one of Pekko. If it emits several times while
  /// other emissions wait, the next emission after that replaces all but its first one, or is lost once
  /// that one is pushed (`addFollowUp`, `GraphStage.scala:1314-1321`).
  ///
  /// # Errors
  /// Returns the protocol error if the outlet rejects an immediate push, and the error of an `and_then`
  /// that runs at once. An error of a later `and_then` fails the stage.
  pub fn emit_and_then<T: Send + 'static>(
    &mut self,
    outlet: OutletId,
    element: T,
    and_then: impl FnOnce(&mut StageContext<'_>) -> Result<(), StreamError> + Send + 'static,
  ) -> Result<(), StreamError> {
    let mut and_then = PendingValues::new(Some(and_then));
    if self.is_available_out(outlet) {
      self.push(outlet, element).map_err(StreamError::from_protocol)?;
      return and_then.next().map_or(Ok(()), |and_then| and_then(self));
    }
    let and_then = and_then.next().map(|and_then| Box::new(and_then) as _);
    self.suspend(outlet, Emission::Elements { next: Box::new(element), rest: None, and_then });
    Ok(())
  }

  /// Emits multiple elements on `outlet`, consuming the iterator lazily on demand. What cannot be
  /// pushed at once is a single entry of the emit queue (`GraphStage.scala:1147-1232`).
  ///
  /// If the emission ends early, the iterator is dropped without another call of its `next`.
  ///
  /// # Errors
  /// Propagates the protocol error if the outlet rejects an immediate push.
  pub fn emit_multiple<T, I>(&mut self, outlet: OutletId, elements: I) -> Result<(), PortProtocolError>
  where
    T: Send + 'static,
    I: IntoIterator<Item = T>,
    I::IntoIter: Send + 'static,
  {
    let mut elements = PendingValues::new(elements);
    if self.is_available_out(outlet) {
      let Some(first) = elements.next() else {
        elements.discard();
        return Ok(());
      };
      self.push(outlet, first)?;
    }
    let next = if self.is_closed_out(outlet) { None } else { elements.next() };
    if let Some(next) = next {
      let rest = Some(elements.boxed());
      self.suspend(outlet, Emission::Elements { next: Box::new(next), rest, and_then: None });
    } else {
      elements.discard();
    }
    Ok(())
  }

  /// Emits the elements like [`emit_multiple`](Self::emit_multiple), and runs `and_then` once the last one is
  /// pushed (`emitMultiple(out, elems, andThen)`, `GraphStage.scala:1192-1202`).
  ///
  /// Without an element `and_then` runs at once, even if nothing has pulled `outlet`. The queue that it finds
  /// and leaves is that of [`emit_and_then`](Self::emit_and_then).
  ///
  /// # Errors
  /// Returns the protocol error if the outlet rejects an immediate push, and the error of an `and_then`
  /// that runs at once. An error of a later `and_then` fails the stage.
  pub fn emit_multiple_and_then<T, I>(
    &mut self,
    outlet: OutletId,
    elements: I,
    and_then: impl FnOnce(&mut StageContext<'_>) -> Result<(), StreamError> + Send + 'static,
  ) -> Result<(), StreamError>
  where
    T: Send + 'static,
    I: IntoIterator<Item = T>,
    I::IntoIter: Send + 'static,
  {
    let mut and_then = PendingValues::new(Some(and_then));
    let mut elements = PendingValues::new(elements);
    let mut next = elements.next();
    if self.is_available_out(outlet) {
      if let Some(first) = next {
        self.push(outlet, first).map_err(StreamError::from_protocol)?;
        next = elements.next();
      }
    }
    if let Some(next) = next {
      let and_then = and_then.next().map(|and_then| Box::new(and_then) as _);
      self.suspend(outlet, Emission::Elements { next: Box::new(next), rest: Some(elements.boxed()), and_then });
      return Ok(());
    }
    let outcome = and_then.next().map_or(Ok(()), |and_then| and_then(self));
    elements.discard();
    outcome
  }

  /// Emits the elements like [`emit_multiple_and_then`](Self::emit_multiple_and_then), but asks the iterator for
  /// an element only when it can push one (`emitMultiple(out, elems: Spliterator, andThen)`,
  /// `GraphStage.scala:1213-1224`).
  ///
  /// So the end of the elements shows at the pull after the last one. That pull runs `and_then`, and pushes
  /// nothing unless `and_then` does.
  ///
  /// # Errors
  /// Returns the protocol error if the outlet rejects an immediate push, and the error of an `and_then`
  /// that runs at once. An error of a later `and_then` fails the stage.
  pub fn emit_multiple_spliterator<T, I>(
    &mut self,
    outlet: OutletId,
    elements: I,
    and_then: impl FnOnce(&mut StageContext<'_>) -> Result<(), StreamError> + Send + 'static,
  ) -> Result<(), StreamError>
  where
    T: Send + 'static,
    I: IntoIterator<Item = T>,
    I::IntoIter: Send + 'static,
  {
    let mut and_then = PendingValues::new(Some(and_then));
    let mut elements = PendingValues::new(elements);
    if self.is_available_out(outlet) {
      let Some(first) = elements.next() else {
        let outcome = and_then.next().map_or(Ok(()), |and_then| and_then(self));
        elements.discard();
        return outcome;
      };
      self.push(outlet, first).map_err(StreamError::from_protocol)?;
    }
    if let Some(and_then) = and_then.next() {
      self.suspend(outlet, Emission::Advancing { elements: elements.boxed(), and_then: Box::new(and_then) });
    }
    Ok(())
  }

  /// Queues `emission` until `outlet` is pulled; a closed outlet drops it (`setOrAddEmitting`).
  fn suspend(&mut self, outlet: OutletId, emission: Emission) {
    if self.is_closed_out(outlet) {
      let mut dropped = Ok(());
      emission.release(&mut dropped);
      return StreamError::raise(dropped);
    }
    let idx = outlet.index();
    self.emissions[idx].set_or_add(emission);
    self.note_emitting(idx);
  }

  /// Tells the lifecycle of the outlet what its emit queue holds.
  fn note_emitting(&mut self, idx: usize) {
    let idle = EmittingLifecycleState { pending_emit: false, deferred_complete: false, ..self.emitting[idx] };
    let queue = &self.emissions[idx];
    let emitting = if queue.is_empty() { idle } else { idle.start_emitting().unwrap_or(idle) };
    self.emitting[idx] = if queue.completes() { emitting.on_complete_stage() } else { emitting };
  }

  /// Handles a pull of `outlet` with the head of its emit queue (`onPull` of `EmittingSingle`,
  /// `EmittingIterator`, `EmittingSpliterator` and `EmittingCompletion`, `GraphStage.scala:1345-1382`).
  pub(crate) fn flush_one_pending_emit(&mut self, outlet: OutletId) -> Result<(), StreamError> {
    let idx = outlet.index();
    match self.emissions[idx].take_head() {
      | None => Ok(()),
      | Some(Emission::Completion) => {
        // `complete` finds this handler in place, and only queues another completion behind it.
        self.emissions[idx].restore_head(Emission::Completion);
        self.complete(outlet);
        Ok(())
      },
      | Some(Emission::Elements { next, mut rest, and_then }) => {
        let mut and_then = PendingValues::new(and_then);
        self.push_emitted(outlet, next)?;
        if let Some(next) = rest.as_mut().and_then(Iterator::next) {
          self.emissions[idx].restore_head(Emission::Elements { next, rest, and_then: and_then.next() });
          return Ok(());
        }
        let outcome = self.follow_up(outlet, and_then.next().unwrap_or_else(|| Box::new(|_| Ok(()))));
        rest.into_iter().for_each(PendingValues::discard);
        outcome
      },
      | Some(Emission::Advancing { mut elements, and_then }) => {
        let mut and_then = PendingValues::new(Some(and_then));
        let next = elements.next();
        if let Some(next) = next {
          self.push_emitted(outlet, next)?;
          if let Some(and_then) = and_then.next() {
            self.emissions[idx].restore_head(Emission::Advancing { elements, and_then });
          }
          return Ok(());
        }
        let outcome = and_then.next().map_or(Ok(()), |and_then| self.follow_up(outlet, and_then));
        elements.discard();
        outcome
      },
    }
  }

  fn push_emitted(&mut self, outlet: OutletId, element: Box<dyn Any + Send>) -> Result<(), StreamError> {
    self.push_any(outlet, element).map_err(|_| StreamError::from_message("emit push protocol error"))
  }

  /// Runs `and_then` as if no emission waited on `outlet`, and then goes on with the emissions that
  /// do, followed by those of `and_then` (`Emitting.followUp`, `GraphStage.scala:1283-1312`).
  fn follow_up(
    &mut self,
    outlet: OutletId,
    and_then: impl FnOnce(&mut StageContext<'_>) -> Result<(), StreamError>,
  ) -> Result<(), StreamError> {
    let idx = outlet.index();
    if self.emissions[idx].is_empty() {
      self.note_emitting(idx);
      return and_then(self);
    }
    let mut waiting = mem::take(&mut self.emissions[idx]);
    self.note_emitting(idx);
    and_then(self)?;
    if self.is_closed_out(outlet) {
      waiting.discard();
      return Ok(());
    }
    let mut unreachable = waiting.follow_with(mem::take(&mut self.emissions[idx]));
    waiting.dequeue();
    let completes = waiting.completion_is_next() && !waiting.passes_completion();
    self.emissions[idx] = if completes { unreachable.take().unwrap_or_default() } else { waiting };
    self.note_emitting(idx);
    if completes {
      self.complete(outlet);
    }
    unreachable.into_iter().for_each(EmitQueue::discard);
    Ok(())
  }

  /// Aborts any pending suspended emissions on `outlet` (`GraphStage.scala:1266-1270`).
  pub fn abort_emitting(&mut self, outlet: OutletId) {
    let idx = outlet.index();
    let mut dropped = Ok(());
    self.emissions[idx].clear(&mut dropped);
    self.note_emitting(idx);
    StreamError::raise(dropped);
  }

  /// The reading that has taken the place of the handler of `inlet`, if any.
  pub(crate) fn reading_mut(&mut self, inlet: InletId) -> &mut Option<Box<dyn Reading>> {
    &mut self.readings[inlet.index()]
  }

  /// Grabs the delivered element from `inlet` (`GraphStage.scala:799`).
  ///
  /// # Errors
  /// Returns an error if the inlet has no element or the element is not of type `T`.
  pub fn grab<T: Send + 'static>(&mut self, inlet: InletId) -> Result<T, StreamError> {
    match self.connections[self.in_connections[inlet.index()]].take() {
      | Some(element) => Ok(element),
      | None => self.grab_boxed(inlet).map(|element| *element),
    }
  }

  /// Like [`grab`](Self::grab), but leaves the element in its box, so that a stage that does not
  /// change it can hand the box on with [`push_any`](Self::push_any).
  ///
  /// # Errors
  ///
  /// Returns an error when the port is empty or its element is not a `T`.
  pub(crate) fn grab_boxed<T: Send + 'static>(&mut self, inlet: InletId) -> Result<Box<T>, StreamError> {
    let boxed = self.grab_any(inlet).ok_or_else(|| StreamError::from_message("cannot grab empty port"))?;
    boxed.downcast::<T>().map_err(|refused| {
      release(refused);
      StreamError::from_message("stream element type mismatch on grab")
    })
  }

  /// Completes `outlet`, or adds an `EmittingCompletion` to its emit queue if an emission waits there
  /// (`GraphStage.scala:910-914`, `GraphInterpreter.scala:884-897`).
  pub fn complete(&mut self, outlet: OutletId) {
    if self.emissions[outlet.index()].is_empty() {
      self.complete_now(outlet);
    } else {
      self.suspend(outlet, Emission::Completion);
    }
  }

  pub(crate) fn complete_now(&mut self, outlet: OutletId) {
    let idx = outlet.index();
    self.emitting[idx] = self.emitting[idx].on_complete_stage();
    let conn_id = self.out_connections[idx];
    let chase_state = self.connections[conn_id].port_chase_state();
    let tr = chase_state.complete_out_with_chase();
    if *self.chased_push == Some(conn_id) {
      *self.chased_push = None;
    }
    let mut enqueue = tr.enqueue;
    self.connections[conn_id].set_port_chase_state(tr.state);
    if *self.chased_pull == Some(conn_id) {
      *self.chased_pull = None;
      self.connections[conn_id].set_chased_pull(false);
      enqueue = true;
    }
    if enqueue {
      self.enqueue_connection(conn_id);
    }
    if tr.closed_port {
      self.record_closed_port();
    }
  }

  /// Fails `outlet` with `error`, aborting pending emits and chasing
  /// (`GraphInterpreter.scala:900-917`).
  pub fn fail(&mut self, outlet: OutletId, error: StreamError) {
    let idx = outlet.index();
    let mut dropped = Ok(());
    self.emissions[idx].clear(&mut dropped);
    self.emitting[idx] = self.emitting[idx].on_fail_stage();
    let conn_id = self.out_connections[idx];
    let chase_state = self.connections[conn_id].port_chase_state();
    let tr = chase_state.fail_out_with_chase();
    if *self.chased_push == Some(conn_id) {
      *self.chased_push = None;
    }
    let mut enqueue = tr.enqueue;
    self.connections[conn_id].set_port_chase_state(tr.state);
    if *self.chased_pull == Some(conn_id) {
      *self.chased_pull = None;
      self.connections[conn_id].set_chased_pull(false);
      enqueue = true;
    }
    if tr.closed_port && tr.state.port.in_failed {
      self.connections[conn_id].set_failure(Some(error));
    } else {
      StreamError::release(&mut dropped, || drop(error));
    }
    if enqueue {
      self.enqueue_connection(conn_id);
    }
    if tr.closed_port {
      self.record_closed_port();
    }
    StreamError::raise(dropped);
  }

  /// Cancels `inlet` with optional `cause` (`None` means `NoMoreElementsNeeded`).
  ///
  /// Under `CancellationStrategy::AfterDelay` the cancellation is deferred until
  /// [`fire_deferred_cancellation`](Self::fire_deferred_cancellation) and pushes on `inlet` are
  /// ignored meanwhile (`GraphStage.scala:775-789`).
  pub fn cancel(&mut self, inlet: InletId, cause: Option<StreamError>) {
    if self.cancellation_strategy.delay().is_some() {
      let index = inlet.index();
      if !self.is_closed_in(inlet) && !self.deferred_cancels.iter().any(|d| d.inlet() == index) {
        self.deferred_cancels.push(DeferredCancel::new(index, cause));
      }
      return;
    }
    self.cancel_now(inlet, cause);
  }

  /// Runs the `AfterDelay` cancellation of `inlet` once its own timer elapsed and returns whether
  /// it reached upstream (`GraphStage.scala:779-784`). Each deferred inlet has its own timer.
  pub fn fire_deferred_cancellation(&mut self, inlet: InletId) -> bool {
    let Some(index) = self.deferred_cancels.iter().position(|d| d.inlet() == inlet.index()) else {
      return false;
    };
    match self.deferred_cancels[index].fire() {
      | Some(cause) => {
        self.cancel_now(inlet, cause);
        true
      },
      | None => false,
    }
  }

  /// Cancels `inlet` immediately, aborting `chasedPull` (`GraphInterpreter.scala:920-935`).
  ///
  /// [`PortState::cancel_discards_element`](fraktor_stream_domain::port::PortState::cancel_discards_element)
  /// decides whether an element that was not grabbed yet stays available for `grab`.
  fn cancel_now(&mut self, inlet: InletId, cause: Option<StreamError>) {
    let conn_id = self.in_connections[inlet.index()];
    let chase_state = self.connections[conn_id].port_chase_state();
    let tr = chase_state.cancel_in_with_chase();
    if *self.chased_pull == Some(conn_id) {
      *self.chased_pull = None;
    }
    self.connections[conn_id].set_port_chase_state(tr.state);
    if self.connections[conn_id].has_any_payload() {
      StreamError::run_cleanup(|| self.connections[conn_id].discard_pending());
    }
    if chase_state.port.cancel_discards_element() {
      self.connections[conn_id].set_cancel_cause(cause);
      self.release_ungrabbed(conn_id);
    } else {
      release(cause);
    }
    if tr.enqueue {
      self.enqueue_connection(conn_id);
    }
    if tr.closed_port {
      self.record_closed_port();
    }
  }

  /// Sets `keepGoing` for the current stage (`GraphStage.scala:904-905`).
  pub fn set_keep_going(&mut self, enabled: bool) {
    let (next, trigger) = self.shutdown.set_keep_going(enabled);
    *self.shutdown = next;
    if trigger {
      *self.pending_finalizations += 1;
    }
  }

  /// Cancels all inlets, completes all outlets (respecting pending `Emitting`), and clears
  /// `keepGoing` (`GraphStage.scala:925-926,963-979`).
  pub fn complete_stage(&mut self) {
    self.finish_stage(None, None);
  }

  /// Cancels all inlets, fails all open outlets, aborts pending emits, and clears `keepGoing`
  /// (`GraphStage.scala:957-979`).
  pub fn fail_stage(&mut self, error: StreamError) {
    self.finish_stage(Some(error.clone()), Some(error));
  }

  /// Terminates the stage after downstream cancelled with `cause`, resolving the stage's
  /// [`CancellationStrategy`] (`GraphStage.scala:932-951`).
  ///
  /// `CompleteStage` completes outlets and cancels inlets with `cause`; `FailStage` fails with
  /// `cause` (or `NoMoreElementsNeeded`); `PropagateFailure` completes only on normal causes.
  pub fn cancel_stage(&mut self, cause: Option<StreamError>) {
    let cause_kind = Self::cancel_cause_kind(cause.as_ref());
    match self.cancellation_strategy.resolution_kind().resolve(cause_kind) {
      | StageOutcome::Complete => self.finish_stage(cause, None),
      | StageOutcome::Fail => {
        let error = cause.unwrap_or_else(|| StreamError::from_error(NoMoreElementsNeededError));
        self.finish_stage(Some(error.clone()), Some(error));
      },
    }
  }

  /// Classifies a downstream cancel cause (`None` is `NoMoreElementsNeeded`).
  #[must_use]
  pub fn cancel_cause_kind(cause: Option<&StreamError>) -> CancelCauseKind {
    match cause {
      | None => CancelCauseKind::NoMoreElementsNeeded,
      | Some(error) if error.downcast_ref::<NoMoreElementsNeededError>().is_some() => {
        CancelCauseKind::NoMoreElementsNeeded
      },
      | Some(_) => CancelCauseKind::Failure,
    }
  }

  /// Ends every port, and goes on with the first panic of a destructor after that.
  fn finish_stage(&mut self, cancel_cause: Option<StreamError>, failure: Option<StreamError>) {
    let mut dropped = Ok(());
    for index in 0..self.in_connections.len() {
      StreamError::release(&mut dropped, || self.cancel(InletId::new(index), cancel_cause.clone()));
    }
    for index in 0..self.out_connections.len() {
      StreamError::release(&mut dropped, || match &failure {
        | Some(error) => self.fail(OutletId::new(index), error.clone()),
        | None => self.complete(OutletId::new(index)),
      });
    }
    self.async_parts.clean_up_substreams(failure.as_ref(), &mut dropped);
    self.set_keep_going(false);
    StreamError::release_each(&mut dropped, [cancel_cause, failure]);
    StreamError::raise(dropped);
  }

  /// Creates a substream port of this stage with `port` from the callback that runs `handler`. The
  /// stage keeps both until the port closes, and closes it with its own failure when it stops.
  pub(crate) fn substream<T, P>(&mut self, handler: CallbackHandler<T>, port: impl FnOnce(AsyncCallback<T>) -> P) -> P
  where
    T: Send + 'static,
    P: SubstreamPort + Clone + 'static,
  {
    self.async_parts.substream(handler, port)
  }

  /// Releases the closed substream ports of this stage together with their handlers.
  pub(crate) fn release_closed_substreams(&mut self) {
    self.async_parts.release_closed_substreams();
  }

  /// Returns `true` when `outlet` is ready to be pushed (`GraphStage.scala:1005`).
  #[must_use]
  pub fn is_available_out(&self, outlet: OutletId) -> bool {
    let ps = self.connections[self.out_connections[outlet.index()]].port_state();
    ps.phase == PortPhase::OutReady && !ps.out_closed
  }

  /// Returns `true` when `outlet` is closed (`GraphStage.scala:1010`).
  #[must_use]
  pub fn is_closed_out(&self, outlet: OutletId) -> bool {
    self.connections[self.out_connections[outlet.index()]].port_state().out_closed
  }

  /// Returns `true` when `inlet` has a delivered element ready to `grab` (`GraphStage.scala:813`).
  #[must_use]
  pub fn is_available_in(&self, inlet: InletId) -> bool {
    let conn = &self.connections[self.in_connections[inlet.index()]];
    conn.port_state().phase == PortPhase::InReady && conn.has_available_element()
  }

  /// Returns `true` when `inlet` has been pulled and not yet received an element.
  #[must_use]
  pub fn has_been_pulled(&self, inlet: InletId) -> bool {
    let ps = self.connections[self.in_connections[inlet.index()]].port_state();
    !ps.in_closed && ps.phase != PortPhase::InReady
  }

  /// Returns `true` when `inlet` is closed.
  #[must_use]
  pub fn is_closed_in(&self, inlet: InletId) -> bool {
    self.connections[self.in_connections[inlet.index()]].port_state().in_closed
  }

  pub(crate) fn is_inlet_cancel_deferred(&self, inlet: InletId) -> bool {
    self.deferred_cancels.iter().any(|cancellation| cancellation.inlet() == inlet.index() && cancellation.is_pending())
  }

  /// Consumes the delivered element and calls `inspect` with a borrow of the original value.
  ///
  /// Use this when a source may carry a shared actor message whose payload cannot be moved out.
  /// Returns `None` when no element is available on the inlet.
  pub fn grab_with<R>(&mut self, inlet: InletId, inspect: impl FnOnce(&dyn Any) -> R) -> Option<R> {
    let slot = self.grab_any(inlet)?;
    let seen = match slot.downcast_ref::<SharedSourceMessage>() {
      | Some(shared) => shared.0.inspect_payload(inspect),
      | None => inspect(slot.as_ref()),
    };
    release(slot);
    Some(seen)
  }

  /// Grabs the type-erased delivered element from `inlet`.
  pub fn grab_any(&mut self, inlet: InletId) -> Option<Box<dyn Any + Send>> {
    let conn_id = self.in_connections[inlet.index()];
    self.connections[conn_id].take_delivered_slot().map(Self::unshared)
  }

  /// Like [`grab_any`](Self::grab_any), but leaves the element in the cell of `inlet`, which gets it
  /// back with [`release_payload`](Self::release_payload).
  pub(crate) fn grab_payload(&mut self, inlet: InletId) -> Option<ElementPayload> {
    match self.connections[self.in_connections[inlet.index()]].take_payload()? {
      | ElementPayload::Boxed(element) => Some(ElementPayload::Boxed(Self::unshared(element))),
      | cell => Some(cell),
    }
  }

  /// Drops the element that is still in `payload`, if any, and gives the cell back to `inlet`.
  pub(crate) fn release_payload(&mut self, inlet: InletId, payload: ElementPayload) {
    self.connections[self.in_connections[inlet.index()]].give_back(payload);
  }

  fn unshared(element: Box<dyn Any + Send>) -> Box<dyn Any + Send> {
    match element.downcast::<SharedSourceMessage>() {
      | Ok(shared) => {
        shared.0.try_into_erased_payload().unwrap_or_else(|message| Box::new(SharedSourceMessage(message)))
      },
      | Err(element) => element,
    }
  }

  fn enqueue_connection(&mut self, conn_id: usize) {
    if !self.connections[conn_id].is_queued() {
      self.connections[conn_id].set_queued(true);
      self.event_queue.push_back(conn_id);
    }
  }

  fn record_closed_port(&mut self) {
    let (next, trigger) = self.shutdown.complete_connection();
    *self.shutdown = next;
    if trigger {
      *self.pending_finalizations += 1;
    }
  }
}
