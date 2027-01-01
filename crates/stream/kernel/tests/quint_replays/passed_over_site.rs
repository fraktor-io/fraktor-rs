// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The places at which a stage, or a call of the user, passes a value of the user over and goes on with a signal.

use std::panic::{catch_unwind, AssertUnwindSafe};

use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_stream_kernel::kernel::{
  attributes::{Attributes, LogLevelsAttribute},
  dsl::Flow,
  error::StreamError,
  supervision::SupervisionDecider,
  traversal::NotUsed,
};
use serde::{Deserialize, Serialize};

use super::{
  buffer_owner::Line,
  marked_value::{Event, Journal, Marked, Seats},
  passed_over_answers, passed_over_messages, passed_over_operators, passed_over_ports, passed_over_supervised,
};

/// Behind the numbers of the three values.
pub(crate) const PLAIN: u32 = 3;

/// A place, named after the stage and what it does with the value. The comment names the values in their order.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
pub(crate) enum Site {
  /// `mapAsync` whose future is ready at once: the future.
  MapAsyncAnswers,
  /// The same with a future that is ready later.
  MapAsyncAnswersLater,
  /// `mapAsync` that resumes after a future which failed at once: the future and its error.
  MapAsyncSkips,
  /// The same with a future that fails later.
  MapAsyncSkipsLater,
  /// The same with a failure that waited behind another answer: the error.
  MapAsyncSkipsBehind,
  /// `mapAsync` that resumes after its function failed: the error.
  MapAsyncRefuses,
  /// As for `mapAsync`.
  UnorderedAnswers,
  UnorderedAnswersLater,
  UnorderedSkips,
  UnorderedSkipsLater,
  UnorderedRefuses,
  /// `mapAsyncPartitioned` whose future is ready at once: the future and its key.
  PartitionedAnswers,
  PartitionedAnswersLater,
  /// The same with a failure that is resumed: the future, its key and its error.
  PartitionedSkips,
  /// Its partitioner fails and is resumed: the element and the error.
  PartitionedRefuses,
  /// Its partitioner fails: the element.
  PartitionedFails,
  /// `ask` that gets a reply of another type: the reply. It needs the feature `blocking-api`.
  AskMismatch,
  /// `ask` that resumes after the target has replied with a failure: the error. It needs the same feature.
  AskSkips,
  /// `Source.future` whose future is ready before anybody asks for its element: the future.
  FutureAnswers,
  /// The same with a future that may have no element.
  FutureMayAnswer,

  /// `Source.actorRef` that sends a clone of the message on: the message.
  ActorGives,
  /// The same without demand and without a buffer.
  ActorLeavesOut,
  /// The message that ends `Source.actorRef` behind an element that waits.
  ActorDrains,
  /// The same with `Source.actorRefWithBackpressure`.
  AckActorGives,
  AckActorDrains,
  /// `Sink.actorRefWithBackpressure` that gets a reply which is not its acknowledgement.
  AckSinkIgnores,
  /// An element that the partitioner of a `PartitionHub` leaves out.
  PartitionLeavesOut,
  /// The same with a partitioner that fails, or that names a consumer which does not exist.
  PartitionRefuses,
  PartitionUnknown,
  /// The key of an element for an open substream of `groupBy`.
  GroupGives,
  /// The key of a substream that waited too long for its consumer.
  GroupForgets,
  /// An element that waits in the inner source which `switchMap` leaves for the next one.
  SwitchLeaves,
  /// The latest element of an input of `zipLatestWith`, which the next one replaces.
  LatestReplaces,

  /// `BoundedSourceQueue.fail` on a queue that is done: the error.
  QueueFailsTwice,
  /// `Source.queue` that is cancelled: the cause.
  QueueSourceLeft,
  /// `Sink.queue` whose pull nobody waits for: the element.
  QueueSinkForgotten,
  /// `Source.maybe` that is completed again, with an element or a failure.
  MaybeSucceedsTwice,
  MaybeFailsTwice,
  /// A kill switch that has shut down and aborts: the error.
  SwitchAbortsTwice,
  /// `AsyncCallback` whose stage is gone: the event.
  CallbackGone,
  /// The same with a feedback.
  FeedbackGone,
  /// An event that reaches a stage which has just stopped.
  CallbackStopped,
  /// A stage that asks for an element, or cancels, with one that it has not grabbed.
  UngrabbedPull,
  UngrabbedCancel,
  /// A stage that cancels an upstream which has completed: the cause.
  LateCancel,
  /// An element for an outlet without demand.
  PushRefused,
  /// The same for the outlet of a substream.
  SubstreamRefused,
  /// An element that is grabbed with another type, or is only looked at.
  GrabMismatch,
  GrabWith,
  /// A stage actor that gets a new behaviour, from the stage or from its own behaviour: the old one.
  ActorBecomes,
  ActorBecomesInside,

  /// `batch` whose cost function fails and is resumed: the element and the error.
  BatchSkips,
  /// The same with a restart: the element, the error and the aggregate.
  BatchRestarts,
  /// Its cost function fails for the element that waits: the element and the error.
  BatchSkipsPending,
  /// Its seed fails behind the end of the upstream: the error.
  BatchSkipsLast,
  /// `expand` whose function fails: the error.
  ExpandSkips,
  /// `expand` whose iterator fails: the error and the iterator.
  ExpandIteratorFails,
  /// `expand` with an iterator that goes on, which the next element replaces.
  ExpandReplaces,
  /// `expand` with an iterator that ends.
  ExpandEnds,
  /// `extrapolate` that turns its element into an iterator, or replaces it by the next one.
  ExtrapolateSeed,
  ExtrapolateReplaces,
  /// The iterator of `extrapolate` at its end.
  ExtrapolateEnds,
  /// `groupedAdjacentBy` whose cost function fails and is restarted: the element, the error and the group.
  AdjacentRestarts,
  /// Its key function fails and is resumed: the element and the error.
  AdjacentSkips,
  /// The key before the last one.
  AdjacentKey,
  /// The key of an element that is too heavy for a group.
  AdjacentHeavy,
  /// `statefulMapConcat` that restarts: the error, the accumulator and the iterator.
  StatefulRestarts,
  /// The iterator before the last one.
  StatefulReplaces,
  /// `statefulMapConcat` with an iterator that ends without having said so before.
  StatefulEnds,
  /// `mapConcat` whose function fails and is resumed: the error.
  ConcatSkips,
  /// `mapConcat` with an iterator that is empty.
  ConcatExhausted,
  /// `aggregateWithBoundary` whose function fails, or whose `harvest` fails at the end: the error.
  AggregateSkips,
  AggregateSkipsLast,
  /// A sink with a function that fails and is resumed: the error.
  ForeachSkips,
  /// The same with a decider that fails too.
  ForeachStops,
  /// The sink of a substream that cannot be materialized: the error.
  SubstreamSkips,
  /// `wireTap` whose function fails: the error and the function.
  TapDetached,
  /// A source behind another one whose element fails and is skipped, or restarts the source: the error.
  IterableSkips,
  IterableRestarts,
  /// A source with an iterator that fails: the error, and the iterator if it is created again.
  IteratorSkips,
  IteratorRestarts,
  /// The same with an iterator that is not created at first: the error.
  IteratorCreatedAgain,
  /// `recoverWith`: the failure and the source that takes over.
  RecoverSwitches,
  /// The iterator of that source at its end.
  RecoverEnds,
  /// The source that takes over is a future which is ready at once, or later: the future.
  RecoverAnswers,
  RecoverAnswersLater,
  /// An operator of a flow with context whose function fails and is resumed: the error.
  ContextSkips,
  /// Such operators that leave a pair out: the element and the context, or the context alone.
  ContextFilters,
  ContextDrops,
  ContextDropsWhile,
  ContextCollects,
  ContextCollectsFirst,
  ContextCollectsWhile,
  /// `dropRepeated` with context: the element before, and the context of the pair that is left out.
  ContextRepeats,
  /// `splitWhen` whose predicate fails and is resumed: the element and the error.
  SplitSkips,
  /// `splitWhen` whose upstream fails before the substream has read its first element.
  SplitFails,
  /// `splitAfter` whose predicate fails for the first element.
  SplitRefuses,
  /// An element for a substream that has been cancelled, in it and at its end.
  SplitLeft,
  SplitLeftAtEnd,
  /// A substream that is cancelled with an error, which is resumed: the error.
  SplitLeaves,

  /// An operator that gives the element to its function, which fails and is resumed: the error.
  MapSkips,
  CollectSkips,
  ScanSkips,
  ZipWithSkips,
  ZipWithNSkips,
  /// `scanAsync` whose function fails, or whose future does.
  ScanAsyncRefuses,
  ScanAsyncSkips,
  /// An operator that shows the element to its function, which fails and is resumed: the element and the error.
  FilterSkips,
  TakeWhileSkips,
  LimitWeightedSkips,
  LogSkips,
  LogWithMarkerSkips,
  DoOnFirstSkips,
  ThrottleSkips,
  GroupSkips,
  /// The junction `Partition`.
  JunctionSkips,
  /// `doOnFirst` that restarts.
  DoOnFirstRestarts,
  /// An element that `filter` leaves out, that ends `takeWhile`, or that is too heavy for `limitWeighted`.
  FilterLeavesOut,
  TakeWhileEnds,
  LimitWeightedEnds,
  /// A source with an iterator that is not created, which ends it: the error.
  IteratorEnds,
  /// `unfoldResourceAsync` whose read fails, and that reads on, or opens the resource again: the error.
  ResourceSkips,
  ResourceRestarts,
}

/// What comes behind the value.
#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
pub(crate) enum Signal {
  /// Nothing has come.
  #[default]
  Unheard,
  /// The upstream is asked for an element.
  Demand,
  /// The downstream gets an element.
  Element,
  /// The downstream hears of a failure.
  Failure,
  /// The downstream hears of the end.
  Completion,
  /// The upstream is cancelled.
  Cancellation,
  /// The call returns, or its future is resolved.
  Answer,
  /// The panic of a destructor in place of one of them.
  Panic,
}

impl Signal {
  fn of_error(error: &StreamError, signal: Self) -> Self {
    if error.to_string().contains("the destructor of") {
      Self::Panic
    } else {
      signal
    }
  }
}

/// What the decider of the user says.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Deciding {
  /// The answer that the site is named after.
  Answers,
  /// `Restart`, also where the site is named after `Resume`.
  Restarts,
  /// It fails as well, which ends the stage (`Ops.scala:75-80`).
  Fails,
}

impl Deciding {
  pub(crate) fn resuming(self) -> Attributes {
    match self {
      | Self::Answers => resuming(),
      | Self::Restarts => restarting(),
      | Self::Fails => undecided(),
    }
  }

  pub(crate) fn restarting(self) -> Attributes {
    match self {
      | Self::Answers | Self::Restarts => restarting(),
      | Self::Fails => undecided(),
    }
  }
}

/// What comes behind the values, and what their destructors have written down until then.
pub(crate) struct Heard {
  pub(crate) signal: Signal,
  pub(crate) events: Vec<Event>,
  /// The failure that the downstream hears, or the cause with which the upstream is cancelled.
  pub(crate) cause: Option<String>,
}

impl Heard {
  pub(crate) fn new(signal: Signal, journal: &Journal) -> Self {
    Self { signal, events: journal.events(), cause: None }
  }

  /// `call` answers unless a destructor panics in it.
  pub(crate) fn answered(journal: &Journal, call: impl FnOnce() -> bool) -> Self {
    let signal = match catch_unwind(AssertUnwindSafe(call)) {
      | Ok(true) => Signal::Answer,
      | Ok(false) => Signal::Unheard,
      | Err(_) => Signal::Panic,
    };
    Self::new(signal, journal)
  }
}

/// Passes the values over, and returns what comes behind them.
pub(crate) type End = Box<dyn FnOnce() -> Heard>;

impl Line {
  /// What the neighbours of the stage have heard. The receiver had got `got` elements before.
  pub(crate) fn heard(&self, got: usize) -> Heard {
    let cause = self.receiver.sight().failure.as_ref().map(ToString::to_string);
    let cause = cause.or_else(|| self.sender.sight().cancel_cause.as_ref().map(ToString::to_string));
    Heard { cause, ..Heard::new(self.signal(got), &self.journal) }
  }

  fn signal(&self, got: usize) -> Signal {
    let (receiver, sender) = (self.receiver.sight(), self.sender.sight());
    if let Some(error) = &receiver.failure {
      Signal::of_error(error, Signal::Failure)
    } else if receiver.input_end == Some("completed") {
      Signal::Completion
    } else if sender.output_end == Some("cancelled") {
      sender.cancel_cause.as_ref().map_or(Signal::Cancellation, |cause| Signal::of_error(cause, Signal::Cancellation))
    } else if receiver.got > got {
      Signal::Element
    } else if sender.asked {
      Signal::Demand
    } else {
      Signal::Unheard
    }
  }

  /// Runs `flow` between the sender and the receiver, which has asked for an element.
  pub(crate) fn asking(journal: &Journal, flow: Flow<u32, u32, NotUsed>, attributes: Attributes) -> Self {
    let mut line = Self::new(journal);
    line.run(line.source().via(flow), attributes);
    line.ask();
    line
  }

  /// Sends `number`, and returns what is heard behind it.
  pub(crate) fn hear_behind(mut self, number: u32) -> Heard {
    let got = self.receiver.sight().got;
    self.send(number);
    self.heard(got)
  }

  /// Asks for an element, and returns what is heard behind that.
  pub(crate) fn hear_after_asking(mut self) -> Heard {
    let got = self.receiver.sight().got;
    self.ask();
    self.heard(got)
  }
}

pub(crate) fn resuming() -> Attributes {
  Attributes::supervision_strategy(SupervisionDecider::resuming()).and(&unlogged())
}

/// Without a log of the errors, which would be the last owner of them.
fn unlogged() -> Attributes {
  Attributes::none().and_attribute(LogLevelsAttribute::new(LogLevel::Off, LogLevel::Off, LogLevel::Off))
}

pub(crate) fn restarting() -> Attributes {
  Attributes::supervision_strategy(SupervisionDecider::restarting()).and(&unlogged())
}

/// A decider that fails too.
pub(crate) fn undecided() -> Attributes {
  Attributes::supervision_strategy(SupervisionDecider::new(|_| panic!("the decider"))).and(&unlogged())
}

/// The error of the user with the value `number`.
pub(crate) fn error(seats: &Seats, number: u32) -> StreamError {
  StreamError::from_error(seats.failure(number))
}

/// An iterator with a value of the user in it.
pub(crate) struct Holding<I> {
  pub(crate) items: I,
  pub(crate) _held: Marked,
}

impl<I: Iterator> Iterator for Holding<I> {
  type Item = I::Item;

  fn next(&mut self) -> Option<I::Item> {
    self.items.next()
  }

  fn size_hint(&self) -> (usize, Option<usize>) {
    self.items.size_hint()
  }
}

/// Brings `site` to the point before it passes its values over.
pub(crate) fn reach(site: Site, deciding: Deciding, seats: &Seats, journal: &Journal) -> End {
  passed_over_answers::reach(site, deciding, seats, journal)
    .or_else(|| passed_over_messages::reach(site, seats, journal))
    .or_else(|| passed_over_ports::reach(site, seats, journal))
    .or_else(|| passed_over_operators::reach(site, deciding, seats, journal))
    .or_else(|| passed_over_supervised::reach(site, deciding, seats, journal))
    .unwrap_or_else(|| panic!("this build does not have {site:?}"))
}
