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

//! Replays `specs/boundary/sink_value_clone_boundary.qnt` on the `SinkValue` of a running `Sink.head`, whose element
//! has a `Clone` that stops in the middle and asks the same handle what the spec says (#3842). A poll stops the same way
//! between its look at the handle and its read, where it drops its waker.

use std::{
  future::Future,
  panic::{catch_unwind, resume_unwind, AssertUnwindSafe},
  pin::pin,
  sync::mpsc::{channel, Receiver, RecvTimeoutError, Sender},
  task::{Context, Poll, Waker},
  thread,
  time::Duration,
};

use fraktor_stream_kernel::kernel::operators::{
  basic_sources_sinks::{HeadSink, SinkValue},
  SinkStage,
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::{
  curious_element::{returns, CuriousElement, ElementBench, ElementHooks},
  drive::dilated,
  drop_waker::waker_with_drop,
  mbt_support_test::{assert_rejects_mutants, pick, replay_mbt, Mutant},
};

const SPEC: &str = "specs/boundary/sink_value_clone_boundary.qnt";

const RUNS: &[(&str, usize)] = &[
  ("cloneAsksForCompletionTest", 6),
  ("cloneInsideAPollAsksForCompletionTest", 6),
  ("cloneReadsTheValueTest", 9),
  ("cloneTakesTheValueTest", 9),
  ("otherThreadAsksMeanwhileTest", 9),
  ("cloneUnwindsTest", 8),
  ("otherThreadTakesMeanwhileTest", 8),
  ("cloneUnwindsBeforeATakeTest", 6),
  ("pollKeepsWhatItSawTest", 7),
  ("pollTakesWhatItSawTest", 8),
];

const COMPLETION: &str = "pure def completionOf(s: State): Answer = if (s.place == Pending)";
const INSIDE_READ: &str = "pure def insideReadOf(s: State, by: Read): Answer = if (s.place == Ready) Element else";
const TAKE: &str = "pure def takenFrom(s: State): Answer = if (s.place == Ready)";
const NOTHING: &str = "pure def nothingFor(s: State, by: Read): Answer = match by {";

const MUTANTS: &[Mutant<'_>] = &[
  // The bug of #3842: the handle answers only when the `Clone` has let go of its lock.
  Mutant {
    name: "BugTheCloneRunsUnderTheLock",
    run: "cloneAsksForCompletionTest",
    edits: &[(
      COMPLETION,
      "pure def completionOf(s: State): Answer = if (s.cloning) Waits else if (s.place == Pending)",
    )],
    violates: ("completionNeverWaits", "asksCompletionOf"),
    diverges: r#"cloneAsksForCompletionTest step 4 AsksCompletion.answer: expected {"tag":"Waits"}, got {"tag":"IsCompleted"}"#,
  },
  // A reader that takes the value out of the handle and puts it back.
  Mutant {
    name: "BugTheRunningCloneHidesTheCompletion",
    run: "otherThreadAsksMeanwhileTest",
    edits: &[(COMPLETION, "pure def completionOf(s: State): Answer = if (s.place == Pending or s.cloning)")],
    violates: ("completionStays", "asksCompletionOf"),
    diverges: r#"otherThreadAsksMeanwhileTest step 3 AsksCompletion.answer: expected {"tag":"IsOpen"}, got {"tag":"IsCompleted"}"#,
  },
  // What a bare `LendCell` does.
  Mutant {
    name: "BugANestedReadWaitsForItself",
    run: "cloneReadsTheValueTest",
    edits: &[(INSIDE_READ, "pure def insideReadOf(s: State, by: Read): Answer = if (s.place == Ready) Waits else")],
    violates: ("insideNeverWaits", "readsInside"),
    diverges: r#"cloneReadsTheValueTest step 3 ReadsInside.answer: expected {"tag":"Waits"}, got {"tag":"Element"}"#,
  },
  Mutant {
    name: "BugANestedReadFindsNothing",
    run: "cloneReadsTheValueTest",
    edits: &[(INSIDE_READ, "pure def insideReadOf(s: State, by: Read): Answer = if (s.place == Ready) NoElement else")],
    violates: ("valueIsNotLost", "readsInside"),
    diverges: r#"cloneReadsTheValueTest step 3 ReadsInside.answer: expected {"tag":"NoElement"}, got {"tag":"Element"}"#,
  },
  Mutant {
    name: "BugATakenValueIsReadAgain",
    run: "cloneTakesTheValueTest",
    edits: &[(INSIDE_READ, "pure def insideReadOf(s: State, by: Read): Answer = if (s.place != Pending) Element else")],
    violates: ("takenValueStaysAway", "readsInside"),
    diverges: r#"cloneTakesTheValueTest step 5 ReadsInside.answer: expected {"tag":"Element"}, got {"tag":"Gone"}"#,
  },
  Mutant {
    name: "BugTheHandleKeepsATakenElement",
    run: "cloneTakesTheValueTest",
    edits: &[("pure def leftOf(s: State): int = if (s.place == Taken) 0 else", "pure def leftOf(s: State): int =")],
    violates: ("nobodyKeepsATakenElement", "pollReads"),
    diverges: "cloneTakesTheValueTest step 7 CloneReturns.live: expected 1, got 0",
  },
  Mutant {
    name: "BugAnUnwindingCloneLosesTheElement",
    run: "cloneUnwindsTest",
    edits: &[(
      "moves(cloneEnded(state, Unwound), CloneUnwinds)",
      "moves({ ...cloneEnded(state, Unwound), seen: { ...cloneEnded(state, Unwound).seen, live: 0 } }, CloneUnwinds)",
    )],
    violates: ("nobodyKeepsATakenElement", "cloneUnwinds"),
    diverges: "cloneUnwindsTest step 4 CloneUnwinds.live: expected 0, got 1",
  },
  // The value goes with the one who takes it, though a poll has seen it.
  Mutant {
    name: "BugATakeLosesTheValueThatAPollSaw",
    run: "pollKeepsWhatItSawTest",
    edits: &[
      (
        "answer: Element, live: leftOf(state)",
        "answer: if (state.place == Taken) Gone else Element, live: leftOf(state)",
      ),
      ("endsRead(state.contract, Element)", "endsRead(state.contract, if (state.place == Taken) Gone else Element)"),
    ],
    violates: ("valueIsNotLost", "pollReads"),
    diverges: r#"pollKeepsWhatItSawTest step 5 PollReads.answer: expected {"tag":"Gone"}, got {"tag":"Element"}"#,
  },
  // A take that waits until every reader has ended waits for the poll that it is in.
  Mutant {
    name: "BugATakeWaitsForThePollThatItIsIn",
    run: "pollTakesWhatItSawTest",
    edits: &[(TAKE, "pure def takenFrom(s: State): Answer = if (s.polling) Waits else if (s.place == Ready)")],
    violates: ("insideNeverWaits", "takesInside"),
    diverges: r#"pollTakesWhatItSawTest step 4 TakesInside.answer: expected {"tag":"Waits"}, got {"tag":"Element"}"#,
  },
  Mutant {
    name: "BugAWaitingTakeLeavesTheValueInTheHandle",
    run: "otherThreadTakesMeanwhileTest",
    edits: &[(NOTHING, "pure def nothingFor(s: State, by: Read): Answer = if (s.cloning) Element else match by {")],
    violates: ("takenValueStaysAway", "readsInside"),
    diverges: r#"otherThreadTakesMeanwhileTest step 4 ReadsInside.answer: expected {"tag":"Element"}, got {"tag":"NoElement"}"#,
  },
];

type Head = SinkValue<CuriousElement>;

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag", content = "value")]
enum Answer {
  NotAsked,
  Clones,
  Sees,
  IsOpen,
  IsCompleted,
  Element,
  NoElement,
  NotYet,
  Gone,
  Waits,
  Unwound,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum Asker {
  Inside,
  Outside,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum Read {
  Value,
  Poll,
}

/// A call of the handle.
#[derive(Clone, Copy)]
enum Ask {
  Completion,
  Read(Read),
  Take,
}

impl Ask {
  /// Makes the call, and drops the element that it gives.
  fn of(self, head: &Head) -> Answer {
    match self {
      | Self::Completion if head.is_completed() => Answer::IsCompleted,
      | Self::Completion => Answer::IsOpen,
      | Self::Read(Read::Value) => Self::element(head.value().map(|outcome| outcome.is_ok())),
      | Self::Take => Self::element(head.take_value().map(|outcome| outcome.is_ok())),
      | Self::Read(Read::Poll) => Self::poll(head, Waker::noop()),
    }
  }

  fn poll(head: &Head, waker: &Waker) -> Answer {
    match pin!(head.clone()).poll(&mut Context::from_waker(waker)) {
      | Poll::Pending => Answer::NotYet,
      | Poll::Ready(Ok(_)) => Answer::Element,
      | Poll::Ready(Err(error)) => {
        assert_eq!(error.to_string(), "the sink value was already taken", "the spec has no such failure");
        Answer::Gone
      },
    }
  }

  fn element(succeeded: Option<bool>) -> Answer {
    succeeded.map_or(Answer::NoElement, |ok| {
      assert!(ok, "the sink does not fail");
      Answer::Element
    })
  }
}

/// What the spec lets the running `Clone`, or the stopped poll, do next. It returns when nobody tells it anything any more.
enum Order {
  Ask(Ask),
  Return,
  Unwind,
}

/// Says that it has `arrived` in the code of the user, and does there what the spec says.
fn follow_orders(arrived: Answer, head: &Head, orders: &Receiver<Order>, answers: &Sender<Answer>) {
  answers.send(arrived).expect("the replay waits for the arrival");
  while let Ok(order) = orders.recv() {
    match order {
      | Order::Ask(ask) => answers.send(ask.of(head)).expect("the replay waits for the answer"),
      | Order::Return => return,
      | Order::Unwind => resume_unwind(Box::new("the clone of the user fails")),
    }
  }
}

/// The answer that comes in time, or `Waits`.
fn awaited(answers: &Receiver<Answer>, limit: Duration) -> Answer {
  match answers.recv_timeout(dilated(limit)) {
    | Ok(answer) => answer,
    | Err(RecvTimeoutError::Timeout) => Answer::Waits,
    | Err(RecvTimeoutError::Disconnected) => panic!("the caller is gone without an answer"),
  }
}

/// Makes the call `ask` on a thread of its own.
fn call(head: &Head, ask: impl FnOnce(&Head) -> Answer + Send + 'static) -> Receiver<Answer> {
  let (answer, answered) = channel();
  let head = head.clone();
  thread::spawn(move || {
    let outcome = catch_unwind(AssertUnwindSafe(|| ask(&head)));
    drop(head);
    answer.send(outcome.unwrap_or(Answer::Unwound))
  });
  answered
}

const LONG: Duration = Duration::from_secs(5);
/// How long a call that has to wait is watched.
const SHORT: Duration = Duration::from_millis(50);

/// A read on a thread of its own that has stopped in the code of the user: in `Clone`, or in the drop of a waker.
struct StoppedRead {
  orders: Sender<Order>,
  answers: Receiver<Answer>,
  outer: Receiver<Answer>,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
struct Seen {
  answer: Answer,
  other: Answer,
  live: usize,
}

struct CloneBench {
  hooks: ElementHooks,
  stream: ElementBench,
  head: Head,
  stopped: Option<StoppedRead>,
  waiting: Option<Receiver<Answer>>,
  answer: Answer,
  other: Answer,
}

impl CloneBench {
  fn start() -> Self {
    let (stream, head) = ElementBench::sink(|input, cx| HeadSink::new().create_logic_and_materialized_value(input, cx));
    let (answer, other) = (Answer::NotAsked, Answer::NotAsked);
    Self { hooks: ElementHooks::default(), stream, head, stopped: None, waiting: None, answer, other }
  }

  fn play(&mut self, step: &dyn StepView) {
    self.answer = match step.action_taken() {
      | "StageCompletes" => {
        self.stream.push(self.hooks.element());
        Answer::NotAsked
      },
      | "AsksCompletion" => match pick(step, "asker") {
        | Asker::Inside => self.ask_inside(Ask::Completion),
        | Asker::Outside => self.ask_outside(Ask::Completion),
      },
      | "ReadsNothing" => self.ask_outside(Ask::Read(pick(step, "by"))),
      | "TakesOutside" => self.ask_outside(Ask::Take),
      | "CloneStarts" => self.start_clone(pick(step, "by")),
      | "ReadsInside" => self.ask_inside(Ask::Read(pick(step, "by"))),
      | "TakesInside" => self.ask_inside(Ask::Take),
      | "OtherReads" => {
        self.call_from_another_thread(Ask::Read(Read::Value));
        self.answer
      },
      | "OtherTakes" => {
        self.call_from_another_thread(Ask::Take);
        // The other thread waits for the clone at the earliest when it has emptied the handle.
        while self.ask_inside(Ask::Read(Read::Value)) == Answer::Element {
          thread::yield_now();
        }
        self.answer
      },
      | "PollSees" => self.stop_poll(),
      | "CloneReturns" | "PollReads" => self.end_read(Order::Return),
      | "CloneUnwinds" => self.end_read(Order::Unwind),
      | other => panic!("the driver does not know the action `{other}`"),
    };
  }

  fn ask_outside(&self, ask: Ask) -> Answer {
    let head = self.head.clone();
    returns(move || ask.of(&head)).unwrap_or(Answer::Waits)
  }

  fn call_from_another_thread(&mut self, ask: Ask) {
    let waiting = call(&self.head, move |head| ask.of(head));
    self.other = awaited(&waiting, SHORT);
    self.waiting = Some(waiting);
  }

  fn start_clone(&mut self, by: Read) -> Answer {
    let ((orders, told), (answer, answers)) = (channel(), channel());
    let inner = self.head.clone();
    self.hooks.on_clone(move || follow_orders(Answer::Clones, &inner, &told, &answer));
    let outer = call(&self.head, move |head| Ask::Read(by).of(head));
    self.stop(StoppedRead { orders, answers, outer })
  }

  /// The poll has seen the value when it drops its waker, and has not read it yet.
  fn stop_poll(&mut self) -> Answer {
    let ((orders, told), (answer, answers)) = (channel(), channel());
    let inner = self.head.clone();
    let waker = waker_with_drop(move || follow_orders(Answer::Sees, &inner, &told, &answer));
    let outer = call(&self.head, move |head| Ask::poll(head, &waker));
    self.stop(StoppedRead { orders, answers, outer })
  }

  fn stop(&mut self, read: StoppedRead) -> Answer {
    let arrived = awaited(&read.answers, LONG);
    self.stopped = Some(read);
    arrived
  }

  fn ask_inside(&self, ask: Ask) -> Answer {
    let read = self.stopped.as_ref().expect("a read has stopped");
    read.orders.send(Order::Ask(ask)).expect("the read listens");
    awaited(&read.answers, LONG)
  }

  fn end_read(&mut self, order: Order) -> Answer {
    let read = self.stopped.take().expect("a read has stopped");
    read.orders.send(order).expect("the read listens");
    let answer = awaited(&read.outer, LONG);
    if let Some(waiting) = self.waiting.take() {
      self.other = awaited(&waiting, LONG);
    }
    answer
  }

  fn seen(&self) -> Seen {
    Seen { answer: self.answer, other: self.other, live: self.hooks.live() }
  }
}

#[derive(Default)]
struct Cloned(Option<CloneBench>);

impl ReplayDriver for Cloned {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state", "seen"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    if step.action_taken() == "Init" {
      self.0 = Some(CloneBench::start());
      return Ok(());
    }
    self.0.as_mut().expect("Init comes first").play(step);
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.0.as_ref().expect("Init comes first").seen())
  }
}

impl Driver for Cloned {
  type State = Seen;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Cloned> for Seen {
  fn from_driver(driver: &Cloned) -> QuintResult<Self> {
    driver.observe_state()
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn sink_value_clone_replays_the_runs() {
  replay_mbt(SPEC, RUNS, Cloned::default);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn sink_value_clone_rejects_the_mutants() {
  assert_rejects_mutants(SPEC, MUTANTS, Cloned::default);
}
