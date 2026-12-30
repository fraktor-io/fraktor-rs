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

//! One supervised operator of `FlowWithContext` in a running stream, for the specs that state what its
//! two neighbours see.

use std::sync::{Arc, Mutex};

use fraktor_stream_kernel::kernel::{
  async_time::FlowWithContext,
  attributes::Attributes,
  dsl::{Flow, Sink, Source},
  graph_ops::GraphFragment,
  shape::{Inlet, Outlet},
  supervision::SupervisionDecider,
  traversal::NotUsed,
};
use fraktor_testkit_itf::replay::StepView;
use serde::{Deserialize, Serialize};

use crate::{
  mbt_support_test::pick,
  port_user::{Act, PortUser},
  resting_system::RestingSystem,
};

/// The sender gives one number, `context * CONTEXT + element`.
pub(crate) const CONTEXT: u32 = 10;

/// The flow that an operator is appended to.
pub(crate) type Numbers = FlowWithContext<u32, u32, u32>;

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
pub(crate) enum Strategy {
  Stop,
  Resume,
  Restart,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
pub(crate) enum Sender {
  Sending,
  Completed,
  Cancelled,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
pub(crate) enum Receiver {
  Receiving,
  GotCompletion,
  GotCallbackFailure,
  GotLimitFailure,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub(crate) struct Pair {
  pub(crate) element: u32,
  pub(crate) context: u32,
}

/// What the two neighbours of the operator see.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub(crate) struct Seen {
  pub(crate) asked: bool,
  pub(crate) got: Vec<Pair>,
  pub(crate) sender: Sender,
  pub(crate) receiver: Receiver,
}

/// A running stream of one supervised operator, between a sender and a receiver that a spec moves.
pub(crate) struct SupervisedBench {
  system: RestingSystem,
  sender: PortUser,
  receiver: PortUser,
  given: u32,
  completed: bool,
  got: Arc<Mutex<Vec<Pair>>>,
  failure: Arc<Mutex<Option<String>>>,
}

impl SupervisedBench {
  /// Starts a stream whose only operator is the one that `operator` appends, under `strategy`.
  pub(crate) fn start(system: RestingSystem, strategy: Strategy, operator: impl FnOnce(Numbers) -> Numbers) -> Self {
    let numbers =
      FlowWithContext::as_source_with_context(|number: &u32| number / CONTEXT).map(|number| number % CONTEXT);
    Self::start_flow(system, strategy, operator(numbers).as_flow())
  }

  /// Starts a stream of `supervised`, which gets `context * CONTEXT + element`, under `strategy`.
  pub(crate) fn start_flow(
    system: RestingSystem,
    strategy: Strategy,
    supervised: Flow<u32, (u32, u32), NotUsed>,
  ) -> Self {
    let (sender, receiver) = (PortUser::default(), PortUser::default());
    let (got, failure) = (Arc::new(Mutex::new(Vec::new())), Arc::new(Mutex::new(None)));
    let decider = match strategy {
      | Strategy::Stop => SupervisionDecider::stopping(),
      | Strategy::Resume => SupervisionDecider::resuming(),
      | Strategy::Restart => SupervisionDecider::restarting(),
    };
    let flow = supervised.add_attributes(Attributes::supervision_strategy(decider));
    let (pairs, failures) = (got.clone(), failure.clone());
    let recorded = FlowWithContext::<(u32, u32), u32, u32>::identity()
      .map_error(move |error| {
        *failures.lock().expect("failure") = Some(error.to_string());
        error
      })
      .as_flow()
      .via(Flow::from_function(move |(element, context)| {
        pairs.lock().expect("pairs").push(Pair { element, context });
        element
      }));
    let source =
      Source::from_graph(GraphFragment::from_stage(sender.clone().stage((0, 1), |stage| Outlet::<u32>::new(stage, 0))));
    let sink =
      Sink::from_graph(GraphFragment::from_stage(receiver.clone().stage((1, 0), |stage| Inlet::<u32>::new(stage, 0))));
    source.via(flow).via(recorded).to(sink).run(&system.materializer).expect("a running stream");
    let mut bench = Self { system, sender, receiver, given: 0, completed: false, got, failure };
    bench.system.rest();
    bench
  }

  /// Plays one step of the spec behind `Start`.
  pub(crate) fn play(&mut self, step: &dyn StepView) {
    match step.action_taken() {
      | "ReceiverAsks" => self.receiver.act(Act::Ask),
      | "SenderGives" => {
        self.given += 1;
        self.sender.act(Act::Give(self.given * CONTEXT + pick::<u32>(step, "element")));
      },
      | "SenderGivesLast" => {
        self.given += 1;
        self.completed = true;
        let last = self.given * CONTEXT + pick::<u32>(step, "element");
        self.sender.act(Act::All(vec![Act::Give(last), Act::Complete]));
      },
      | "SenderCompletes" => {
        self.completed = true;
        self.sender.act(Act::Complete);
      },
      | "Idle" => {},
      | other => panic!("the driver does not know the action `{other}`"),
    }
    self.system.rest();
  }

  /// The number of runs of the actors on threads.
  pub(crate) fn pooled_runs(&self) -> usize {
    self.system.pooled_runs()
  }

  pub(crate) fn seen(&self) -> Seen {
    let (sender, receiver) = (self.sender.sight(), self.receiver.sight());
    Seen {
      asked: sender.asked && sender.output_end.is_none(),
      got: self.got.lock().expect("pairs").clone(),
      sender: match sender.output_end {
        | _ if self.completed => Sender::Completed,
        | None => Sender::Sending,
        | Some(_) => Sender::Cancelled,
      },
      receiver: match (receiver.input_end, self.failure.lock().expect("failure").as_deref()) {
        | (None, _) => Receiver::Receiving,
        | (Some("completed"), None) => Receiver::GotCompletion,
        | (Some("failed"), Some("limit of 1 reached")) => Receiver::GotLimitFailure,
        | (Some("failed"), Some(error)) if error.contains("the callback failed") => Receiver::GotCallbackFailure,
        | end => panic!("the spec has no such end: {end:?}"),
      },
    }
  }
}
