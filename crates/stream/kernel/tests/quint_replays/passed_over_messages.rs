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

//! The actors, the hubs, and the stages with several streams that pass a message, an element or a key over.

use std::{
  marker::PhantomData,
  sync::{Arc, Mutex},
  time::Duration,
};

use fraktor_actor_kernel::kernel::{actor::actor_ref::ActorRef, message::Message};
use fraktor_stream_kernel::kernel::{
  actor_interop::{
    ActorRefBackpressureSink, ActorRefBackpressureSource, ActorRefSource, CompletionMatcher, CompletionStrategy,
    FailureMatcher,
  },
  attributes::{Attributes, InputBufferAttribute},
  dsl::{Flow, Sink, Source},
  error::StreamError,
  graph_ops::GraphFragment,
  hub::partition::{ConsumerInfo, PartitionHub},
  operators::{flatten::FlattenStage, switch_map::SwitchStage, OverflowStrategy, SourceStage},
  substream::{source::SubSource, GroupByStage},
  traversal::{Keep, NotUsed},
};

use super::{
  buffer_owner::{counted, sink_of, Line, SourceGraph},
  marked_value::{Journal, Marked, Seats},
  passed_over_site::{End, Heard, Site, PLAIN},
  port_user::PortUser,
};

/// Longer than a substream waits for its consumer.
const LONG: Duration = Duration::from_secs(60);

/// A message whose clones have no value.
struct Letter {
  _value: Marked,
}

impl Letter {
  fn plain() -> Self {
    Self { _value: Marked::default() }
  }
}

impl Clone for Letter {
  fn clone(&self) -> Self {
    Self::plain()
  }
}

pub(crate) fn reach(site: Site, seats: &Seats, journal: &Journal) -> Option<End> {
  let end = match site {
    | Site::ActorGives | Site::ActorLeavesOut | Site::ActorDrains => actor(site, seats, journal),
    | Site::AckActorGives | Site::AckActorDrains => ack_actor(site, seats, journal),
    | Site::AckSinkIgnores => ack_sink(seats, journal),
    | Site::PartitionLeavesOut | Site::PartitionRefuses | Site::PartitionUnknown => partition(site, seats, journal),
    | Site::GroupGives => group_gives(seats, journal),
    | Site::GroupForgets => group_forgets(seats, journal),
    | Site::SwitchLeaves => switch_leaves(seats, journal),
    | Site::LatestReplaces => latest_replaces(seats, journal),
    | _ => return None,
  };
  Some(end)
}

fn tell(actor: &ActorRef, message: Message) {
  actor.tell(message, actor.no_sender());
}

/// The mark is the message that ends the source.
fn drains() -> CompletionMatcher {
  CompletionMatcher::new(|message| message.downcast_ref::<Marked>().map(|_| CompletionStrategy::Draining))
}

/// The first value, as the message that ends the source or as an element.
fn message(drains: bool, seats: &Seats) -> Message {
  let value = seats.take(0);
  if drains {
    Message::new(value)
  } else {
    Message::new(Letter { _value: value })
  }
}

/// Runs a source of letters in front of the receiver.
fn letters<S: SourceStage>(line: &mut Line, stage: S) -> S::Mat {
  let source = Source::from_graph(GraphFragment::from_stage(SourceGraph(stage, PhantomData::<fn(Letter)>)));
  line.run(source.via(counted()), Attributes::none())
}

fn actor(site: Site, seats: &Seats, journal: &Journal) -> End {
  let size = u32::from(site != Site::ActorLeavesOut);
  let (mut line, seats) = (Line::new(journal), seats.clone());
  let stage = ActorRefSource::<Letter>::new(drains(), FailureMatcher::empty(), size, OverflowStrategy::DropHead);
  let actor = letters(&mut line, stage);
  match site {
    | Site::ActorGives => line.ask(),
    | Site::ActorDrains => tell(&actor, Message::new(Letter::plain())),
    | _ => {},
  }
  line.system.rest();
  Box::new(move || {
    tell(&actor, message(site == Site::ActorDrains, &seats));
    line.system.rest();
    if site != Site::ActorGives {
      line.ask();
    }
    if site == Site::ActorLeavesOut {
      tell(&actor, Message::new(Letter::plain()));
      line.system.rest();
    }
    line.heard(0)
  })
}

fn ack_actor(site: Site, seats: &Seats, journal: &Journal) -> End {
  let (mut line, seats) = (Line::new(journal), seats.clone());
  let stage = ActorRefBackpressureSource::<Letter>::new(None, Message::new(0_u32), drains(), FailureMatcher::empty());
  let actor = letters(&mut line, stage);
  let drains = site == Site::AckActorDrains;
  if drains {
    tell(&actor, Message::new(Letter::plain()));
    line.system.rest();
  }
  Box::new(move || {
    tell(&actor, message(drains, &seats));
    line.system.rest();
    line.hear_after_asking()
  })
}

/// The buffer of the sink is full, so that it asks for the next element behind the reply that it waits for.
fn ack_sink(seats: &Seats, journal: &Journal) -> End {
  let (mut line, seats) = (Line::new(journal), seats.clone());
  let nobody =
    ActorRefSource::<Letter>::new(CompletionMatcher::empty(), FailureMatcher::empty(), 1, OverflowStrategy::DropHead);
  let target = letters(&mut line, nobody);
  let reference: Arc<Mutex<Option<ActorRef>>> = Arc::default();
  let slot = reference.clone();
  let stage = ActorRefBackpressureSink::<Marked>::new(
    target,
    |_, _| Message::new(Letter::plain()),
    move |sink| {
      *slot.lock().expect("a reference") = Some(sink.clone());
      Message::new(Letter::plain())
    },
    Some(0_u32),
    Message::new(Letter::plain()),
    |_| Message::new(Letter::plain()),
  );
  let one = Attributes::none().and_attribute(InputBufferAttribute::new(1, 1).expect("a size"));
  let sink = Seats::none().flow().to_mat(sink_of(stage), Keep::left).with_attributes(one);
  line.source().to(sink).run(&line.system.materializer).expect("a running stream");
  line.system.rest();
  line.send(PLAIN);
  Box::new(move || {
    let sink = reference.lock().expect("a reference").take().expect("a running sink");
    tell(&sink, Message::new(seats.take(0)));
    tell(&sink, Message::new(0_u32));
    line.system.rest();
    line.heard(0)
  })
}

fn partition(site: Site, seats: &Seats, journal: &Journal) -> End {
  let partitioner = move || {
    move |_: &ConsumerInfo<'_>, _: &Marked| match site {
      | Site::PartitionLeavesOut => Ok(None),
      | Site::PartitionUnknown => Ok(Some(99)),
      | _ => Err(StreamError::from_message("no partition")),
    }
  };
  let hub = PartitionHub::stateful(partitioner, 1, 4).expect("a hub").sink();
  let (mut line, source) = Line::into(journal, seats.flow().to_mat(hub, Keep::right));
  line.run(source.via(counted()), Attributes::none());
  // A hub that fails completes its consumers, and only the sender hears why.
  line.receiver = PortUser::default();
  Box::new(move || line.hear_behind(0))
}

/// The second element of a substream whose consumer has asked for it.
fn group_gives(seats: &Seats, journal: &Journal) -> End {
  let seats = seats.clone();
  let stage = GroupByStage::new(1, move |number: &u32| Ok(seats.first_key(0, *number)));
  let read =
    |group: SubSource<u32>| Source::from_graph(GraphFragment::from_stage(SourceGraph(group, PhantomData::<fn(u32)>)));
  let groups = Flow::from_function(|number: u32| number).via_stage(stage).via(Flow::from_function(read));
  let mut line =
    Line::asking(journal, groups.via_stage(FlattenStage::concat(1.try_into().expect("one"))), Attributes::none());
  line.send(PLAIN);
  line.ask();
  Box::new(move || line.hear_behind(0))
}

/// The value goes to the clone that the timer takes of the key, behind those for the consumer and for the open groups.
fn group_forgets(seats: &Seats, journal: &Journal) -> End {
  let seats = seats.clone();
  let stage = GroupByStage::new(1, move |_: &u32| Ok(seats.key(0, 2)));
  let groups = Flow::from_function(|number: u32| number).via_stage(stage).via(counted());
  let mut line = Line::asking(journal, groups, Attributes::none());
  line.send(PLAIN);
  line.ask();
  Box::new(move || {
    line.system.advance(LONG);
    line.hear_behind(PLAIN)
  })
}

/// Nobody asks for the element of the first source.
fn switch_leaves(seats: &Seats, journal: &Journal) -> End {
  let seats = seats.clone();
  let sources = Flow::from_function(move |number: u32| Source::single(number).via(seats.flow()));
  let mut line = Line::new(journal);
  let switch = SwitchStage::<Marked, NotUsed>::new();
  line.run(line.source().via(sources.via_stage(switch).via(counted())), Attributes::none());
  line.send(0);
  Box::new(move || line.hear_behind(PLAIN))
}

/// The clones of an element share its value, so that it goes with the one that the stage keeps.
fn latest_replaces(seats: &Seats, journal: &Journal) -> End {
  let seats = seats.clone();
  let latest = Flow::from_function(move |number: u32| Arc::new(seats.take(number)));
  let pairs = latest.zip_latest_with(Source::single(0_u32), false, |_, number| number);
  let mut line = Line::asking(journal, pairs, Attributes::none());
  line.send(0);
  line.ask();
  Box::new(move || line.hear_behind(PLAIN))
}

/// Cancels a substream whose key the stage has retired before. The value goes to a clone behind the one that it keeps.
pub(crate) fn cancels_a_forgotten_group(seats: &Seats, journal: &Journal) -> Heard {
  let seats = seats.clone();
  let stage = GroupByStage::new(1, move |_: &u32| Ok(seats.key(0, 4)));
  let left: Arc<Mutex<Option<SubSource<u32>>>> = Arc::default();
  let slot = left.clone();
  let keep = Flow::from_function(move |group: SubSource<u32>| {
    *slot.lock().expect("a group") = Some(group);
    0
  });
  let groups = Flow::from_function(|number: u32| number).via_stage(stage).via(keep);
  let mut line = Line::asking(journal, groups, Attributes::none());
  line.send(PLAIN);
  line.ask();
  line.system.advance(LONG);
  let group = left.lock().expect("a group").take().expect("an open group");
  let group = Source::<u32, _>::from_graph(GraphFragment::from_stage(SourceGraph(group, PhantomData::<fn(u32)>)));
  group.to(Sink::cancelled()).run(&line.system.materializer).expect("a running stream");
  line.system.rest();
  line.hear_behind(PLAIN)
}
