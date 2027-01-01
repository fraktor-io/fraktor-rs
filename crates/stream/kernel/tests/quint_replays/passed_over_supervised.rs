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

//! The operators that ask the supervision strategy about an error of the user, and the elements that they leave out.

use std::{
  marker::PhantomData,
  mem,
  panic::panic_any,
  sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex,
  },
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::logging::{LogLevel, LogMarker};
use fraktor_stream_kernel::kernel::{
  async_map::{ScanAsyncStage, StageFuture},
  async_time::throttle::{ThrottleMode, ThrottleStage},
  attributes::Attributes,
  dsl::{Flow, RunnableGraph, Sink, Source},
  error::StreamError,
  graph_ops::{
    junction::Partition,
    zip_unzip::{tuple_junction::ZipWith, ZipWithN},
    GraphDsl, GraphFragment, GraphStage,
  },
  operators::{
    lazy_future_unfold::UnfoldResourceSourceAsync, recover::RecoverSource, AccumulateStage, DoOnFirstStage, FlowStage,
    LogStage, LogWithMarkerStage, MapStage,
  },
  shape::{Inlet, Outlet},
  stage::{CreateContext, StageLogic},
  substream::{source::SubSource, GroupByStage, SplitStage},
  traversal::NotUsed,
};

use super::{
  buffer_owner::{counted, source_of, Line, SourceGraph, Typed},
  marked_value::{Journal, Marked, MarkedFailure, Seats},
  passed_over_operators::{numbers, pairs, Pair},
  passed_over_site::{error, Deciding, End, Site, PLAIN},
  port_user::{Act, PortUser},
};

pub(crate) fn reach(site: Site, deciding: Deciding, seats: &Seats, journal: &Journal) -> Option<End> {
  consuming(site, deciding, seats, journal)
    .or_else(|| showing(site, deciding, seats, journal))
    .or_else(|| leaving_out(site, seats, journal))
    .or_else(|| source(site, deciding, seats, journal))
}

/// A junction with one input and one output in the place of an operator.
struct Single<S>(S);

impl<S: GraphStage<Mat = NotUsed>> FlowStage for Single<S> {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    self.0.create_logic_and_materialized_value(vec![in_conn], vec![out_conn], cx)
  }
}

/// A function that gets the element, and fails for 0 with the first value.
fn failing(seats: &Seats) -> impl Fn(u32) -> Result<u32, MarkedFailure> + Send + Sync + 'static {
  let held = seats.clone();
  move |number| if number == 0 { Err(held.failure(0)) } else { Ok(number) }
}

/// A function that looks at the element, and fails for 0 with the second value.
fn refusing<T>(seats: &Seats, answer: T) -> impl Fn(&Pair) -> Result<T, MarkedFailure> + Send + Sync + 'static
where
  T: Clone + Send + Sync + 'static,
{
  let held = seats.clone();
  move |(number, _)| if *number == 0 { Err(held.failure(1)) } else { Ok(answer.clone()) }
}

/// Runs `stage` with the number and its value for each element.
fn paired<S: FlowStage<Mat = NotUsed>>(seats: &Seats, stage: S) -> Flow<u32, u32, NotUsed> {
  pairs(seats).via_stage(Typed(stage, PhantomData::<fn(Pair) -> Pair>)).via(counted())
}

fn consuming(site: Site, deciding: Deciding, seats: &Seats, journal: &Journal) -> Option<End> {
  let fails = failing(seats);
  let flow = match site {
    | Site::MapSkips => numbers().via_stage(MapStage::try_new(fails)),
    | Site::CollectSkips => numbers().try_collect(move |number| fails(number).map(Some)),
    | Site::ScanSkips => numbers().via_stage(AccumulateStage::try_scan(0, move |_, number| fails(number).map(drop))),
    | Site::ScanAsyncRefuses | Site::ScanAsyncSkips => {
      let scan = move |_, number| match fails(number).map_err(StreamError::from_error) {
        | Err(error) if site == Site::ScanAsyncRefuses => Err(error),
        | answer => Ok(async move { answer }),
      };
      numbers().via_stage(ScanAsyncStage::new(0, scan))
    },
    | Site::ZipWithNSkips => {
      let zip = ZipWithN::try_new(1, move |row: Vec<u32>| fails(row[0])).expect("a junction");
      numbers().via_stage(Typed(Single(zip), PhantomData::<fn(u32) -> u32>))
    },
    | Site::ZipWithSkips => return Some(zip_with(deciding, fails, journal)),
    | _ => return None,
  };
  let mut line = Line::asking(journal, flow, deciding.resuming());
  if matches!(site, Site::ScanSkips | Site::ScanAsyncRefuses | Site::ScanAsyncSkips) {
    // They send their zero first.
    line.ask();
  }
  Some(Box::new(move || line.hear_behind(0)))
}

/// The other input has enough elements.
fn zip_with(
  deciding: Deciding,
  fails: impl Fn(u32) -> Result<u32, MarkedFailure> + Send + Sync + 'static,
  journal: &Journal,
) -> End {
  let mut line = Line::new(journal);
  let mut builder = GraphDsl::new();
  let zip = builder.add(ZipWith::try_new(move |(number, _): (u32, u32)| fails(number)));
  let (left, right) = zip.inlets();
  let sent = builder.add(line.sender.clone().stage((0, 1), |stage| Outlet::<u32>::new(stage, 0)));
  let (others, _) = Source::from_vec(vec![PLAIN; 9]).graph().add_to(&mut builder).expect("a source");
  let received = builder.add(line.receiver.clone().stage((1, 0), |stage| Inlet::<u32>::new(stage, 0)));
  for (from, to) in [(sent, left), (others, right), (zip.out(), received)] {
    builder.connect(from, to).expect("free ports");
  }
  let mat = builder.not_used();
  let graph = RunnableGraph::from_graph(builder.build(mat).expect("a closed graph"));
  graph.with_attributes(deciding.resuming()).run(&line.system.materializer).expect("a running stream");
  line.system.rest();
  line.ask();
  Box::new(move || line.hear_behind(0))
}

fn showing(site: Site, deciding: Deciding, seats: &Seats, journal: &Journal) -> Option<End> {
  // Without an enabled level, `log` does not call its function.
  let on_element = Attributes::log_levels(LogLevel::Info, LogLevel::Off, LogLevel::Off);
  let held = seats.clone();
  let flow = match site {
    | Site::FilterSkips => pairs(seats).try_filter(refusing(seats, true)).via(counted()),
    | Site::TakeWhileSkips => pairs(seats).try_take_while(refusing(seats, true), false).via(counted()),
    | Site::LimitWeightedSkips => pairs(seats).try_limit_weighted(9, refusing(seats, 1)).via(counted()),
    | Site::LogSkips => {
      paired(seats, LogStage::try_with_extract("log", refusing(seats, 0)).with_attributes(on_element))
    },
    | Site::LogWithMarkerSkips => {
      let marker = |_: &Pair| Ok(LogMarker::new("marker"));
      let stage = LogWithMarkerStage::try_with_extract("log", marker, refusing(seats, 0));
      paired(seats, stage.with_attributes(on_element))
    },
    | Site::DoOnFirstSkips | Site::DoOnFirstRestarts => paired(seats, DoOnFirstStage::try_new(refusing(seats, ()))),
    | Site::ThrottleSkips => {
      let stage = ThrottleStage::try_new(9, Duration::from_secs(1), 9, refusing(seats, 1), ThrottleMode::Shaping);
      paired(seats, stage.expect("a rate"))
    },
    | Site::GroupSkips => {
      let key = move |(number, _): &Pair| if *number == 0 { Err(error(&held, 1)) } else { Ok(0_u32) };
      pairs(seats).via_stage(GroupByStage::new(3, key)).via(counted())
    },
    | Site::JunctionSkips => {
      let partition = move |(number, _): &Pair| if *number == 0 { Err(error(&held, 1)) } else { Ok(0) };
      paired(seats, Single(Partition::try_new(1, partition).expect("a junction")))
    },
    | _ => return None,
  };
  let attributes = if site == Site::DoOnFirstRestarts { deciding.restarting() } else { deciding.resuming() };
  let line = Line::asking(journal, flow, attributes);
  Some(Box::new(move || line.hear_behind(0)))
}

fn leaving_out(site: Site, seats: &Seats, journal: &Journal) -> Option<End> {
  let flow = match site {
    | Site::FilterLeavesOut => pairs(seats).filter(|_| false),
    | Site::TakeWhileEnds => pairs(seats).take_while(|_| false, false),
    | Site::LimitWeightedEnds => pairs(seats).limit_weighted(0, |_| 1),
    | _ => return None,
  };
  let line = Line::asking(journal, flow.via(counted()), Attributes::none());
  Some(Box::new(move || line.hear_behind(0)))
}

fn source(site: Site, deciding: Deciding, seats: &Seats, journal: &Journal) -> Option<End> {
  let held = seats.clone();
  let (source, attributes) = match site {
    | Site::IteratorEnds => {
      let create =
        move || -> Box<dyn Iterator<Item = Result<Marked, StreamError>> + Send> { panic_any(error(&held, 0)) };
      (source_of(RecoverSource::<Marked>::from_graph(create)), deciding.resuming())
    },
    | Site::ResourceSkips => (source_of(resource(held)), deciding.resuming()),
    | Site::ResourceRestarts => (source_of(resource(held)), deciding.restarting()),
    | Site::SplitLeaves => return Some(split_leaves(deciding, held, journal)),
    | _ => return None,
  };
  let mut line = Line::new(journal);
  line.run(source.via(counted()), attributes);
  Some(Box::new(move || line.hear_after_asking()))
}

/// A resource whose first read fails.
fn resource(seats: Seats) -> UnfoldResourceSourceAsync<(), Marked> {
  let first = AtomicBool::new(true);
  let read = move |(): &()| -> StageFuture<Option<Marked>> {
    let read = if first.swap(false, Ordering::SeqCst) { Err(error(&seats, 0)) } else { Ok(Some(Marked::default())) };
    Box::pin(async move { read })
  };
  UnfoldResourceSourceAsync::new(|| Box::pin(async { Ok(()) }), read, |()| Box::pin(async { Ok(()) }))
}

/// A consumer reads the first element of a substream, and cancels it with the error.
fn split_leaves(deciding: Deciding, seats: Seats, journal: &Journal) -> End {
  let left: Arc<Mutex<Option<SubSource<u32>>>> = Arc::default();
  let slot = left.clone();
  let keep = Flow::from_function(move |substream: SubSource<u32>| {
    *slot.lock().expect("a substream") = Some(substream);
    0
  });
  let substreams = numbers().via_stage(SplitStage::when(|_: &u32| Ok(false))).via(keep);
  let mut line = Line::asking(journal, substreams, deciding.resuming());
  line.send(PLAIN);
  let substream = mem::take(&mut *left.lock().expect("a substream")).expect("an open substream");
  let substream = Source::<u32, _>::from_graph(GraphFragment::from_stage(SourceGraph(substream, PhantomData)));
  let consumer = PortUser::default();
  let sink = consumer.clone().stage((1, 0), |stage| Inlet::new(stage, 0));
  let sink = Sink::<u32, NotUsed>::from_graph(GraphFragment::from_stage(sink));
  substream.to(sink).run(&line.system.materializer).expect("a running stream");
  line.system.rest();
  consumer.act(Act::Ask);
  line.system.rest();
  assert_eq!(consumer.sight().got, 1, "the consumer has the first element");
  Box::new(move || {
    let got = line.receiver.sight().got;
    consumer.act(Act::Cancel(error(&seats, 0)));
    line.system.rest();
    line.heard(got)
  })
}
