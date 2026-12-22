// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2019-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Collect all available hotel quotes, sorted by price. If one hotel stays
//! silent, the Classic receive timeout returns the partial list.
//!
//! Pekko v2.0.0 Aggregator.scala:29-61 and AggregatorSpec.scala:86-123.
//! Run with `cargo run -p fraktor-examples --example classic_aggregator`.

use std::{
  io::{self, Write},
  sync::{mpsc, Arc},
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_examples::{
  classic_aggregator::{AggregatedQuotes, Aggregator, Quote, RequestQuote},
  no_std_minimal::NoStdClock,
  run_example,
};

fn hotel(system: &mut ActorSystem, name: &'static str, price: u32) -> ActorRef {
  system.function_ref(name, move |sender, message| {
    if let (Some(collector), Some(RequestQuote)) = (sender, message.downcast_ref::<RequestQuote>()) {
      let reply = Quote { hotel: name.to_owned(), price };
      collector.tell(reply, collector.no_sender());
    }
  })
}

fn run(out: &mut dyn Write) -> io::Result<()> {
  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  let mut system = ActorSystem::with_setup("classic-aggregator", Arc::new(ChannelBoundary::new()), setup);
  let clock = NoStdClock::new();
  system.set_clock(Arc::new(clock.clone()));
  let first = hotel(&mut system, "Hotel1", 100);
  let second = hotel(&mut system, "Hotel2", 95);
  let silent = system.function_ref("silent", |_, _| {});
  let (tx, replies) = mpsc::channel();
  let requester = system.function_ref("requester", move |_, message| {
    if let Some(result) = message.downcast_ref::<AggregatedQuotes>() {
      tx.send(result.clone()).expect("the caller keeps the receiver until shutdown");
    }
  });

  let timeout = Duration::from_millis(200);
  for (label, other) in [("all replies", second), ("after timeout", silent)] {
    let hotels = [first.clone(), other];
    let reply_to = requester.clone();
    let collector = system.actor_of(Props::new(move || Aggregator::hotels(hotels.clone(), reply_to.clone(), timeout)));
    system.run_until_idle();
    if !system.is_actor_terminated(&collector) {
      clock.advance(timeout + Duration::from_millis(20));
      system.run_until_idle();
    }

    let result = replies.try_recv().map_err(io::Error::other)?;
    let prices = result.quotes.iter().map(|q| format!("{}={}", q.hotel, q.price)).collect::<Vec<_>>();
    writeln!(out, "{label}: {}", prices.join(", "))?;
  }

  let terminated = system.terminate();
  system.run_until_idle();
  terminated
    .await_result(Duration::from_secs(5))
    .map_err(|err| io::Error::other(format!("termination failed: {err:?}")))?;
  Ok(())
}

fn main() -> io::Result<()> {
  run_example(run)
}
