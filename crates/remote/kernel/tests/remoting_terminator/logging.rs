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

//! What the log tells of a shutdown, and what is left behind it.

use std::sync::{Arc, Mutex};

use fraktor_actor_kernel::kernel::{
  actor::logging::{Error, Info, LogEvent, Warning},
  event::EventClass,
  message::Message,
  Done,
};
use fraktor_remote_kernel::kernel::shutdown::RemotingTerminator;

use super::{ShutdownRefused, TerminatorHost};

/// Collects what the terminator logs, and whether an error carries the cause of the transport.
fn record(host: &mut TerminatorHost) -> Arc<Mutex<Vec<String>>> {
  let lines = Arc::new(Mutex::new(Vec::new()));
  let recorded = Arc::clone(&lines);
  let system = &mut host.node().system;
  let subscriber = system.function_ref("log", move |_, message: Message| {
    let line = |level: &str, event: &dyn LogEvent| {
      let text = event.message().map(ToString::to_string).unwrap_or_default();
      event.log_source().ends_with("/system/remoting-terminator").then(|| format!("{level}: {text}"))
    };
    let line = message
      .downcast_ref::<Info>()
      .and_then(|event| line("info", event))
      .or_else(|| message.downcast_ref::<Warning>().and_then(|event| line("warning", event)))
      .or_else(|| {
        let event = message.downcast_ref::<Error>()?;
        assert_eq!(event.cause_message(), Some(ShutdownRefused.to_string().as_str()));
        line("error", event)
      });
    recorded.lock().expect("lines").extend(line);
  });
  for class in [EventClass::of::<Info>(), EventClass::of::<Warning>(), EventClass::of::<Error>()] {
    assert!(system.event_stream().subscribe(Some(subscriber.clone()), class));
  }
  lines
}

#[test]
fn each_step_of_the_shutdown_is_logged_before_the_next_one() {
  for (outcome, last) in
    [(Ok(Done), "info: Remoting shut down."), (Err(ShutdownRefused), "error: Remoting shut down with error")]
  {
    let mut host = TerminatorHost::new(true, RemotingTerminator::props);
    let lines = record(&mut host);
    host.receive_internals();
    assert!(lines.lock().expect("lines").is_empty());
    host.terminate_system();
    assert_eq!(*lines.lock().expect("lines"), ["info: Shutting down remote daemon."]);
    host.daemon_answers();
    host.end_transport(outcome);
    assert_eq!(
      *lines.lock().expect("lines"),
      [
        "info: Shutting down remote daemon.",
        "info: Remote daemon shut down; proceeding with flushing remote transports.",
        last,
      ]
    );
  }
}

#[test]
fn an_unexpected_message_is_logged_with_the_state() {
  let mut host = TerminatorHost::new(true, RemotingTerminator::props);
  let lines = record(&mut host);
  host.daemon_answers();
  let lines = lines.lock().expect("lines").clone();
  assert_eq!(lines.len(), 1, "{lines:?}");
  assert!(lines[0].starts_with("warning: unhandled event "), "{lines:?}");
  assert!(lines[0].ends_with(" in state Uninitialized"), "{lines:?}");
  host.finish();
}

/// The machine of the actor holds the transport, so the transport must go with the actor.
#[test]
fn a_stopped_terminator_releases_the_transport() {
  let mut host = TerminatorHost::new(true, RemotingTerminator::props);
  host.receive_internals();
  host.finish();
  let transport = Arc::downgrade(&host.take_transport());
  assert!(transport.upgrade().is_none(), "nothing keeps the transport after the end of the system");
}
