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

//! Checks the actors of the typed `message_adapter` example.

use fraktor_examples::typed_adapted_response::{backend, frontend, BackendResponse, FrontendCommand};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, logging_test_kit::LoggingTestKit, test_probe::TestProbe};

fn translate(site: &str, reply_to: &TestProbe<String>) -> FrontendCommand {
  FrontendCommand::Translate { site: site.to_owned(), reply_to: reply_to.actor_ref().clone() }
}

#[test]
fn each_completed_job_reaches_its_own_requester() {
  let mut kit = ActorTestKit::new("typed-adapted-response-routing");
  let backend = kit.spawn_named(backend(), "backend");
  let frontend = kit.spawn_named(frontend(backend), "frontend");
  let guide = kit.create_test_probe::<String>();
  let reference = kit.create_test_probe::<String>();

  frontend.tell(translate("https://example.org/guide/", &guide));
  frontend.tell(translate("https://example.org/reference/", &reference));

  assert_eq!(reference.receive_message(), "https://example.org/reference/sv/");
  assert_eq!(guide.receive_message(), "https://example.org/guide/sv/");

  kit.shutdown_test_kit();
}

#[test]
fn adapted_backend_reports_are_logged_by_job() {
  let mut kit = ActorTestKit::new("typed-adapted-response-logs");
  let backend = kit.spawn_named(backend(), "backend");
  let frontend = kit.spawn_named(frontend(backend), "frontend");
  let requester = kit.create_test_probe::<String>();

  LoggingTestKit::info("Started translation 1")
    .expect(kit.system(), || frontend.tell(translate("https://example.org/a/", &requester)));
  LoggingTestKit::info("Translation 2 is")
    .with_occurrences(3)
    .expect(kit.system(), || frontend.tell(translate("https://example.org/b/", &requester)));
  LoggingTestKit::info("Completed translation 3: https://example.org/c/sv/")
    .expect(kit.system(), || frontend.tell(translate("https://example.org/c/", &requester)));

  kit.shutdown_test_kit();
}

#[test]
fn a_completion_for_a_finished_job_is_not_delivered_twice() {
  let mut kit = ActorTestKit::new("typed-adapted-response-duplicate");
  let backend = kit.spawn_named(backend(), "backend");
  let frontend = kit.spawn_named(frontend(backend), "frontend");
  let guide = kit.create_test_probe::<String>();

  frontend.tell(translate("https://example.org/guide/", &guide));
  assert_eq!(guide.receive_message(), "https://example.org/guide/sv/");

  frontend.tell(FrontendCommand::BackendResponse(BackendResponse::Completed {
    job_id: 1,
    site: "https://example.org/guide/sv/".to_owned(),
  }));
  guide.expect_no_message();

  kit.shutdown_test_kit();
}
