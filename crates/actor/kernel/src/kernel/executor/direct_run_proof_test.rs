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

//! The proof by induction of the direct run (#2480) lies in three specs, one for
//! each group of steps. This checks that the groups make up the whole step of the
//! model, and that `quint verify` checks each of them.

use alloc::collections::BTreeSet;
use alloc::format;
use alloc::string::{String, ToString};
use alloc::vec::Vec;

use std::fs;

const SPECS: [&str; 3] =
  ["dispatcher_direct_run_impl", "dispatcher_direct_run_refusal_impl", "dispatcher_direct_run_turn_impl"];
const TRANSITIONS: [&str; 14] = [
  "accepted",
  "closedMailbox",
  "died",
  "finished",
  "followedUp",
  "parkedTicket",
  "ranBox",
  "refusedOnce",
  "refusedTwice",
  "replaced",
  "sent",
  "shutSystem",
  "stoppedInRun",
  "submitted",
];

struct Proof {
  registration: String,
  spec: String,
}

fn read(path: &str) -> String {
  fs::read_to_string(format!("../../{path}")).unwrap_or_else(|error| panic!("{path}: {error}"))
}

fn proofs() -> Vec<Proof> {
  SPECS
    .iter()
    .map(|name| Proof {
      registration: read(&format!("quint-verify/{name}.json")),
      spec: read(&format!("crates/actor/kernel/specs/impl/{name}.qnt")),
    })
    .collect()
}

/// The text from the line that starts with `head` to the line `end`.
fn block<'a>(text: &'a str, head: &str, end: &str) -> &'a str {
  let start = text.find(&format!("\n{head}")).unwrap_or_else(|| panic!("no `{head}`"));
  let rest = &text[start + 1..];
  &rest[..rest.find(&format!("\n{end}\n")).unwrap_or_else(|| panic!("`{head}` has no end"))]
}

/// The words that `before` and `after` enclose.
fn words(text: &str, before: &str, after: &str) -> Vec<String> {
  text.split(before).skip(1).filter_map(|rest| rest.split_once(after)).map(|(word, _)| word.to_string()).collect()
}

/// The groups that make up `stepOf`.
fn groups(steps: &str) -> Vec<String> {
  words(block(steps, "  action stepOf(", "  }"), "    stepOf", "(t, go),")
}

/// The transitions that the groups of `stepOf` take.
fn transitions(steps: &str) -> Vec<String> {
  let mut found: Vec<String> = groups(steps)
    .iter()
    .flat_map(|group| words(block(steps, &format!("  action stepOf{group}("), "  }"), " go(", "(t"))
    .collect();
  found.sort();
  found
}

/// The group that the registered module of a proof takes its one step from.
fn proven(proof: &Proof) -> String {
  assert!(proof.registration.contains("\"invariant\": \"inductive\""), "{}", proof.registration);
  let main = words(&proof.registration, "\"main\": \"", "\"").remove(0);
  let module = block(&proof.spec, &format!("module {main} {{"), "}");
  assert!(module.contains("  action init = all { anyStateKept(assumedAt), isAnywhere' = true }"), "{main}");
  let mut steps = words(module, "  action step = all { isAnywhere, isAnywhere' = false, stepOf", "(s, applyState) }");
  assert_eq!(steps.len(), 1, "{main} takes one group of steps");
  steps.remove(0)
}

/// The groups of the model that no proof takes.
fn unproven(steps: &str, proofs: &[Proof]) -> Vec<String> {
  let proven: BTreeSet<String> = proofs.iter().map(proven).collect();
  groups(steps).into_iter().filter(|group| !proven.contains(group)).collect()
}

#[test]
fn three_proofs_cover_every_step_of_the_direct_run() {
  let proofs = proofs();
  let steps = &proofs[0].spec;

  assert_eq!(groups(steps), ["Sender", "Refusal", "Run"]);
  assert_eq!(transitions(steps), TRANSITIONS);
  assert_eq!(unproven(steps, &proofs), Vec::<String>::new());
}

#[test]
fn a_missing_proof_and_a_missing_step_are_found() {
  let mut proofs = proofs();
  let steps = proofs[0].spec.clone();

  let shorter = steps.replace("    all { t.scope.dies, t.alive, go(died(t)) },\n", "");
  assert!(!transitions(&shorter).contains(&"died".to_string()));

  proofs[1].spec = proofs[1].spec.replace("stepOfRefusal(s, applyState)", "stepOfRun(s, applyState)");
  assert_eq!(unproven(&steps, &proofs), ["Refusal"]);
  proofs.remove(2);
  assert_eq!(unproven(&steps, &proofs), ["Refusal"]);
  proofs.remove(1);
  assert_eq!(unproven(&steps, &proofs), ["Refusal", "Run"]);
}
