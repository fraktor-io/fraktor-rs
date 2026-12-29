// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2020-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Port of Pekko v2.0.0
//! `actor-tests/src/test/scala/org/apache/pekko/util/ManifestInfoSpec.scala`.
//!
//! A Scala `Map` of up to four entries keeps the order in which they were
//! given, and the message lists the artifacts to update in that order. The
//! port takes the versions as a slice, whose order is the caller's too.

use fraktor_actor_kernel::kernel::text::version::{ManifestInfo, Version};

fn version(text: &str) -> Version {
  Version::parse(text).expect("a version of the original")
}

// "ManifestInfo" should: produce a clear message
#[test]
fn produce_a_clear_message() {
  let versions = [
    ("pekko-actor", version("1.0.2")),
    ("pekko-persistence", version("1.0.1")),
    ("pekko-cluster", version("1.0.1")),
    ("unrelated", version("1.0.1")),
  ];
  let all_modules = ["pekko-actor", "pekko-persistence", "pekko-cluster"];
  assert_eq!(
    ManifestInfo::check_same_version("Pekko", &all_modules, &versions).as_deref(),
    Some(
      "You are using version 1.0.2 of Pekko, but it appears you (perhaps indirectly) also depend on older versions of \
       related artifacts. You can solve this by adding an explicit dependency on version 1.0.2 of the \
       [pekko-persistence, pekko-cluster] artifacts to your project. Here's a complete collection of detected \
       artifacts: (1.0.1, [pekko-cluster, pekko-persistence]), (1.0.2, [pekko-actor]). See also: \
       https://pekko.apache.org/docs/pekko/current/common/binary-compatibility-rules.html#mixed-versioning-is-not-allowed"
    )
  );
}

// "ManifestInfo" should: support dynver
#[test]
fn support_dynver() {
  let versions = [("pekko-actor", version("1.0.2")), ("pekko-persistence", version("1.0.2+10-abababef"))];
  let all_modules = ["pekko-actor", "pekko-persistence"];
  assert_eq!(
    ManifestInfo::check_same_version("Pekko", &all_modules, &versions).as_deref(),
    Some(
      "You are using version 1.0.2+10-abababef of Pekko, but it appears you (perhaps indirectly) also depend on older \
       versions of related artifacts. You can solve this by adding an explicit dependency on version \
       1.0.2+10-abababef of the [pekko-actor] artifacts to your project. Here's a complete collection of detected \
       artifacts: (1.0.2, [pekko-actor]), (1.0.2+10-abababef, [pekko-persistence]). See also: \
       https://pekko.apache.org/docs/pekko/current/common/binary-compatibility-rules.html#mixed-versioning-is-not-allowed"
    )
  );
}

// Auxiliary: every choice of listed artifacts and of versions, against the rules of
// `ManifestInfo.scala:73-97` with a version counted by its place in the order.
#[test]
fn the_message_names_the_newest_version_and_every_older_artifact() {
  let artifacts = ["stream", "actor", "remote"];
  let ordered = ["1.9.0", "1.10.0", "2.0.0"];
  for case in 0..8 * 27 {
    let (listed, ranks) = (case % 8, [case / 8 % 3, case / 24 % 3, case / 72]);
    let found: Vec<_> = (0..3).filter(|at| listed >> at & 1 == 1).collect();
    let versions: Vec<_> = (0..3).map(|at| (artifacts[at], version(ordered[ranks[at]]))).collect();
    let dependencies: Vec<_> = found.iter().map(|&at| artifacts[at]).collect();
    let message = ManifestInfo::check_same_version("Pekko", &dependencies, &versions);

    let newest = found.iter().map(|&at| ranks[at]).max();
    let older: Vec<_> = found.iter().filter(|&&at| Some(ranks[at]) != newest).map(|&at| artifacts[at]).collect();
    if older.is_empty() {
      assert_eq!(message, None, "case {case}");
      continue;
    }
    let groups: Vec<_> = (0..3)
      .filter(|rank| found.iter().any(|&at| ranks[at] == *rank))
      .map(|rank| {
        let sorted = [1, 2, 0].into_iter().filter(|at| found.contains(at) && ranks[*at] == rank);
        format!("({}, [{}])", ordered[rank], sorted.map(|at| artifacts[at]).collect::<Vec<_>>().join(", "))
      })
      .collect();
    let message = message.unwrap_or_else(|| panic!("case {case} has older artifacts"));
    let newest = ordered[newest.expect("an older artifact has a newer one beside it")];
    for part in [
      format!("You are using version {newest} of Pekko,"),
      format!("dependency on version {newest} of the [{}] artifacts to your project.", older.join(", ")),
      format!("detected artifacts: {}. See also:", groups.join(", ")),
    ] {
      assert!(message.contains(&part), "case {case}: `{part}` is not in `{message}`");
    }
  }
}
