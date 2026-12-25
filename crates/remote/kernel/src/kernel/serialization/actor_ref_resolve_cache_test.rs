// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

use fraktor_actor_kernel::kernel::actor::{actor_path::ActorPath, actor_ref::ActorRef};
use fraktor_actor_port::{define_execution_host, ExecutionHost, PanicPayload};

use super::ActorRefResolveCache;

/// The actor kernel links only with a host. No test of this crate's library starts a system.
struct NoHost;

impl ExecutionHost for NoHost {
  fn catch(&self, body: &mut dyn FnMut()) -> Result<(), PanicPayload> {
    body();
    Ok(())
  }

  fn resume(&self, _payload: PanicPayload) -> ! {
    panic!("nothing was caught")
  }

  fn context_id(&self) -> Option<usize> {
    None
  }

  fn random_u64(&self) -> u64 {
    0
  }
}

define_execution_host!(NoHost);

fn remote(path: &str) -> ActorRef {
  ActorRef::for_remote_path(ActorPath::from_string(path).expect("a path with a host"))
}

/// Every reference to a remote path is equal, so no caller sees whether it was kept.
#[test]
fn a_remote_reference_is_kept_unless_it_is_temporary() {
  for (path, is_kept) in [
    ("pekko://peer@10.0.0.2:2552/user/worker#77", true),
    ("pekko://peer@10.0.0.2:2552/", true),
    ("pekko://peer@10.0.0.2:2552/user/temp", true),
    ("pekko://peer@10.0.0.2:2552/temporary", true),
    ("pekko://peer@10.0.0.2:2552/temp", false),
    ("pekko://peer@10.0.0.2:2552/temp/$a", false),
  ] {
    assert_eq!(ActorRefResolveCache::keeps(&remote(path)), is_kept, "{path}");
  }
}

/// The values follow from the arithmetic of `org/apache/pekko/util/Unsafe.java:111-150` on signed 64-bit numbers.
#[test]
fn a_path_has_the_hash_of_pekko() {
  for (path, hash) in
    [("", 992666), ("a", 1241259299), ("temp", -747557147), ("pekko://sys@host:2552/user/worker#77", -757105329)]
  {
    assert_eq!(ActorRefResolveCache::hash(path), hash, "{path}");
  }
}

/// `org/apache/pekko/util/Unsafe.java:130` encodes the path as US-ASCII.
#[test]
fn a_character_outside_ascii_counts_as_a_question_mark() {
  assert_eq!(
    ActorRefResolveCache::hash("pekko://peer@host:2552/user/\u{e9}\u{3042}#7"),
    ActorRefResolveCache::hash("pekko://peer@host:2552/user/??#7")
  );
}
