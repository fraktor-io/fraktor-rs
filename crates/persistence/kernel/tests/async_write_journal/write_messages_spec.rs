// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to You under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Port of Pekko v2.0.0
//! `persistence/src/test/scala/org/apache/pekko/persistence/WriteMessagesSpec.scala`.
//!
//! Three of the six cases are ported here. The others have nothing to test in
//! Rust: the hash code of a `PersistentRepr` and the equality of `WriteMessages`
//! need events that can be compared, and an event is a message without a type here;
//! product elements belong to Scala.

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_persistence_kernel::journal::protocol::WriteMessages;
use fraktor_testkit::fraktorspec::FraktorSpec;

use crate::controlled_journal::write_of;

fn request(persistent_actor: ActorRef, actor_instance_id: i32) -> WriteMessages {
  WriteMessages::new(vec![write_of("p1", 1, String::from("a"))], persistent_actor, actor_instance_id)
}

// JournalProtocol.WriteMessages must: not bypass the circuit breaker by default
#[test]
fn write_messages_does_not_bypass_the_circuit_breaker_by_default() {
  let spec = FraktorSpec::new("WriteMessagesSpec");
  assert!(!request(spec.test_actor(), 1).bypass_circuit_breaker);
  assert!(request(spec.test_actor(), 1).with_bypass_circuit_breaker(true).bypass_circuit_breaker);
}

// JournalProtocol.WriteMessages must: keep bypassCircuitBreaker in copy
#[test]
fn write_messages_keeps_the_bypass_in_a_copy() {
  let spec = FraktorSpec::new("WriteMessagesSpec");
  let write = request(spec.test_actor(), 1).with_bypass_circuit_breaker(true);
  let mut copied = write.clone();
  copied.actor_instance_id = 2;
  assert_eq!(copied.actor_instance_id, 2);
  assert!(copied.bypass_circuit_breaker);
  assert!(!write.with_bypass_circuit_breaker(false).bypass_circuit_breaker);
}

// JournalProtocol.WriteMessages must: extract the first 3 fields in pattern matching
#[test]
fn write_messages_gives_its_first_three_fields_to_a_pattern() {
  let spec = FraktorSpec::new("WriteMessagesSpec");
  let write = request(spec.test_actor(), 3).with_bypass_circuit_breaker(true);
  let WriteMessages { messages, persistent_actor, actor_instance_id, .. } = &write;
  assert_eq!(messages.len(), 1);
  assert_eq!(*persistent_actor, spec.test_actor());
  assert_eq!(*actor_instance_id, 3);
}
