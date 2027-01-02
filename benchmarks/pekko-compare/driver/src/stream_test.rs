// SPDX-License-Identifier: Apache-2.0

use super::{protocol::Tally, *};

/// What a correct run reports, with the fewest aggregates. `StreamScenariosTest.scala` has the same
/// numbers for the JVM.
const EXPECTED: [(&str, Tally); 6] = [
  ("linear_pipeline", Tally { items: 5_000, elements: 5_000, checksum: -4_529_386_974_743_178_472_i64 as u64 }),
  ("bounded_backpressure", Tally { items: 10_000, elements: 10_000, checksum: 1_939_992_608_570_530_646 }),
  ("map_async", Tally { items: 10_000, elements: 10_000, checksum: 4_615_637_259_344_026_520 }),
  ("map_async_unordered", Tally { items: 10_000, elements: 10_000, checksum: 149_985_000 }),
  ("batch", Tally { items: 313, elements: 10_000, checksum: 49_995_000 }),
  ("conflate", Tally { items: 1, elements: 10_000, checksum: 49_995_000 }),
];

/// `check` panics on any other tally. A panic here would count as one of the trials that other tests
/// run in this process, so the refusals are tested for the JVM only.
#[test]
fn every_workload_accepts_the_tally_that_the_jvm_accepts() {
  for (name, tally) in EXPECTED {
    workload(name).expect("the workload").check()(tally);
  }
}
