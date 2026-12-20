// SPDX-License-Identifier: Apache-2.0

use super::{PropertyConfig, ReplayError, SequenceRunner};
use crate::corpus::FailureRecord;

#[test]
fn passing_property_returns_summary() {
  let runner = SequenceRunner::new(PropertyConfig::new("sum_non_negative", 0x55).with_cases(8).with_steps_per_case(10));
  let summary = runner
    .run(|rng, steps| (0..steps).map(|_| rng.next_u8()).collect::<Vec<u8>>(), |_seq| Ok(()))
    .expect("property should pass");
  assert_eq!(summary.cases_run(), 8);
  assert_eq!(summary.total_steps(), 80);
}

#[test]
fn failing_property_shrinks_and_replays_red() {
  let runner = SequenceRunner::new(PropertyConfig::new("threshold_pair", 0x99).with_cases(16).with_steps_per_case(40));
  let outcome = runner
    .run(
      |rng, steps| (0..steps).map(|_| rng.next_u64_below(20) as u8).collect::<Vec<u8>>(),
      |seq| {
        if seq.iter().filter(|&&v| v >= 15).count() >= 2 {
          Err("two values >= 15".to_owned())
        } else {
          Ok(())
        }
      },
    )
    .expect_err("property must fail");

  assert_eq!(outcome.record().original_len(), 40);
  assert_eq!(outcome.record().sequence(), &[15, 15]);
  assert_eq!(outcome.record().failure(), "two values >= 15");
  assert!(outcome.to_string().contains("threshold_pair"));

  let replay = SequenceRunner::replay_record(outcome.record(), |seq| {
    if seq.iter().filter(|&&v| v >= 15).count() >= 2 {
      Err("two values >= 15".to_owned())
    } else {
      Ok(())
    }
  });
  assert_eq!(
    replay,
    Err(ReplayError::Reproduced {
      property: "threshold_pair".to_owned(),
      seed: outcome.record().seed(),
      minimal_len: 2,
      recorded_failure: "two values >= 15".to_owned(),
      actual_failure: "two values >= 15".to_owned(),
    })
  );

  let record = FailureRecord::new("fixed", 1, 2, "two values >= 15", vec![15_u8, 15]);
  assert_eq!(SequenceRunner::replay_record(&record, |_| Ok(())), Ok(()));
}
