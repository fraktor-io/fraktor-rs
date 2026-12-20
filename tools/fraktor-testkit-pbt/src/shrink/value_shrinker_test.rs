// SPDX-License-Identifier: Apache-2.0

use super::{ShrinkBudget, ValueShrinker};

#[test]
fn shrinks_integer_to_exact_failure_threshold() {
  let shrinker = ValueShrinker::new(ShrinkBudget::default());
  assert_eq!(shrinker.budget(), ShrinkBudget::default());
  let report =
    shrinker.shrink(
      1_000_u64,
      "too big".to_owned(),
      |&n| {
        if n >= 37 {
          Err(format!("value {n} >= 37"))
        } else {
          Ok(())
        }
      },
    );
  assert_eq!(report.original(), &1_000);
  assert_eq!(report.minimal(), &37);
  assert_eq!(report.failure(), "value 37 >= 37");
  assert!(report.steps() > 0);
}

#[test]
fn respects_zero_evaluation_budget() {
  let shrinker = ValueShrinker::new(ShrinkBudget::new(0, 0));
  let report = shrinker.shrink(50_u32, "initial".to_owned(), |_| Err("shrunk".to_owned()));
  assert_eq!(report.minimal(), &50);
  assert_eq!(report.evaluations(), 0);
  assert_eq!(report.steps(), 0);
}
