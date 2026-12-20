// SPDX-License-Identifier: Apache-2.0

use super::{SequenceShrinker, ShrinkBudget};

#[test]
fn ddmin_isolates_two_distant_failing_elements_in_long_sequence() {
  let mut seq: Vec<u32> = (0..200)
    .map(|i| {
      if i == 17 {
        100
      } else if i == 163 {
        200
      } else {
        1
      }
    })
    .collect();
  let shrinker = SequenceShrinker::new(ShrinkBudget::default());
  let report = shrinker.shrink(seq.clone(), "pair trigger".to_owned(), |items| {
    if items.contains(&100) && items.contains(&200) {
      Err("pair trigger".to_owned())
    } else {
      Ok(())
    }
  });
  assert_eq!(report.original().len(), 200);
  assert_eq!(report.minimal(), &vec![100, 200]);
  assert_eq!(report.failure(), "pair trigger");
  assert!(report.steps() > 0);
  assert!(report.evaluations() < 200);
  seq.clear();
}

#[test]
fn element_shrinking_minimizes_values_after_subsequence_reduction() {
  let seq = vec![5_u32, 99, 12, 42, 7, 88];
  let shrinker = SequenceShrinker::new(ShrinkBudget::default());
  let report = shrinker.shrink_with_elements(seq, "sum too large".to_owned(), |items| {
    let has_two_ge_10 = items.iter().filter(|&&v| v >= 10).count() >= 2;
    if has_two_ge_10 {
      Err("need two >= 10".to_owned())
    } else {
      Ok(())
    }
  });
  assert_eq!(report.minimal(), &vec![10, 10]);
  assert_eq!(report.failure(), "need two >= 10");
}

#[test]
fn pair_removal_drops_cancelling_insert_remove_pairs() {
  #[derive(Clone, Debug, PartialEq, Eq)]
  enum Op {
    Push,
    Pop,
    Bug,
  }

  let seq = vec![Op::Push, Op::Pop, Op::Bug];
  let shrinker = SequenceShrinker::new(ShrinkBudget::default());
  let report = shrinker.shrink(seq, "bug on balanced stack".to_owned(), |items| {
    let mut depth: i32 = 0;
    let mut saw_bug = false;
    for op in items {
      match op {
        | Op::Push => depth += 1,
        | Op::Pop => depth -= 1,
        | Op::Bug => saw_bug = true,
      }
    }
    if depth == 0 && saw_bug {
      Err("bug on balanced stack".to_owned())
    } else {
      Ok(())
    }
  });
  assert_eq!(report.minimal(), &vec![Op::Bug]);
}

#[test]
fn pair_removal_shrinks_sequences_longer_than_24_elements() {
  #[derive(Clone, Copy, Debug, PartialEq, Eq)]
  enum Op {
    Push(u8),
    Pop(u8),
    Bug,
  }

  // Construct 14 nested Push/Pop pairs (28 ops) plus Bug (29 ops total) where
  // every Push(k) must be matched by Pop(k) in LIFO order to keep the bug active.
  let mut seq = Vec::new();
  for k in 0..14_u8 {
    seq.push(Op::Push(k));
  }
  seq.push(Op::Bug);
  for k in (0..14_u8).rev() {
    seq.push(Op::Pop(k));
  }
  assert_eq!(seq.len(), 29);

  let shrinker = SequenceShrinker::new(ShrinkBudget::default());
  let report = shrinker.shrink(seq, "matched stack bug".to_owned(), |items| {
    let mut stack = Vec::new();
    let mut saw_bug = false;
    for &op in items {
      match op {
        | Op::Push(k) => stack.push(k),
        | Op::Pop(k) => {
          if stack.pop() != Some(k) {
            return Ok(());
          }
        },
        | Op::Bug => saw_bug = true,
      }
    }
    if saw_bug && stack.is_empty() {
      Err("matched stack bug".to_owned())
    } else {
      Ok(())
    }
  });
  assert_eq!(report.minimal(), &vec![Op::Bug]);
}

#[test]
fn empty_sequence_failure_shrinks_immediately_to_empty() {
  let shrinker = SequenceShrinker::new(ShrinkBudget::default());
  let report = shrinker.shrink(vec![1_u8, 2, 3], "always fails".to_owned(), |_| Err("always fails".to_owned()));
  assert!(report.minimal().is_empty());
  assert_eq!(report.evaluations(), 1);
  assert_eq!(report.steps(), 1);
}
