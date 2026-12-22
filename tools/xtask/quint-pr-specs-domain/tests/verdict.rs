// SPDX-License-Identifier: Apache-2.0
use quint_pr_specs_domain::{verdict, SpecChange, Verdict};

#[test]
fn outside_and_deleted_never_run() {
  for present in [false, true] {
    for touched in [false, true] {
      for comparable in [false, true] {
        for content in [false, true] {
          for reg in [false, true] {
            for typecheck_covered in [false, true] {
              let outside = SpecChange {
                target_spec: false,
                present,
                touched,
                comparable,
                content_matches_base: content,
                registration_matches_base: reg,
                typecheck_covered,
              };
              assert_eq!(verdict(outside), Verdict::Outside);
            }
          }
        }
      }
    }
  }
  for touched in [false, true] {
    for comparable in [false, true] {
      for content in [false, true] {
        for reg in [false, true] {
          for typecheck_covered in [false, true] {
            let deleted = SpecChange {
              target_spec: true,
              present: false,
              touched,
              comparable,
              content_matches_base: content,
              registration_matches_base: reg,
              typecheck_covered,
            };
            assert_eq!(verdict(deleted), Verdict::Deleted);
          }
        }
      }
    }
  }
}

#[test]
fn full_typecheck_and_skip_exhaustive() {
  for touched in [false, true] {
    for comparable in [false, true] {
      for content in [false, true] {
        for reg in [false, true] {
          for typecheck_covered in [false, true] {
            let change = SpecChange {
              target_spec: true,
              present: true,
              touched,
              comparable,
              content_matches_base: content,
              registration_matches_base: reg,
              typecheck_covered,
            };
            let expected = if !comparable || !content || !reg {
              Verdict::Full
            } else if !touched {
              Verdict::Skip
            } else if typecheck_covered {
              Verdict::Typecheck
            } else {
              Verdict::Full
            };
            assert_eq!(verdict(change), expected, "{change:?}");
          }
        }
      }
    }
  }
}
