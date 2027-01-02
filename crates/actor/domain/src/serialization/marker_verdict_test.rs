// SPDX-License-Identifier: Apache-2.0

//! All 36 combinations of names, types, and inheritance.

use alloc::format;

use super::MarkerVerdict;

const ANSWERS: [Option<bool>; 3] = [None, Some(true), Some(false)];

#[test]
fn a_type_is_registered_where_both_names_allow_it_and_no_cycle_closes() {
  for same_type in [None, Some(true)] {
    for marker_is_abstract in [None, Some(true)] {
      let verdict = MarkerVerdict::decide(false, same_type, marker_is_abstract, false);
      assert_eq!(verdict, MarkerVerdict::Register, "{same_type:?} {marker_is_abstract:?}");
    }
  }
}

#[test]
fn the_first_conflict_is_the_one_reported() {
  for same_type in ANSWERS {
    for marker_is_abstract in ANSWERS {
      for marker_inherits in [false, true] {
        let conflicts = [
          (same_type == Some(false), MarkerVerdict::TakenName),
          (marker_is_abstract == Some(false), MarkerVerdict::ConcreteMarker),
          (marker_inherits, MarkerVerdict::Cycle),
        ];
        let first = conflicts.iter().find(|(there, _)| *there).map_or(MarkerVerdict::Register, |(_, verdict)| *verdict);
        let case = format!("{same_type:?} {marker_is_abstract:?} {marker_inherits}");
        let decide =
          |is_marker_name| MarkerVerdict::decide(is_marker_name, same_type, marker_is_abstract, marker_inherits);
        assert_eq!(decide(false), first, "{case}");
        assert_eq!(decide(true), MarkerVerdict::MarkerName, "{case}");
      }
    }
  }
}
