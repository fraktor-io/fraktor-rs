// SPDX-License-Identifier: Apache-2.0
use domain_primitives_domain::{
  catalogue_verdict, ident, ident_continue, ident_start, lean_symbol, rust_type_path, verdict, Catalogue,
  CatalogueVerdict, Entry, Verdict,
};

#[test]
fn entry_verdict_covers_every_boolean_combination() {
  for metadata in [false, true] {
    for rust_file in [false, true] {
      for rust_type in [false, true] {
        for predicate_file in [false, true] {
          for predicate_decl in [false, true] {
            for theorem_file in [false, true] {
              for theorem_decl in [false, true] {
                for theorem_target in [false, true] {
                  for theorem_axiom_audit in [false, true] {
                    let entry = Entry {
                      metadata,
                      rust_file,
                      rust_type,
                      predicate_file,
                      predicate_decl,
                      theorem_file,
                      theorem_decl,
                      theorem_target,
                      theorem_axiom_audit,
                    };
                    let result = verdict(entry);
                    let all_present = metadata
                      && rust_file
                      && rust_type
                      && predicate_file
                      && predicate_decl
                      && theorem_file
                      && theorem_decl
                      && theorem_target
                      && theorem_axiom_audit;
                    assert_eq!(result == Verdict::Valid, all_present);
                    assert_eq!(result.accepted(), all_present);
                  }
                }
              }
            }
          }
        }
      }
    }
  }
}

#[test]
fn catalogue_verdict_covers_every_boolean_combination() {
  for non_empty in [false, true] {
    for unique_names in [false, true] {
      for all_valid in [false, true] {
        let result = catalogue_verdict(Catalogue { non_empty, unique_names, all_valid });
        let ok = non_empty && unique_names && all_valid;
        assert_eq!(result == CatalogueVerdict::Ok, ok);
        assert_eq!(result.accepted(), ok);
      }
    }
  }
}

#[test]
fn identifier_and_path_helpers_reject_invalid_syntax() {
  assert!(ident_start(b'A'));
  assert!(ident_start(b'_'));
  assert!(!ident_start(b'0'));
  assert!(!ident_start(b'-'));
  assert!(ident_continue(b'9'));
  assert!(!ident_continue(b'-'));
  assert!(ident(b"ActorPathUid"));
  assert!(!ident(b""));
  assert!(!ident(b"9Invalid"));
  assert!(rust_type_path("fraktor_actor_kernel_domain::actor::ActorPathUid"));
  assert!(!rust_type_path("ActorPathUid"));
  assert!(!rust_type_path("fraktor-actor::ActorPathUid"));
  assert!(!rust_type_path("fraktor_actor::"));
  assert!(lean_symbol("ActorPathUid.Spec.parseUidBytes"));
  assert!(lean_symbol("parse_refines'"));
  assert!(!lean_symbol(""));
  assert!(!lean_symbol("ActorPathUid..Spec"));
  assert!(!lean_symbol("ActorPathUid.-bad"));
}
