// SPDX-License-Identifier: Apache-2.0
use wasm32_check_domain::{
  cause, classify_role, name_shape, role, verdict, Cause, Mode, NameShape, Package, Reason, Role, Verdict, Word,
};

const ROLES: [Option<Role>; 6] =
  [None, Some(Role::Layer), Some(Role::Adaptor), Some(Role::HostAdaptor), Some(Role::Testkit), Some(Role::Bundle)];

// The CI workflow replay package runs this file from tools/xtask/tests, so the domain's tests run
// in the required check.
#[test]
fn layers_always_check() {
  for mode in [Mode::NoDefault, Mode::Default] {
    for reaches_host in [false, true] {
      for reaches_native_c in [false, true] {
        assert_eq!(verdict(Package { role: Some(Role::Layer), mode, reaches_host, reaches_native_c }), Verdict::Check);
      }
    }
  }
}

#[test]
fn excludes_host_and_native_c_by_role_and_graph() {
  for role in ROLES {
    for mode in [Mode::NoDefault, Mode::Default] {
      for reaches_host in [false, true] {
        for reaches_native_c in [false, true] {
          let expected = match role {
            | None => Verdict::Unclassified,
            | Some(Role::Layer) => Verdict::Check,
            | Some(Role::HostAdaptor) => Verdict::Exclude(Reason::HostAdaptor),
            | Some(Role::Adaptor) if reaches_native_c => Verdict::Exclude(Reason::NativeC),
            | Some(Role::Testkit) if reaches_host => Verdict::Exclude(Reason::HostTestkit),
            | Some(Role::Testkit) if reaches_native_c => Verdict::Exclude(Reason::NativeC),
            | Some(Role::Bundle) if mode == Mode::Default && reaches_host => Verdict::Exclude(Reason::HostBundle),
            | Some(Role::Bundle) if reaches_native_c => Verdict::Exclude(Reason::NativeC),
            | Some(_) => Verdict::Check,
          };
          assert_eq!(
            verdict(Package { role, mode, reaches_host, reaches_native_c }),
            expected,
            "{role:?} {mode:?} host={reaches_host} native_c={reaches_native_c}"
          );
        }
      }
    }
  }
}

#[test]
fn reads_the_role_of_every_workspace_name_shape() {
  let cases = [
    ("fraktor-actor", Some(Role::Bundle)),
    ("fraktor-examples", Some(Role::Bundle)),
    ("fraktor-actor-kernel", Some(Role::Layer)),
    ("fraktor-actor-domain", Some(Role::Layer)),
    ("fraktor-actor-typed", Some(Role::Bundle)),
    ("fraktor-actor-typed-domain", Some(Role::Layer)),
    ("fraktor-actor-typed-kernel", Some(Role::Layer)),
    ("fraktor-actor-port", Some(Role::Layer)),
    ("fraktor-persistence-domain", Some(Role::Layer)),
    ("fraktor-persistence-tck", Some(Role::Testkit)),
    ("fraktor-persistence-typed", Some(Role::Bundle)),
    ("fraktor-persistence-typed-domain", Some(Role::Layer)),
    ("fraktor-persistence-typed-kernel", Some(Role::Layer)),
    ("fraktor-stream-typed-kernel", Some(Role::Layer)),
    ("fraktor-persistence-query", Some(Role::Layer)),
    ("fraktor-distributed-data", Some(Role::Bundle)),
    ("fraktor-distributed-data-domain", Some(Role::Layer)),
    ("fraktor-distributed-data-adaptor-lmdb", Some(Role::Adaptor)),
    ("fraktor-cluster-domain", Some(Role::Layer)),
    ("fraktor-cluster-sharding", Some(Role::Bundle)),
    ("fraktor-cluster-sharding-domain", Some(Role::Layer)),
    ("fraktor-actor-adaptor-std", Some(Role::HostAdaptor)),
    ("fraktor-remote-adaptor-tokio", Some(Role::HostAdaptor)),
    ("fraktor-stream-adaptor-zstd", Some(Role::Adaptor)),
    ("fraktor-actor-adaptor-wasm", Some(Role::Adaptor)),
    ("fraktor-testkit", Some(Role::Testkit)),
    ("fraktor-testkit-typed", Some(Role::Testkit)),
    ("fraktor-remote-testkit", Some(Role::Testkit)),
    ("fraktor-testkit-stream", Some(Role::Testkit)),
    ("fraktor-actor-testkit-typed", Some(Role::Testkit)),
    ("fraktor-actor-bench", None),
    ("fraktor-actor-kernel-bench", None),
    ("fraktor-actor-port-domain", None),
    ("fraktor-actor-adaptor", None),
    ("fraktor-actor-adaptor-std-extra", None),
    ("fraktor-distributed-data-bench", None),
    ("fraktor-distributed-database-domain", None),
    ("fraktor-cluster-sharding-bench", None),
    ("fraktor-cluster-shard-domain", None),
    ("wasm-probe", None),
  ];
  for (name, expected) in cases {
    assert_eq!(role(name), expected, "{name}");
  }
}

const WORDS: [(&str, Word); 10] = [
  ("kernel", Word::Kernel),
  ("port", Word::Port),
  ("domain", Word::Domain),
  ("typed", Word::Typed),
  ("query", Word::Query),
  ("adaptor", Word::Adaptor),
  ("std", Word::HostRuntime),
  ("tokio", Word::HostRuntime),
  ("bench", Word::Other),
  ("", Word::Other),
];

#[test]
fn classifies_every_two_and_three_word_name() {
  const TWO: [&str; 5] = ["kernel", "port", "domain", "typed", "query"];
  for (second, second_word) in WORDS {
    let name = format!("fraktor-remote-{second}");
    let shape = NameShape::Two(second_word);
    let expected = TWO.contains(&second).then_some(Role::Layer);
    assert_eq!((name_shape(&name), classify_role(shape), role(&name)), (shape, expected, expected), "{name}");
    for (third, third_word) in WORDS {
      let name = format!("{name}-{third}");
      let shape = NameShape::Three(second_word, third_word);
      let expected = match (second, third) {
        | ("kernel" | "typed", "domain") => Some(Role::Layer),
        | ("adaptor", "std" | "tokio") => Some(Role::HostAdaptor),
        | ("adaptor", _) => Some(Role::Adaptor),
        | _ => None,
      };
      assert_eq!((name_shape(&name), classify_role(shape), role(&name)), (shape, expected, expected), "{name}");
      assert_eq!(name_shape(&format!("{name}-domain")), NameShape::Longer, "{name}");
      assert_eq!(role(&format!("{name}-testkit")), Some(Role::Testkit), "{name}");
      assert_eq!(role(&format!("{name}-tck")), Some(Role::Testkit), "{name}");
    }
  }
}

#[test]
fn classifies_the_shapes_without_words() {
  for (name, shape, expected) in [
    ("fraktor-actor", NameShape::Family, Some(Role::Bundle)),
    ("fraktor-testkit", NameShape::Testkit, Some(Role::Testkit)),
    ("fraktor-a-b-c-testkit-d", NameShape::Testkit, Some(Role::Testkit)),
    ("fraktor-a-b-c-d", NameShape::Longer, None),
    ("fraktor", NameShape::Unprefixed, None),
    ("persistence-query", NameShape::Unprefixed, None),
    ("other-testkit", NameShape::Unprefixed, None),
    ("other-tck", NameShape::Unprefixed, None),
  ] {
    assert_eq!((name_shape(name), classify_role(shape)), (shape, expected), "{name}");
  }
}

#[test]
fn names_getrandom_then_mio_then_zstd_sys() {
  assert_eq!(cause(true, true, true), Some(Cause::Getrandom));
  assert_eq!(cause(true, true, false), Some(Cause::Getrandom));
  assert_eq!(cause(true, false, true), Some(Cause::Getrandom));
  assert_eq!(cause(true, false, false), Some(Cause::Getrandom));
  assert_eq!(cause(false, true, true), Some(Cause::Mio));
  assert_eq!(cause(false, true, false), Some(Cause::Mio));
  assert_eq!(cause(false, false, true), Some(Cause::ZstdSys));
  assert_eq!(cause(false, false, false), None);
}

#[test]
fn every_exclusion_names_a_reason() {
  for reason in [Reason::HostAdaptor, Reason::HostTestkit, Reason::HostBundle, Reason::NativeC] {
    assert!(!Verdict::Exclude(reason).code().is_empty());
  }
}
