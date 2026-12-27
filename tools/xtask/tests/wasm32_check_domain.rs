// SPDX-License-Identifier: Apache-2.0
use wasm32_check_domain::{cause, role, verdict, Cause, Mode, Package, Reason, Role, Verdict};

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
    ("fraktor-actor-kernel-domain", Some(Role::Layer)),
    ("fraktor-actor-typed-domain", Some(Role::Layer)),
    ("fraktor-actor-port", Some(Role::Layer)),
    ("fraktor-persistence-domain", Some(Role::Layer)),
    ("fraktor-stream-typed", Some(Role::Layer)),
    ("fraktor-persistence-query", Some(Role::Layer)),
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
    ("wasm-probe", None),
  ];
  for (name, expected) in cases {
    assert_eq!(role(name), expected, "{name}");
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
