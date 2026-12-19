// SPDX-License-Identifier: Apache-2.0
use wasm32_check_domain::{cause, role, verdict, Cause, Mode, Package, Reason, Role, Verdict};

const ROLES: [Option<Role>; 6] =
  [None, Some(Role::Layer), Some(Role::Adaptor), Some(Role::HostAdaptor), Some(Role::Testkit), Some(Role::Bundle)];

#[test]
fn layers_and_adaptors_always_check() {
  for role in [Role::Layer, Role::Adaptor] {
    for mode in [Mode::NoDefault, Mode::Default] {
      for std_default in [false, true] {
        assert_eq!(verdict(Package { role: Some(role), mode, std_default }), Verdict::Check);
      }
    }
  }
}

#[test]
fn excludes_only_host_roles_and_the_std_bundle_mode() {
  for role in ROLES {
    for mode in [Mode::NoDefault, Mode::Default] {
      for std_default in [false, true] {
        let expected = match role {
          | None => Verdict::Unclassified,
          | Some(Role::HostAdaptor) => Verdict::Exclude(Reason::HostAdaptor),
          | Some(Role::Testkit) => Verdict::Exclude(Reason::Testkit),
          | Some(Role::Bundle) if mode == Mode::Default && std_default => Verdict::Exclude(Reason::StdBundle),
          | Some(_) => Verdict::Check,
        };
        assert_eq!(verdict(Package { role, mode, std_default }), expected, "{role:?} {mode:?} {std_default}");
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
    ("fraktor-actor-adaptor-std", Some(Role::HostAdaptor)),
    ("fraktor-remote-adaptor-tokio", Some(Role::HostAdaptor)),
    ("fraktor-stream-adaptor-zstd", Some(Role::Adaptor)),
    ("fraktor-actor-adaptor-wasm", Some(Role::Adaptor)),
    ("fraktor-testkit", Some(Role::Testkit)),
    ("fraktor-testkit-typed", Some(Role::Testkit)),
    ("fraktor-remote-testkit", Some(Role::Testkit)),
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
fn names_getrandom_before_mio() {
  assert_eq!(cause(true, true), Some(Cause::Getrandom));
  assert_eq!(cause(true, false), Some(Cause::Getrandom));
  assert_eq!(cause(false, true), Some(Cause::MioNet));
  assert_eq!(cause(false, false), None);
}

#[test]
fn every_exclusion_names_a_reason() {
  for reason in [Reason::HostAdaptor, Reason::Testkit, Reason::StdBundle] {
    assert!(!Verdict::Exclude(reason).code().is_empty());
  }
}
