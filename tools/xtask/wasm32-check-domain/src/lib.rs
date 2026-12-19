// SPDX-License-Identifier: Apache-2.0
#![no_std]
//! Whether `xtask wasm32-check` compiles a workspace package for `wasm32-unknown-unknown` in one
//! feature mode, or excludes it with a reason (#1711).

/// The role of a package, read from the layers of its name after `fraktor-`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Role {
  /// A kernel, port, domain or typed layer: `<family>-kernel`, `<family>-port`, `<family>-domain`,
  /// `<family>-typed`, `<family>-kernel-domain`, `<family>-typed-domain`.
  Layer,
  /// An adaptor that no host runtime backs, such as a codec: `<family>-adaptor-<name>`.
  Adaptor,
  /// An adaptor to a host runtime: `<family>-adaptor-std`, `<family>-adaptor-tokio`.
  HostAdaptor,
  /// A testkit: `fraktor-testkit`, `fraktor-testkit-typed`, `<family>-testkit`.
  Testkit,
  /// A package without a layer, such as the bundle `fraktor-actor`.
  Bundle,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
  /// `--no-default-features`.
  NoDefault,
  /// The default features.
  Default,
}

/// Why a package is not compiled for wasm32 in a mode.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reason {
  /// Its `std::net`, thread and runtime code cannot run on wasm32.
  HostAdaptor,
  /// It drives actors on a host runtime for tests.
  Testkit,
  /// Its default features turn on `std`, which brings in a host adaptor.
  StdBundle,
}

/// The facts the CLI reads from `cargo metadata` for one package and mode.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Package {
  /// `None` when the name has none of the shapes of [`Role`].
  pub role: Option<Role>,
  pub mode: Mode,
  /// The default features turn on a feature named `std`, directly or through other features.
  pub std_default: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Verdict {
  /// Must compile for wasm32.
  Check,
  Exclude(Reason),
  /// No role: the CLI fails and names the package.
  Unclassified,
}

/// Each package and mode gets one verdict, from its role alone: layers and adaptors without a host
/// runtime always compile, and a bundle compiles unless its default features turn on `std`.
pub fn verdict(package: Package) -> Verdict {
  match package.role {
    | None => Verdict::Unclassified,
    | Some(Role::Layer) | Some(Role::Adaptor) => Verdict::Check,
    | Some(Role::HostAdaptor) => Verdict::Exclude(Reason::HostAdaptor),
    | Some(Role::Testkit) => Verdict::Exclude(Reason::Testkit),
    | Some(Role::Bundle) => match package.mode {
      | Mode::Default if package.std_default => Verdict::Exclude(Reason::StdBundle),
      | _ => Verdict::Check,
    },
  }
}

/// What fails an excluded package on wasm32, read from its dependency graph in that mode.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Cause {
  /// `getrandom` 0.3 without the `wasm_js` cfg, through `fraktor-actor-adaptor-std`.
  Getrandom,
  /// `mio` without network support on wasm32, through tokio's `net` feature.
  MioNet,
}

/// The cause named first is `getrandom`, the one more packages reach.
pub fn cause(reaches_actor_adaptor_std: bool, reaches_tokio_net: bool) -> Option<Cause> {
  if reaches_actor_adaptor_std {
    return Some(Cause::Getrandom);
  }
  if reaches_tokio_net {
    return Some(Cause::MioNet);
  }
  None
}

/// The role of a package name, or `None` when it has none of the shapes of [`Role`].
pub fn role(name: &str) -> Option<Role> {
  let rest = name.strip_prefix("fraktor-")?;
  let mut words = [""; 3];
  let mut count = 0;
  for word in rest.split('-') {
    *words.get_mut(count)? = word;
    count += 1;
  }
  match &words[..count] {
    | ["testkit"] | ["testkit", "typed"] | [_, "testkit"] => Some(Role::Testkit),
    | [_, "adaptor", "std" | "tokio"] => Some(Role::HostAdaptor),
    | [_, "adaptor", _] => Some(Role::Adaptor),
    | [_, "kernel" | "port" | "domain" | "typed"] | [_, "kernel" | "typed", "domain"] => Some(Role::Layer),
    | [_] => Some(Role::Bundle),
    | _ => None,
  }
}

impl Mode {
  /// How the CLI names the mode: the Cargo flag, or `default`.
  pub fn code(self) -> &'static str {
    match self {
      | Mode::NoDefault => "--no-default-features",
      | Mode::Default => "default",
    }
  }
}

impl Reason {
  /// Stable code printed by the CLI and named by the Quint spec.
  pub fn code(self) -> &'static str {
    match self {
      | Reason::HostAdaptor => "host-adaptor",
      | Reason::Testkit => "testkit",
      | Reason::StdBundle => "std-bundle",
    }
  }
}

impl Cause {
  pub fn text(self) -> &'static str {
    match self {
      | Cause::Getrandom => "getrandom 0.3 without the wasm_js cfg, through fraktor-actor-adaptor-std",
      | Cause::MioNet => "mio without network support on wasm32, through tokio net",
    }
  }
}

impl Verdict {
  /// Stable code printed by the CLI and named by the Quint spec.
  pub fn code(self) -> &'static str {
    match self {
      | Verdict::Check => "check",
      | Verdict::Exclude(reason) => reason.code(),
      | Verdict::Unclassified => "unclassified",
    }
  }
}
