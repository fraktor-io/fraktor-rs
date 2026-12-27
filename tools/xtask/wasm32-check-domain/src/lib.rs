// SPDX-License-Identifier: Apache-2.0
#![no_std]
//! Whether `xtask wasm32-check` compiles a workspace package for `wasm32-unknown-unknown` in one
//! feature mode, or excludes it with a reason (#1711).

/// The role of a package, read from the words of its name after `fraktor-`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Role {
  /// A kernel, port, domain, typed or query layer: `<family>-kernel`, `<family>-port`, `<family>-domain`,
  /// `<family>-typed`, `<family>-query`, `<family>-kernel-domain`, `<family>-typed-domain`.
  Layer,
  /// An adaptor that no host runtime backs, such as a codec: `<family>-adaptor-<name>`.
  Adaptor,
  /// An adaptor to a host runtime: `<family>-adaptor-std`, `<family>-adaptor-tokio`.
  HostAdaptor,
  /// A testkit: any name with the word `testkit`.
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
  /// Its host code cannot run on wasm32: `std::net`, threads, an async runtime, or file I/O through
  /// `std::fs` and blocking `std::io`.
  HostAdaptor,
  /// The testkit's dependency graph brings in a host adaptor in this mode.
  HostTestkit,
  /// The bundle's default mode reaches a host adaptor. Its mode without default features is
  /// checked unless that graph brings in native C compilation (`zstd-sys`, #2013).
  HostBundle,
  /// The normal dependency graph of this mode reaches `zstd-sys`, which compiles C `libzstd` via
  /// `clang` on wasm32; Wasm-compatible Zstd is tracked separately (#2013).
  NativeC,
}

/// The facts the CLI reads from `cargo metadata` and `cargo tree` for one package and mode.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Package {
  /// `None` when the name has none of the shapes of [`Role`].
  pub role:             Option<Role>,
  pub mode:             Mode,
  /// The normal dependency graph of this mode on wasm32 holds a package other than this one whose
  /// role is [`Role::HostAdaptor`].
  pub reaches_host:     bool,
  /// The normal dependency graph of this mode on wasm32 holds `zstd-sys`, which compiles C
  /// `libzstd` via `clang` (#2013).
  pub reaches_native_c: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Verdict {
  /// Must compile for wasm32.
  Check,
  Exclude(Reason),
  /// No role: the CLI fails and names the package.
  Unclassified,
}

/// Each package and mode gets one verdict. Layers always compile. Host adaptors are excluded by
/// role alone. A testkit in either mode and a bundle's default mode are excluded as host crates
/// when their graph reaches a host adaptor. Outside layers and host exclusions, an adaptor,
/// testkit, or bundle whose graph reaches native C compilation (`zstd-sys`, #2013) is excluded as
/// `native-c`.
pub fn verdict(package: Package) -> Verdict {
  match package.role {
    | None => Verdict::Unclassified,
    | Some(Role::Layer) => Verdict::Check,
    | Some(Role::HostAdaptor) => Verdict::Exclude(Reason::HostAdaptor),
    | Some(Role::Adaptor) => {
      if package.reaches_native_c {
        Verdict::Exclude(Reason::NativeC)
      } else {
        Verdict::Check
      }
    },
    | Some(Role::Testkit) => {
      if package.reaches_host {
        Verdict::Exclude(Reason::HostTestkit)
      } else if package.reaches_native_c {
        Verdict::Exclude(Reason::NativeC)
      } else {
        Verdict::Check
      }
    },
    | Some(Role::Bundle) => match package.mode {
      | Mode::Default if package.reaches_host => Verdict::Exclude(Reason::HostBundle),
      | Mode::Default | Mode::NoDefault => {
        if package.reaches_native_c {
          Verdict::Exclude(Reason::NativeC)
        } else {
          Verdict::Check
        }
      },
    },
  }
}

/// What fails an excluded package on wasm32: a package of its dependency graph in that mode.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Cause {
  /// `getrandom`, which needs the `wasm_js` cfg on wasm32.
  Getrandom,
  /// `mio`, which has no network support on wasm32.
  Mio,
  /// `zstd-sys`, which compiles C `libzstd` via `clang` on wasm32 (#2013).
  ZstdSys,
}

/// The cause named first is `getrandom`, then `mio`, then `zstd-sys`.
pub fn cause(reaches_getrandom: bool, reaches_mio: bool, reaches_zstd_sys: bool) -> Option<Cause> {
  if reaches_getrandom {
    return Some(Cause::Getrandom);
  }
  if reaches_mio {
    return Some(Cause::Mio);
  }
  if reaches_zstd_sys {
    return Some(Cause::ZstdSys);
  }
  None
}

/// The role of a package name, or `None` when it has none of the shapes of [`Role`].
pub fn role(name: &str) -> Option<Role> {
  let rest = name.strip_prefix("fraktor-")?;
  if rest.split('-').any(|word| word == "testkit") {
    return Some(Role::Testkit);
  }
  let mut words = [""; 3];
  let mut count = 0;
  for word in rest.split('-') {
    *words.get_mut(count)? = word;
    count += 1;
  }
  match &words[..count] {
    | [_, "adaptor", "std" | "tokio"] => Some(Role::HostAdaptor),
    | [_, "adaptor", _] => Some(Role::Adaptor),
    | [_, "kernel" | "port" | "domain" | "typed" | "query"] | [_, "kernel" | "typed", "domain"] => Some(Role::Layer),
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
      | Reason::HostTestkit => "host-testkit",
      | Reason::HostBundle => "host-bundle",
      | Reason::NativeC => "native-c",
    }
  }
}

impl Cause {
  pub fn text(self) -> &'static str {
    match self {
      | Cause::Getrandom => "getrandom, which needs the wasm_js cfg on wasm32",
      | Cause::Mio => "mio, which has no network support on wasm32",
      | Cause::ZstdSys => "zstd-sys, which compiles C libzstd via clang on wasm32 (#2013)",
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
