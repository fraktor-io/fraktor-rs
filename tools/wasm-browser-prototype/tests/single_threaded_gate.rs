// SPDX-License-Identifier: Apache-2.0
//! The adapter assumes the one thread of a Wasm instance without shared
//! memory. A build with the `atomics` target feature, which threaded Wasm
//! needs, must stop at `fraktor-actor-adaptor-wasm`'s `compile_error!`.
//!
//! Stable Rust treats `+atomics` as unstable and never sets its `cfg`, so the
//! check runs on the nightly that `.github/workflows/fuzz.yml` pins, with the
//! `wasm32-unknown-unknown` target installed.

use std::{env, path::PathBuf, process::Command};

const NIGHTLY: &str = "nightly-2026-11-25";

#[test]
fn a_build_with_the_atomics_feature_stops_at_the_single_thread_gate() {
  let manifest = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
  let workspace_manifest = manifest.join("../../Cargo.toml");
  let target_dir = env::var_os("CARGO_TARGET_DIR").map_or_else(|| manifest.join("target"), PathBuf::from);
  let output = Command::new("rustup")
    .args([
      "run",
      NIGHTLY,
      "cargo",
      "check",
      "--locked",
      "--color",
      "never",
      "-j",
      "2",
      "-p",
      "fraktor-actor-adaptor-wasm",
      "--lib",
    ])
    .args(["--target", "wasm32-unknown-unknown"])
    .arg("--manifest-path")
    .arg(&workspace_manifest)
    .env("RUSTFLAGS", "-C target-feature=+atomics")
    .env("CARGO_TARGET_DIR", target_dir.join("atomics-gate"))
    .env_remove("RUSTC")
    .env_remove("RUSTC_WRAPPER")
    .env_remove("CARGO_ENCODED_RUSTFLAGS")
    .output()
    .expect("rustup runs");
  let stderr = String::from_utf8_lossy(&output.stderr);
  assert_eq!(output.status.code(), Some(101), "{stderr}");
  assert!(
    stderr.contains(
      "error: fraktor-actor-adaptor-wasm requires a single-threaded Wasm build: build without the `atomics` target feature\n  --> crates/fraktor-actor-adaptor-wasm/src/lib.rs:"
    ),
    "{stderr}"
  );
  assert!(stderr.contains("could not compile `fraktor-actor-adaptor-wasm` (lib) due to 1 previous error"), "{stderr}");
}
