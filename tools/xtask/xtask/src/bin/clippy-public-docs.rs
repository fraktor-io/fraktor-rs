// SPDX-License-Identifier: Apache-2.0
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::{
  collections::BTreeMap,
  env,
  ffi::{OsStr, OsString},
  path::{Path, PathBuf},
  process::{Command, ExitCode, ExitStatus},
};
use workflows_domain::{doc_advisory, DocAdvisory};

const LIBRARY_SOURCES: &str = "FRAKTOR_CLIPPY_LIBRARY_SOURCES";
const UPSTREAM_WRAPPER: &str = "FRAKTOR_CLIPPY_UPSTREAM_WRAPPER";

const SAFETY: &str = "--force-warn=clippy::missing_safety_doc";
const PANICS: &str = "--force-warn=clippy::missing_panics_doc";
// `[workspace.lints]` sets these lints to `warn`, which `-D warnings` makes errors. Only a library has public
// documentation, so tests, examples and build scripts leave them out. An advisory crate reports them once, when its
// library is the selected package, so its test harness and its use as a dependency leave them out too.
// A `#![deny(...)]` in the source still wins over `--allow`.
const ALLOW_DOCS: &str = "--allow=missing_docs";
const ALLOW_ERRORS: &str = "--allow=clippy::missing_errors_doc";
const ALLOW_PANICS: &str = "--allow=clippy::missing_panics_doc";
const OUTSIDE_LIBRARY: &[&str] = &[ALLOW_DOCS, ALLOW_ERRORS, ALLOW_PANICS];

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

#[derive(Deserialize)]
struct Metadata {
  target_directory: PathBuf,
  packages: Vec<Package>,
}

#[derive(Deserialize)]
struct Package {
  name: String,
  targets: Vec<Target>,
}

#[derive(Deserialize)]
struct Target {
  kind: Vec<String>,
  src_path: PathBuf,
}

fn advisory_profile(package: &str) -> DocAdvisory {
  match package {
    | "fraktor-actor"
    | "fraktor-actor-adaptor-std"
    | "fraktor-actor-adaptor-tokio"
    | "fraktor-actor-kernel"
    | "fraktor-actor-kernel-domain"
    | "fraktor-actor-port"
    | "fraktor-actor-typed"
    | "fraktor-examples"
    | "fraktor-persistence-domain"
    | "fraktor-remote-kernel"
    | "fraktor-remote-kernel-domain"
    | "fraktor-stream"
    | "fraktor-stream-kernel"
    | "fraktor-stream-kernel-domain"
    | "fraktor-stream-typed"
    | "fraktor-testkit"
    | "fraktor-testkit-typed" => DocAdvisory::All,
    | "fraktor-remote" | "fraktor-remote-adaptor-std" | "fraktor-remote-adaptor-tokio" => DocAdvisory::PanicsAndSafety,
    | "fraktor-persistence-kernel" => DocAdvisory::Safety,
    | _ => DocAdvisory::Strict,
  }
}

fn cargo() -> Command {
  Command::new(env::var_os("CARGO").unwrap_or_else(|| "cargo".into()))
}

fn clippy(args: &[OsString]) -> Result<ExitStatus> {
  let output = cargo().args(["metadata", "--locked", "--no-deps", "--format-version=1"]).output()?;
  if !output.status.success() {
    return Err(String::from_utf8_lossy(&output.stderr).into_owned().into());
  }
  let metadata: Metadata = serde_json::from_slice(&output.stdout)?;
  let library_sources: BTreeMap<_, _> = metadata
    .packages
    .into_iter()
    .filter_map(|package| {
      let target = package.targets.into_iter().find(|target| target.kind.iter().any(|kind| kind == "lib"))?;
      Some((package.name, target.src_path))
    })
    .collect();

  let sources = serde_json::to_string(&library_sources)?;
  // A cached dependency can become a primary package when the invocation changes.
  let mut fingerprint = Sha256::new();
  fingerprint.update(include_bytes!("clippy-public-docs.rs"));
  fingerprint.update(sources.len().to_le_bytes());
  fingerprint.update(&sources);
  for arg in args {
    let bytes = arg.as_encoded_bytes();
    fingerprint.update(bytes.len().to_le_bytes());
    fingerprint.update(bytes);
  }
  let fingerprint = format!("{:x}", fingerprint.finalize());
  let target_dir = metadata.target_directory.join("clippy-public-docs").join(&fingerprint[..12]);
  let upstream = env::var_os("RUSTC_WRAPPER").or_else(|| env::var_os("CARGO_BUILD_RUSTC_WRAPPER")).unwrap_or_default();
  let mut command = cargo();
  command
    .arg("clippy")
    .env("RUSTC_WRAPPER", env::current_exe()?)
    .env(LIBRARY_SOURCES, sources)
    .env(UPSTREAM_WRAPPER, upstream)
    .env("CARGO_TARGET_DIR", &target_dir)
    .env("CARGO_BUILD_BUILD_DIR", &target_dir);
  if args.is_empty() {
    command.args(["--workspace", "--lib", "--", "-D", "warnings"]);
  } else {
    command.args(args);
  }
  Ok(command.status()?)
}

fn library_flags(args: &[OsString]) -> Result<&'static [&'static str]> {
  let primary = env::var_os("CARGO_PRIMARY_PACKAGE").is_some();
  // Cargo sets no package name when it asks the compiler for its version.
  let Ok(package) = env::var("CARGO_PKG_NAME") else { return Ok(&[]) };
  let sources: BTreeMap<String, PathBuf> = serde_json::from_str(&env::var(LIBRARY_SOURCES)?)?;
  let Some(source) = sources.get(&package) else { return Ok(&[]) };
  let cwd = env::current_dir()?;
  let is_library =
    args.iter().any(|arg| Path::new(arg).extension() == Some(OsStr::new("rs")) && cwd.join(arg) == *source);
  if !is_library {
    return Ok(OUTSIDE_LIBRARY);
  }
  let profile = advisory_profile(&package);
  let harness = args.iter().any(|arg| arg == "--test");
  Ok(match doc_advisory(profile, primary, is_library, harness) {
    | DocAdvisory::Strict if profile == DocAdvisory::Strict => &[],
    | DocAdvisory::Strict => OUTSIDE_LIBRARY,
    | DocAdvisory::Safety => &[ALLOW_DOCS, ALLOW_ERRORS, ALLOW_PANICS, SAFETY],
    | DocAdvisory::PanicsAndSafety => &[PANICS, SAFETY],
    | DocAdvisory::All => &["--force-warn=missing_docs", "--force-warn=clippy::missing_errors_doc", PANICS, SAFETY],
  })
}

fn compile(compiler: &OsStr, args: &[OsString]) -> Result<ExitStatus> {
  let mut command = match env::var_os(UPSTREAM_WRAPPER).filter(|wrapper| !wrapper.is_empty()) {
    | Some(wrapper) => {
      let mut command = Command::new(wrapper);
      command.arg(compiler);
      command
    },
    | None => Command::new(compiler),
  };
  Ok(command.args(args).args(library_flags(args)?).status()?)
}

fn main() -> ExitCode {
  let mut args = env::args_os().skip(1);
  let Some(mode) = args.next() else {
    eprintln!("expected clippy or the compiler to wrap");
    return ExitCode::FAILURE;
  };
  let args: Vec<_> = args.collect();
  match if mode == "clippy" { clippy(&args) } else { compile(&mode, &args) } {
    | Ok(status) => status.code().and_then(|code| u8::try_from(code).ok()).map_or(ExitCode::FAILURE, ExitCode::from),
    | Err(error) => {
      eprintln!("clippy-public-docs: {error}");
      ExitCode::FAILURE
    },
  }
}
