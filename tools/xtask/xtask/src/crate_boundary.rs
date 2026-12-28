// SPDX-License-Identifier: Apache-2.0
use crate_boundary_domain::{boundary_verdict, DependencyFamily, DependencyKind, PackageFamily, Verdict};
use serde::Deserialize;
use std::process::Command;

const ROOT_MANIFEST: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../../Cargo.toml");
const FACADES: [&str; 9] = [
  "fraktor-actor",
  "fraktor-actor-typed",
  "fraktor-stream",
  "fraktor-stream-typed",
  "fraktor-remote",
  "fraktor-persistence",
  "fraktor-cluster",
  "fraktor-distributed-data",
  "fraktor-cluster-sharding",
];
const CONFIG_KERNEL: &str = "fraktor-config-kernel";
const CONFIG_FACADE: &str = "fraktor-config";
/// The two kernels that may read config (2026-12-27, #3101 and #884).
const REMOTE_KERNEL: &str = "fraktor-remote-kernel";
const CLUSTER_KERNEL: &str = "fraktor-cluster-kernel";

#[derive(Deserialize)]
struct Metadata {
  packages: Vec<Package>,
}

#[derive(Deserialize)]
struct Package {
  name: String,
  dependencies: Vec<Dependency>,
}

#[derive(Deserialize)]
struct Dependency {
  name: String,
  kind: Option<String>,
  optional: bool,
  path: Option<String>,
}

fn in_config_family(name: &str) -> bool {
  name == CONFIG_FACADE || name.starts_with("fraktor-config-")
}

fn package_family(name: &str) -> PackageFamily {
  if in_config_family(name) {
    PackageFamily::Config
  } else if FACADES.contains(&name) {
    PackageFamily::Integrator
  } else if name == REMOTE_KERNEL {
    PackageFamily::RemoteKernel
  } else if name == CLUSTER_KERNEL {
    PackageFamily::ClusterKernel
  } else {
    PackageFamily::Other
  }
}

/// A config crate counts by name whatever its source, so a registry or git
/// copy of it cannot slip past the boundary as an external crate.
fn dependency_family(dependency: &Dependency) -> DependencyFamily {
  if dependency.name == CONFIG_KERNEL {
    DependencyFamily::ConfigKernel
  } else if dependency.name == CONFIG_FACADE {
    DependencyFamily::ConfigFacade
  } else if in_config_family(&dependency.name) {
    DependencyFamily::ConfigInner
  } else if dependency.path.is_none() {
    DependencyFamily::External
  } else {
    DependencyFamily::Fraktor
  }
}

pub(crate) fn dependency_kind(raw: Option<&str>) -> Result<DependencyKind, String> {
  match raw {
    | None => Ok(DependencyKind::Normal),
    | Some("build") => Ok(DependencyKind::Build),
    | Some("dev") => Ok(DependencyKind::Dev),
    | Some(other) => Err(format!("crate-boundary: unknown dependency kind `{other}`")),
  }
}

fn kind_label(kind: DependencyKind) -> &'static str {
  match kind {
    | DependencyKind::Normal => "normal",
    | DependencyKind::Build => "build",
    | DependencyKind::Dev => "dev",
  }
}

fn reason(verdict: Verdict) -> Option<&'static str> {
  match verdict {
    | Verdict::Allowed => None,
    | Verdict::LeavesFamily => Some("leaves-family"),
    | Verdict::ExternalCrate => Some("external-crate"),
    | Verdict::ReachesConfig => Some("reaches-config"),
    | Verdict::FacadeNotOptional => Some("facade-not-optional"),
  }
}

fn violations(metadata: &Metadata) -> Result<Vec<String>, String> {
  let mut found = Vec::new();
  for package in &metadata.packages {
    let family = package_family(&package.name);
    for dependency in &package.dependencies {
      let kind = dependency_kind(dependency.kind.as_deref())?;
      if let Some(reason) = reason(boundary_verdict(family, dependency_family(dependency), kind, dependency.optional)) {
        found.push(format!("crate-boundary: {} -> {} ({}): {reason}", package.name, dependency.name, kind_label(kind)));
      }
    }
  }
  found.sort();
  found.dedup();
  Ok(found)
}

/// `crate-boundary [--manifest-path <Cargo.toml>]`: check every package of the
/// workspace, the repository root by default, against the config boundary.
pub(crate) fn execute(args: &[String]) -> Result<(), String> {
  let manifest = match args {
    | [] => ROOT_MANIFEST,
    | [flag, path] if flag == "--manifest-path" => path.as_str(),
    | _ => return Err("usage: crate-boundary [--manifest-path <Cargo.toml>]".into()),
  };
  let output = Command::new("cargo")
    .args(["metadata", "--format-version", "1", "--no-deps", "--offline", "--manifest-path", manifest])
    .output()
    .map_err(|err| format!("crate-boundary: cannot run cargo metadata: {err}"))?;
  if !output.status.success() {
    return Err(format!("crate-boundary: cargo metadata failed: {}", String::from_utf8_lossy(&output.stderr)));
  }
  let metadata: Metadata = serde_json::from_slice(&output.stdout)
    .map_err(|err| format!("crate-boundary: cannot read cargo metadata: {err}"))?;
  let found = violations(&metadata)?;
  if found.is_empty() {
    println!("crate-boundary: ok ({} packages)", metadata.packages.len());
    Ok(())
  } else {
    Err(found.join("\n"))
  }
}
