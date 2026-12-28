// SPDX-License-Identifier: Apache-2.0
//! `xtask cluster-boundary`: judges the dependencies from and into the cluster crates for
//! `scripts/check_crate_dependencies.py` (#884). Standard input holds a JSON array with the packages
//! of `cargo metadata`, and standard output gets one object for each of them in the same order.

use std::io::{stdin, stdout, Read, Write};

use crate_boundary_domain::{
  edge_verdict, source_of, ClusterCrate, ClusterName, ClusterSource, ClusterTarget, ClusterVerdict,
};
use serde::{Deserialize, Serialize};

use crate::crate_boundary::dependency_kind;

const USAGE: &str = "usage: xtask cluster-boundary < packages.json";
const FAMILY_PREFIXES: [&str; 3] = ["fraktor-coordination", "fraktor-cluster", "fraktor-distributed-data"];
const LOGGING_FACADES: [&str; 5] = ["log", "tracing", "tracing-core", "tracing-log", "tracing-subscriber"];

#[derive(Deserialize)]
struct Package {
  name:         String,
  dependencies: Vec<Dependency>,
}

#[derive(Deserialize)]
struct Dependency {
  name: String,
  kind: Option<String>,
  path: Option<String>,
}

#[derive(Serialize)]
struct Finding {
  /// The position in `dependencies` of the edge.
  dependency: usize,
  reason:     &'static str,
}

#[derive(Serialize)]
struct Judged {
  /// `registered` or `unregistered` for a name of the cluster family, null for every other name.
  /// No other table judges a registered crate.
  family:   Option<&'static str>,
  findings: Vec<Finding>,
}

fn cluster_crate(name: &str) -> Option<ClusterCrate> {
  match name {
    | "fraktor-coordination" => Some(ClusterCrate::Coordination),
    | "fraktor-coordination-kernel-domain" => Some(ClusterCrate::CoordinationDomain),
    | "fraktor-cluster-kernel-domain" => Some(ClusterCrate::ClusterDomain),
    | "fraktor-cluster-kernel" => Some(ClusterCrate::ClusterKernel),
    | "fraktor-cluster" => Some(ClusterCrate::ClusterBundle),
    | "fraktor-cluster-tools" => Some(ClusterCrate::ClusterTools),
    | "fraktor-cluster-typed" => Some(ClusterCrate::ClusterTyped),
    | "fraktor-distributed-data-kernel-domain" => Some(ClusterCrate::DdataDomain),
    | "fraktor-distributed-data-port" => Some(ClusterCrate::DdataPort),
    | "fraktor-distributed-data-kernel" => Some(ClusterCrate::DdataKernel),
    | "fraktor-distributed-data-adaptor-lmdb" => Some(ClusterCrate::DdataAdaptorLmdb),
    | "fraktor-distributed-data" => Some(ClusterCrate::DdataBundle),
    | "fraktor-cluster-sharding-kernel-domain" => Some(ClusterCrate::ShardingDomain),
    | "fraktor-cluster-sharding-kernel" => Some(ClusterCrate::ShardingKernel),
    | "fraktor-cluster-sharding" => Some(ClusterCrate::ShardingBundle),
    | "fraktor-cluster-sharding-typed" => Some(ClusterCrate::ShardingTyped),
    | _ => None,
  }
}

fn cluster_name(name: &str) -> ClusterName {
  ClusterName {
    registered:     cluster_crate(name),
    in_family:      FAMILY_PREFIXES.iter().any(|prefix| name.starts_with(prefix)),
    in_persistence: name.starts_with("fraktor-persistence"),
  }
}

/// A crate of the repository counts by name whatever its source, as in `crate-boundary`.
fn cluster_target(dependency: &Dependency) -> ClusterTarget {
  if let Some(krate) = cluster_crate(&dependency.name) {
    return ClusterTarget::Cluster(krate);
  }
  match dependency.name.as_str() {
    | "fraktor-actor-port" => ClusterTarget::ActorPort,
    | "fraktor-actor-kernel-domain" => ClusterTarget::ActorKernelDomain,
    | "fraktor-actor-kernel" => ClusterTarget::ActorKernel,
    | "fraktor-actor" => ClusterTarget::ActorBundle,
    | "fraktor-actor-typed" => ClusterTarget::ActorTyped,
    | "fraktor-remote-kernel" => ClusterTarget::RemoteKernel,
    | "fraktor-remote" => ClusterTarget::RemoteBundle,
    | "fraktor-config-kernel" => ClusterTarget::ConfigKernel,
    | "parking_lot" => ClusterTarget::ParkingLot,
    | name if dependency.path.is_some() || name.starts_with("fraktor-") => ClusterTarget::OtherLocal,
    | name if LOGGING_FACADES.contains(&name) => ClusterTarget::LoggingFacade,
    | _ => ClusterTarget::OtherExternal,
  }
}

fn reason(verdict: ClusterVerdict) -> Option<&'static str> {
  match verdict {
    | ClusterVerdict::Allowed => None,
    | ClusterVerdict::WrongDirection => Some("wrong-direction"),
    | ClusterVerdict::FacadeInKernel => Some("logging-facade"),
    | ClusterVerdict::UnapprovedExternal => Some("external-crate"),
  }
}

fn judge(package: &Package) -> Result<Judged, String> {
  let source = source_of(cluster_name(&package.name));
  let mut findings = Vec::new();
  for (position, dependency) in package.dependencies.iter().enumerate() {
    let kind = dependency_kind(dependency.kind.as_deref())?;
    if let Some(reason) = reason(edge_verdict(source, cluster_target(dependency), kind)) {
      findings.push(Finding { dependency: position, reason });
    }
  }
  let family = match source {
    | ClusterSource::Registered(_) => Some("registered"),
    | ClusterSource::Unregistered => Some("unregistered"),
    | ClusterSource::Persistence | ClusterSource::Outside => None,
  };
  Ok(Judged { family, findings })
}

pub(super) fn execute(args: &[String]) -> Result<(), String> {
  if !args.is_empty() {
    return Err(USAGE.into());
  }
  let mut input = String::new();
  stdin().read_to_string(&mut input).map_err(|e| format!("cluster-boundary: cannot read the packages: {e}"))?;
  let packages: Vec<Package> =
    serde_json::from_str(&input).map_err(|e| format!("cluster-boundary: malformed packages: {e}"))?;
  let judged = packages.iter().map(judge).collect::<Result<Vec<_>, _>>()?;
  let output = serde_json::to_string(&judged).map_err(|e| format!("cluster-boundary: {e}"))?;
  writeln!(stdout(), "{output}").map_err(|e| format!("cluster-boundary: cannot write the verdicts: {e}"))
}
