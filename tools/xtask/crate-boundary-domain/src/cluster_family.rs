// SPDX-License-Identifier: Apache-2.0
//! The registration and the dependency directions of the cluster crates
//! (`docs/design/cluster-port-plan.md` section 2, #884).
use crate::{ClusterCrate, ClusterName, ClusterSource, ClusterTarget, ClusterVerdict, DependencyKind};

/// Which side of the family a package is on. A registered name wins over what it starts with.
pub fn source_of(facts: ClusterName) -> ClusterSource {
  match facts.registered {
    | Some(krate) => ClusterSource::Registered(krate),
    | None if facts.in_family => ClusterSource::Unregistered,
    | None if facts.in_persistence => ClusterSource::Persistence,
    | None => ClusterSource::Outside,
  }
}

/// Decide one dependency edge of a package. Only the unapproved external crates depend on the kind.
pub fn edge_verdict(source: ClusterSource, target: ClusterTarget, kind: DependencyKind) -> ClusterVerdict {
  match source {
    | ClusterSource::Registered(krate) => outbound_verdict(krate, target, kind),
    | ClusterSource::Persistence => match target {
      | ClusterTarget::Cluster(_) => ClusterVerdict::WrongDirection,
      | _ => ClusterVerdict::Allowed,
    },
    | ClusterSource::Unregistered | ClusterSource::Outside => match target {
      | ClusterTarget::Cluster(
        ClusterCrate::CoordinationDomain
        | ClusterCrate::ClusterDomain
        | ClusterCrate::DdataDomain
        | ClusterCrate::ShardingDomain,
      ) => ClusterVerdict::WrongDirection,
      | _ => ClusterVerdict::Allowed,
    },
  }
}

fn outbound_verdict(krate: ClusterCrate, target: ClusterTarget, kind: DependencyKind) -> ClusterVerdict {
  match target {
    | ClusterTarget::LoggingFacade | ClusterTarget::OtherExternal => external_verdict(krate, target, kind),
    | ClusterTarget::ParkingLot | ClusterTarget::OtherLocal => ClusterVerdict::WrongDirection,
    | _ if directs_to(krate, target) => ClusterVerdict::Allowed,
    | _ => ClusterVerdict::WrongDirection,
  }
}

/// The domain and port crates take nothing at all, and the LMDB crate of the durable store is chosen
/// by the pull request that adds its adaptor (D8).
fn external_verdict(krate: ClusterCrate, target: ClusterTarget, kind: DependencyKind) -> ClusterVerdict {
  match krate {
    | ClusterCrate::CoordinationDomain
    | ClusterCrate::ClusterDomain
    | ClusterCrate::DdataDomain
    | ClusterCrate::DdataPort
    | ClusterCrate::ShardingDomain => ClusterVerdict::WrongDirection,
    | ClusterCrate::DdataAdaptorLmdb => match kind {
      | DependencyKind::Dev => ClusterVerdict::Allowed,
      | _ => ClusterVerdict::UnapprovedExternal,
    },
    | ClusterCrate::ClusterBundle | ClusterCrate::DdataBundle | ClusterCrate::ShardingBundle => ClusterVerdict::Allowed,
    | _ => match target {
      | ClusterTarget::LoggingFacade => ClusterVerdict::FacadeInKernel,
      | _ => ClusterVerdict::Allowed,
    },
  }
}

/// Whether the crate may depend on another crate of the repository, in every kind.
fn directs_to(krate: ClusterCrate, target: ClusterTarget) -> bool {
  match krate {
    | ClusterCrate::CoordinationDomain
    | ClusterCrate::ClusterDomain
    | ClusterCrate::DdataDomain
    | ClusterCrate::DdataPort
    | ClusterCrate::ShardingDomain => false,
    | ClusterCrate::Coordination => coordination_directs_to(target),
    | ClusterCrate::ClusterKernel => cluster_kernel_directs_to(target),
    | ClusterCrate::ClusterTools => cluster_tools_directs_to(target),
    | ClusterCrate::DdataKernel => ddata_kernel_directs_to(target),
    | ClusterCrate::ClusterTyped => cluster_typed_directs_to(target),
    | ClusterCrate::ShardingKernel => sharding_kernel_directs_to(target),
    | ClusterCrate::ShardingTyped => sharding_typed_directs_to(target),
    | ClusterCrate::DdataAdaptorLmdb => matches!(target, ClusterTarget::Cluster(ClusterCrate::DdataPort)),
    | ClusterCrate::ClusterBundle => cluster_bundle_directs_to(target),
    | ClusterCrate::DdataBundle => ddata_bundle_directs_to(target),
    | ClusterCrate::ShardingBundle => sharding_bundle_directs_to(target),
  }
}

fn is_actor_kernel_layer(target: ClusterTarget) -> bool {
  matches!(target, ClusterTarget::ActorPort | ClusterTarget::ActorKernelDomain | ClusterTarget::ActorKernel)
}

/// No other crate names the domain crate of the leases.
fn coordination_directs_to(target: ClusterTarget) -> bool {
  match target {
    | ClusterTarget::Cluster(ClusterCrate::CoordinationDomain) => true,
    | _ => is_actor_kernel_layer(target),
  }
}

/// The join check sends, parses and compares a `Config` (`JoinConfigCompatChecker.scala:40`, #884).
fn cluster_kernel_directs_to(target: ClusterTarget) -> bool {
  match target {
    | ClusterTarget::RemoteKernel | ClusterTarget::ConfigKernel => true,
    | ClusterTarget::Cluster(ClusterCrate::ClusterDomain | ClusterCrate::Coordination) => true,
    | _ => is_actor_kernel_layer(target),
  }
}

fn cluster_tools_directs_to(target: ClusterTarget) -> bool {
  match target {
    | ClusterTarget::RemoteKernel => true,
    | ClusterTarget::Cluster(
      ClusterCrate::ClusterDomain | ClusterCrate::ClusterKernel | ClusterCrate::Coordination,
    ) => true,
    | _ => is_actor_kernel_layer(target),
  }
}

fn ddata_kernel_directs_to(target: ClusterTarget) -> bool {
  match target {
    | ClusterTarget::RemoteKernel => true,
    | ClusterTarget::Cluster(
      ClusterCrate::ClusterDomain | ClusterCrate::ClusterKernel | ClusterCrate::DdataDomain | ClusterCrate::DdataPort,
    ) => true,
    | _ => is_actor_kernel_layer(target),
  }
}

fn cluster_typed_directs_to(target: ClusterTarget) -> bool {
  match target {
    | ClusterTarget::ActorTyped | ClusterTarget::RemoteKernel => true,
    | ClusterTarget::Cluster(
      ClusterCrate::ClusterDomain
      | ClusterCrate::ClusterKernel
      | ClusterCrate::ClusterTools
      | ClusterCrate::Coordination
      | ClusterCrate::DdataDomain
      | ClusterCrate::DdataKernel,
    ) => true,
    | _ => is_actor_kernel_layer(target),
  }
}

/// The edge to the persistence kernel comes with `state-store-mode = persistence`.
fn sharding_kernel_directs_to(target: ClusterTarget) -> bool {
  match target {
    | ClusterTarget::RemoteKernel => true,
    | ClusterTarget::Cluster(
      ClusterCrate::ClusterDomain
      | ClusterCrate::ClusterKernel
      | ClusterCrate::ClusterTools
      | ClusterCrate::Coordination
      | ClusterCrate::DdataDomain
      | ClusterCrate::DdataKernel
      | ClusterCrate::ShardingDomain,
    ) => true,
    | _ => is_actor_kernel_layer(target),
  }
}

fn sharding_typed_directs_to(target: ClusterTarget) -> bool {
  match target {
    | ClusterTarget::ActorTyped => true,
    | ClusterTarget::Cluster(
      ClusterCrate::ClusterDomain
      | ClusterCrate::ClusterKernel
      | ClusterCrate::ClusterTools
      | ClusterCrate::ClusterTyped
      | ClusterCrate::DdataDomain
      | ClusterCrate::DdataKernel
      | ClusterCrate::ShardingDomain
      | ClusterCrate::ShardingKernel,
    ) => true,
    | _ => is_actor_kernel_layer(target),
  }
}

fn cluster_bundle_directs_to(target: ClusterTarget) -> bool {
  matches!(
    target,
    ClusterTarget::ActorKernel
      | ClusterTarget::ActorBundle
      | ClusterTarget::RemoteKernel
      | ClusterTarget::RemoteBundle
      | ClusterTarget::ConfigKernel
      | ClusterTarget::Cluster(ClusterCrate::ClusterKernel | ClusterCrate::Coordination)
  )
}

fn ddata_bundle_directs_to(target: ClusterTarget) -> bool {
  matches!(
    target,
    ClusterTarget::ActorKernel
      | ClusterTarget::ConfigKernel
      | ClusterTarget::Cluster(
        ClusterCrate::DdataKernel
          | ClusterCrate::DdataPort
          | ClusterCrate::DdataAdaptorLmdb
          | ClusterCrate::ClusterKernel
          | ClusterCrate::ClusterBundle
      )
  )
}

fn sharding_bundle_directs_to(target: ClusterTarget) -> bool {
  matches!(
    target,
    ClusterTarget::ActorKernel
      | ClusterTarget::ConfigKernel
      | ClusterTarget::Cluster(
        ClusterCrate::ShardingKernel
          | ClusterCrate::ClusterTools
          | ClusterCrate::ClusterKernel
          | ClusterCrate::ClusterBundle
          | ClusterCrate::DdataKernel
          | ClusterCrate::DdataBundle
      )
  )
}
