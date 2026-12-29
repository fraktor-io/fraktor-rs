// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The deployer of a system with remoting.

use alloc::{collections::BTreeMap, format, string::String, vec::Vec};

use fraktor_actor_domain::actor::Address;
use fraktor_actor_kernel::kernel::{
  actor::{
    address::AddressFromUriString,
    deploy::{
      CustomRouterRegistry, Deploy, DeployError, DeployedRouter, Deployer, DeploymentSection, DeploymentValue,
      DeploymentValueError,
    },
    error::ConfigurationError,
  },
  routing::router_config::RouterConfig,
};
use fraktor_config_kernel::{
  value::{ConfigObject, ConfigValue, Origin},
  Config,
};
use fraktor_remote_domain::remote_deployer::{
  DeployParseVerdict, PathHead, RemoteNodeName, RemotePathStrip, RouterShape, SettingForm, SettingReading, TargetNodes,
};

use super::RemoteScope;
use crate::kernel::routing::RemoteRouterConfig;

/// Reads the sections of a deployment, with the keys `remote` and `target.nodes` that remoting adds.
///
/// Mirrors `org.apache.pekko.remote.RemoteDeployer` (`RemoteDeployer.scala:35-55`), which overrides
/// `Deployer.parseConfig`. The result is a [`Deployer`], so a system takes it as it takes any other one.
///
/// No provider creates an actor on another node by such a deployment yet.
#[derive(Clone, Copy, Debug)]
pub struct RemoteDeployer;

impl RemoteDeployer {
  /// The key of the node that an actor is deployed on.
  const REMOTE: &'static str = "remote";
  /// The key of the nodes that the routees of a pool are deployed on.
  const TARGET_NODES: [&'static str; 2] = ["target", "nodes"];

  /// Builds a deployer from the key and the section of each deployment, as
  /// [`Deployer::from_sections_with_routers`] does.
  ///
  /// `remote` puts the actor on that node ([`RemoteScope`]). Without it, `target.nodes` puts the routees of a pool on
  /// those nodes ([`RemoteRouterConfig`]). A group and an actor without a router keep their deployment.
  ///
  /// # Errors
  ///
  /// As [`Deployer::from_sections_with_routers`], and [`DeployError::Configuration`] for a `remote` that is no
  /// address, and for an item of `target.nodes` that is none, whatever router the section has
  /// (`RemoteDeployer.scala:41-46`). A value of another type is refused too, such as an object at `remote` or a
  /// `target` that is no object: only a key that is not written reads as blank.
  pub fn from_sections(
    sections: impl IntoIterator<Item = (String, DeploymentSection)>,
    routers: &CustomRouterRegistry,
  ) -> Result<Deployer, DeployError> {
    let mut deployer = Deployer::default();
    for (key, section) in sections {
      if let Some(deploy) = Deployer::parse_section(key, section, routers)? {
        deployer.deploy(Self::with_remoting(deploy).map_err(DeployError::Configuration)?)?;
      }
    }
    Ok(deployer)
  }

  /// Looks up the deployment of the actor whose path has `elements`, which other systems may have created.
  ///
  /// Mirrors the `lookupRemotes` of `RemoteActorRefProvider.actorOf` (`RemoteActorRefProvider.scala:456-471`). An
  /// actor that another system deployed here lives below `remote/<protocol>/<host and port>`, once for each hop.
  /// Its deployment is the one of the path behind the hops.
  #[must_use]
  pub fn lookup_remotes<'d>(deployer: &'d Deployer, elements: &[&str]) -> Option<&'d Deploy> {
    let (mut rest, mut is_below_hop) = (elements, false);
    loop {
      match RemotePathStrip::of(Self::head(rest), is_below_hop) {
        | RemotePathStrip::LookUpBelow => return deployer.lookup(rest.get(1..)?),
        | RemotePathStrip::DropHop => {
          rest = rest.get(RemotePathStrip::HOP_ELEMENTS..).unwrap_or_default();
          is_below_hop = true;
        },
        | RemotePathStrip::NoDeployment => return None,
      }
    }
  }

  fn head(elements: &[&str]) -> PathHead {
    match elements.first() {
      | None => PathHead::End,
      | Some(&"remote") => PathHead::Remote,
      | Some(&"user") => PathHead::User,
      | Some(&"system") => PathHead::System,
      | Some(_) => PathHead::Other,
    }
  }

  fn with_remoting(deploy: Deploy) -> Result<Deploy, ConfigurationError> {
    let remote = Self::remote(&deploy)?;
    let node = AddressFromUriString::try_apply(&remote);
    let name = match &node {
      | Some(_) => RemoteNodeName::Address,
      | None if remote.is_empty() => RemoteNodeName::Blank,
      | None => RemoteNodeName::Unparseable,
    };
    // `target.nodes` is not looked at when there is a `remote`.
    let targets = if name == RemoteNodeName::Blank { Self::target_nodes(&deploy)? } else { Vec::new() };
    let nodes: Option<Vec<Address>> = targets.iter().map(|text| AddressFromUriString::try_apply(text)).collect();
    let judged = match &nodes {
      | None => TargetNodes::Malformed,
      | Some(nodes) if nodes.is_empty() => TargetNodes::Empty,
      | Some(_) => TargetNodes::Addresses,
    };
    let router = deploy.router.in_code();
    let shape = match &router {
      | DeployedRouter::NoRouter => RouterShape::NoRouter,
      | DeployedRouter::PoolConfig(_) => RouterShape::Pool,
      | _ => RouterShape::Other,
    };
    match (DeployParseVerdict::of(name, judged, shape), node, nodes, router) {
      | (DeployParseVerdict::UseRemoteScope, Some(node), ..) => {
        Ok(Deploy { scope: RemoteScope { node }.into(), ..deploy })
      },
      | (DeployParseVerdict::RefuseNodeName, ..) => {
        Err(ConfigurationError::new(format!("unparseable remote node name [{remote}]")))
      },
      | (DeployParseVerdict::RefuseTargetNodes, ..) => {
        let malformed = targets.iter().find(|text| AddressFromUriString::try_apply(text).is_none());
        Err(ConfigurationError::new(format!("Malformed URL: {}", malformed.map_or("", String::as_str))))
      },
      | (DeployParseVerdict::WrapPool, _, Some(nodes), DeployedRouter::PoolConfig(pool)) => {
        // The section keeps the pool, so that each router that it heads takes a fresh exploring resizer.
        let remote: RouterConfig = RemoteRouterConfig::new(pool, nodes)?.into();
        let router = deploy.router.with_routee_placement(remote.routee_placement().cloned());
        Ok(Deploy { router, ..deploy })
      },
      | _ => Ok(deploy),
    }
  }

  /// `getString("remote")`, which `reference.conf` sets to the empty text.
  fn remote(deploy: &Deploy) -> Result<String, ConfigurationError> {
    let value = deploy.section.setting(&[Self::REMOTE]);
    match (Self::form_at(&value).read_as_text(), value) {
      | (SettingReading::Default, _) => Some(String::new()),
      | (SettingReading::Written, Ok(Some(value))) => Self::text(&value),
      | _ => None,
    }
    .ok_or_else(|| Self::wrong_type(deploy, Self::REMOTE, "STRING"))
  }

  /// `getStringList("target.nodes")`, which `reference.conf` sets to the empty list.
  fn target_nodes(deploy: &Deploy) -> Result<Vec<String>, ConfigurationError> {
    let value = deploy.section.setting(&Self::TARGET_NODES);
    match (Self::form_at(&value).read_as_list(), value) {
      | (SettingReading::Default, _) => Some(Vec::new()),
      | (SettingReading::Written, Ok(Some(value))) => Self::items(value).iter().map(Self::text).collect(),
      | _ => None,
    }
    .ok_or_else(|| Self::wrong_type(deploy, &Self::TARGET_NODES.join("."), "list of STRING"))
  }

  fn form_at(value: &Result<Option<DeploymentValue>, DeploymentValueError>) -> SettingForm {
    match value {
      | Ok(None) => SettingForm::Missing,
      | Ok(Some(value)) => Self::form(value),
      | Err(DeploymentValueError::NotAnObject) => SettingForm::BelowValue,
      | Err(DeploymentValueError::NotResolved) => SettingForm::Unresolved,
    }
  }

  fn form(value: &DeploymentValue) -> SettingForm {
    match value {
      | DeploymentValue::Null => SettingForm::Null,
      | DeploymentValue::Boolean(_) | DeploymentValue::Number(_) | DeploymentValue::Text(_) => SettingForm::Scalar,
      | DeploymentValue::List(_) => SettingForm::List,
      | DeploymentValue::Object(fields) if !Self::indexes(fields).is_empty() => SettingForm::IndexedObject,
      | DeploymentValue::Object(_) => SettingForm::Object,
      | DeploymentValue::Substitution(_) | DeploymentValue::DelayedMerge(_) => SettingForm::Unresolved,
    }
  }

  /// The items of a list, or the values of an object whose keys are numbers, in the order of the numbers.
  fn items(value: DeploymentValue) -> Vec<DeploymentValue> {
    match value {
      | DeploymentValue::List(items) => items,
      | DeploymentValue::Object(mut fields) => {
        Self::indexes(&fields).iter().filter_map(|index| fields.remove(index)).collect()
      },
      | _ => Vec::new(),
    }
  }

  /// The keys that are numbers, in their order. `Config::get_string_list` picks and sorts them, as it does for an
  /// object that it reads as a list.
  fn indexes(fields: &BTreeMap<String, DeploymentValue>) -> Vec<String> {
    let origin = || Origin::new("deployment", 1);
    let keys = fields.keys().map(|key| (key.clone(), ConfigValue::String(key.clone(), origin()))).collect();
    let root = [(String::from("keys"), ConfigValue::Object(ConfigObject::new(keys, origin())))].into();
    Config::from_object(ConfigObject::new(root, origin())).get_string_list("keys").unwrap_or_default()
  }

  /// The value as a text, which `getString` and each item of `getStringList` take.
  fn text(value: &DeploymentValue) -> Option<String> {
    value.as_text().ok().flatten().map(String::from)
  }

  fn wrong_type(deploy: &Deploy, key: &str, expected: &str) -> ConfigurationError {
    ConfigurationError::new(format!("[{key}] of [{}] has a type other than {expected}", deploy.path))
  }
}
