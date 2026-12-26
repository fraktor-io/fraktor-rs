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

//! How a [`DeploymentSection`], this workspace's `Config` of a deployment, crosses the wire
//! (`MiscMessageSerializer.scala:177-179, 553-556`).

use alloc::{
  collections::BTreeMap,
  format,
  string::{String, ToString},
  vec::Vec,
};
use core::{str::FromStr, time::Duration};

use fraktor_actor_kernel::kernel::{
  actor::deploy::{
    DeploymentSection, DeploymentValue, NumberOfInstances, OptimalSizeExploringResizerSection, ResizerSection,
    RouterSelection,
  },
  serialization::{SerializationError, SerializationErrorKind},
};
use fraktor_actor_kernel_domain::actor::DeploySetting;

use super::config_json::ConfigJson;

type Fields = BTreeMap<String, ConfigJson>;

/// Writes and reads the keys of `pekko.actor.deployment` as the JSON of a `Config`.
pub(in crate::kernel::serialization) struct SectionFormat;

impl SectionFormat {
  const POOL_DISPATCHER: &'static str = "pool-dispatcher";
  const RESIZER: &'static str = "resizer";
  const EXPLORING_RESIZER: &'static str = "optimal-size-exploring-resizer";
  /// The names of `Config.getDuration`, in nanoseconds.
  const UNITS: [(&'static [&'static str], u128); 7] = [
    (&["ns", "nano", "nanos", "nanosecond", "nanoseconds"], 1),
    (&["us", "micro", "micros", "microsecond", "microseconds"], 1_000),
    (&["", "ms", "milli", "millis", "millisecond", "milliseconds"], 1_000_000),
    (&["s", "second", "seconds"], 1_000_000_000),
    (&["m", "minute", "minutes"], 60_000_000_000),
    (&["h", "hour", "hours"], 3_600_000_000_000),
    (&["d", "day", "days"], 86_400_000_000_000),
  ];

  /// Writes the keys that `section` gives.
  pub(in crate::kernel::serialization) fn encode(section: &DeploymentSection) -> Result<Vec<u8>, SerializationError> {
    if section.pool_dispatcher.given().is_some() {
      return Err(Self::invalid(Self::POOL_DISPATCHER, "its settings cannot be sent"));
    }
    let mut fields = Fields::new();
    for (path, value) in &section.settings {
      let value = ConfigJson::from_value(value).map_err(|reason| Self::invalid(path, &reason))?;
      Self::put(&mut fields, path, value)?;
    }
    let mut give =
      |path: &str, value: Option<ConfigJson>| value.map_or(Ok(()), |value| Self::put(&mut fields, path, value));
    give("router", section.router.given().map(Self::router))?;
    give(
      "nr-of-instances",
      section.nr_of_instances.given().map(|instances| match instances {
        | NumberOfInstances::Value(value) => ConfigJson::Literal(value.to_string()),
        | NumberOfInstances::NotANumber(text) => ConfigJson::Text(text.clone()),
      }),
    )?;
    give("within", section.within.given().map(Self::duration))?;
    give("virtual-nodes-factor", section.virtual_nodes_factor.given().map(Self::literal))?;
    give("dispatcher", section.dispatcher.given().cloned().map(ConfigJson::Text))?;
    give("mailbox", section.mailbox.given().cloned().map(ConfigJson::Text))?;
    give("tail-chopping-router.interval", section.tail_chopping_interval.given().map(Self::duration))?;
    let paths = |paths: &Vec<String>| ConfigJson::List(paths.iter().cloned().map(ConfigJson::Text).collect());
    give("routees.paths", section.routees_paths.given().map(paths))?;
    if section.pool_dispatcher_given {
      Self::object(&mut fields, Self::POOL_DISPATCHER)?;
    }
    if let Some(resizer) = section.resizer.given() {
      Self::put_resizer(Self::object(&mut fields, Self::RESIZER)?, resizer)?;
    }
    if let Some(resizer) = section.optimal_size_exploring_resizer.given() {
      Self::put_exploring_resizer(Self::object(&mut fields, Self::EXPLORING_RESIZER)?, resizer)?;
    }
    Ok(ConfigJson::Object(fields).render().into_bytes())
  }

  fn put_resizer(fields: &mut Fields, resizer: &ResizerSection) -> Result<(), SerializationError> {
    let mut give = |key: &str, value: Option<ConfigJson>| value.map_or(Ok(()), |value| Self::put(fields, key, value));
    give("enabled", resizer.enabled.given().map(Self::literal))?;
    give("lower-bound", resizer.lower_bound.given().map(Self::literal))?;
    give("upper-bound", resizer.upper_bound.given().map(Self::literal))?;
    give("pressure-threshold", resizer.pressure_threshold.given().map(Self::literal))?;
    give("rampup-rate", resizer.rampup_rate.given().copied().map(Self::double))?;
    give("backoff-threshold", resizer.backoff_threshold.given().copied().map(Self::double))?;
    give("backoff-rate", resizer.backoff_rate.given().copied().map(Self::double))?;
    give("messages-per-resize", resizer.messages_per_resize.given().map(Self::literal))
  }

  fn put_exploring_resizer(
    fields: &mut Fields,
    resizer: &OptimalSizeExploringResizerSection,
  ) -> Result<(), SerializationError> {
    let mut give = |key: &str, value: Option<ConfigJson>| value.map_or(Ok(()), |value| Self::put(fields, key, value));
    give("enabled", resizer.enabled.given().map(Self::literal))?;
    give("lower-bound", resizer.lower_bound.given().map(Self::literal))?;
    give("upper-bound", resizer.upper_bound.given().map(Self::literal))?;
    give(
      "chance-of-ramping-down-when-full",
      resizer.chance_of_ramping_down_when_full.given().copied().map(Self::double),
    )?;
    give("action-interval", resizer.action_interval.given().map(Self::duration))?;
    give("downsize-after-underutilized-for", resizer.downsize_after_underutilized_for.given().map(Self::duration))?;
    give("optimization-range", resizer.optimization_range.given().map(Self::literal))?;
    give("explore-step-size", resizer.explore_step_size.given().copied().map(Self::double))?;
    give("chance-of-exploration", resizer.chance_of_exploration.given().copied().map(Self::double))?;
    give("downsize-ratio", resizer.downsize_ratio.given().copied().map(Self::double))?;
    give("weight-of-latest-metric", resizer.weight_of_latest_metric.given().copied().map(Self::double))
  }

  fn router(router: &RouterSelection) -> ConfigJson {
    ConfigJson::Text(String::from(match router {
      | RouterSelection::FromCode => "from-code",
      | other => other.fqcn(),
    }))
  }

  fn literal(value: &impl ToString) -> ConfigJson {
    ConfigJson::Literal(value.to_string())
  }

  /// JSON has no number for a value that is not finite, so it is written as its name.
  fn double(value: f64) -> ConfigJson {
    match value {
      | finite if finite.is_finite() => ConfigJson::Literal(finite.to_string()),
      | nan if nan.is_nan() => ConfigJson::Text(String::from("NaN")),
      | infinite => ConfigJson::Text(String::from(if infinite > 0.0 { "Infinity" } else { "-Infinity" })),
    }
  }

  fn duration(value: &Duration) -> ConfigJson {
    ConfigJson::Text(format!("{}ns", value.as_nanos()))
  }

  /// Sets the key at `path`.
  fn put(fields: &mut Fields, path: &str, value: ConfigJson) -> Result<(), SerializationError> {
    let mut parents = Self::parts(path)?;
    let Some(key) = parents.pop() else {
      return Err(Self::invalid(path, "it names no key"));
    };
    let parent = Self::object_at(fields, &parents)?;
    if parent.contains_key(&key) {
      return Err(Self::invalid(path, "the key is given twice"));
    }
    parent.insert(key, value);
    Ok(())
  }

  /// The object at `path`, which is made when nothing is there.
  fn object<'f>(fields: &'f mut Fields, path: &str) -> Result<&'f mut Fields, SerializationError> {
    Self::object_at(fields, &Self::parts(path)?)
  }

  fn object_at<'f>(fields: &'f mut Fields, parts: &[String]) -> Result<&'f mut Fields, SerializationError> {
    let mut current = fields;
    for (index, part) in parts.iter().enumerate() {
      let entry = current.entry(part.clone()).or_insert_with(|| ConfigJson::Object(Fields::new()));
      current = match entry {
        | ConfigJson::Object(nested) => nested,
        | _ => {
          let taken: Vec<String> = parts[..=index].iter().cloned().map(Self::part).collect();
          return Err(Self::invalid(&taken.join("."), "the key holds a value and an object"));
        },
      };
    }
    Ok(current)
  }

  /// The parts of `path`, which dots separate. A part in quotes is a JSON string and may hold dots.
  fn parts(path: &str) -> Result<Vec<String>, SerializationError> {
    let mut parts = Vec::new();
    let mut rest = path;
    loop {
      let after = if rest.starts_with('"') {
        let (part, after) = ConfigJson::parse_leading_text(rest).map_err(|reason| Self::invalid(path, &reason))?;
        parts.push(part);
        after
      } else {
        let (part, after) = rest.split_at(rest.find('.').unwrap_or(rest.len()));
        if part.is_empty() {
          return Err(Self::invalid(path, "a part of the key is empty"));
        }
        parts.push(String::from(part));
        after
      };
      if after.is_empty() {
        return Ok(parts);
      }
      rest = after.strip_prefix('.').ok_or_else(|| Self::invalid(path, "a quoted part goes on after its quotes"))?;
    }
  }

  /// Writes `key` as a part of a path, in quotes when [`parts`](Self::parts) would not read it back otherwise.
  fn part(key: String) -> String {
    if key.is_empty() || key.contains('.') || key.starts_with('"') {
      ConfigJson::Text(key).render()
    } else {
      key
    }
  }

  /// Reads a section. The keys it has no field for go to its `settings` by their paths and with
  /// their types.
  pub(in crate::kernel::serialization) fn decode(bytes: &[u8]) -> Result<DeploymentSection, SerializationError> {
    if bytes.is_empty() {
      return Ok(DeploymentSection::empty());
    }
    let parsed = ConfigJson::parse(&String::from_utf8_lossy(bytes)).map_err(|reason| Self::malformed(&reason))?;
    let ConfigJson::Object(mut fields) = parsed else {
      return Err(Self::malformed("the root is no object"));
    };
    let root = &mut fields;
    let mut section = DeploymentSection {
      router: Self::text(root, "router")?
        .map_or(DeploySetting::NotGiven, |name| RouterSelection::from_setting(&name).into()),
      nr_of_instances: Self::instances(root)?,
      within: Self::read(root, "within", Self::parse_duration)?,
      virtual_nodes_factor: Self::number(root, "virtual-nodes-factor")?,
      dispatcher: Self::text(root, "dispatcher")?.map_or(DeploySetting::NotGiven, DeploySetting::Given),
      mailbox: Self::text(root, "mailbox")?.map_or(DeploySetting::NotGiven, DeploySetting::Given),
      ..DeploymentSection::empty()
    };
    if let Some(mut nested) = Self::take_object(root, Self::RESIZER)? {
      section.resizer = Self::resizer(&mut nested)?.into();
      Self::put_back(root, Self::RESIZER, nested, false);
    }
    if let Some(mut nested) = Self::take_object(root, Self::EXPLORING_RESIZER)? {
      section.optimal_size_exploring_resizer = Self::exploring_resizer(&mut nested)?.into();
      Self::put_back(root, Self::EXPLORING_RESIZER, nested, false);
    }
    if let Some(nested) = Self::take_object(root, Self::POOL_DISPATCHER)? {
      if !nested.is_empty() {
        return Err(Self::invalid(Self::POOL_DISPATCHER, "its settings cannot be read"));
      }
      section.pool_dispatcher_given = true;
    }
    // An object without keys stays a setting here: no field of the section says that it was there.
    if let Some(mut nested) = Self::take_object(root, "routees")? {
      let is_bare = nested.is_empty();
      section.routees_paths = Self::paths(&mut nested)?;
      Self::put_back(root, "routees", nested, is_bare);
    }
    if let Some(mut nested) = Self::take_object(root, "tail-chopping-router")? {
      let is_bare = nested.is_empty();
      section.tail_chopping_interval = Self::read(&mut nested, "interval", Self::parse_duration)?;
      Self::put_back(root, "tail-chopping-router", nested, is_bare);
    }
    Self::collect_settings("", fields, &mut section.settings);
    Ok(section)
  }

  fn resizer(fields: &mut Fields) -> Result<ResizerSection, SerializationError> {
    Ok(ResizerSection {
      enabled: Self::read(fields, "enabled", Self::parse_flag)?,
      lower_bound: Self::number(fields, "lower-bound")?,
      upper_bound: Self::number(fields, "upper-bound")?,
      pressure_threshold: Self::number(fields, "pressure-threshold")?,
      rampup_rate: Self::number(fields, "rampup-rate")?,
      backoff_threshold: Self::number(fields, "backoff-threshold")?,
      backoff_rate: Self::number(fields, "backoff-rate")?,
      messages_per_resize: Self::number(fields, "messages-per-resize")?,
    })
  }

  fn exploring_resizer(fields: &mut Fields) -> Result<OptimalSizeExploringResizerSection, SerializationError> {
    Ok(OptimalSizeExploringResizerSection {
      enabled: Self::read(fields, "enabled", Self::parse_flag)?,
      lower_bound: Self::number(fields, "lower-bound")?,
      upper_bound: Self::number(fields, "upper-bound")?,
      chance_of_ramping_down_when_full: Self::number(fields, "chance-of-ramping-down-when-full")?,
      action_interval: Self::read(fields, "action-interval", Self::parse_duration)?,
      downsize_after_underutilized_for: Self::read(fields, "downsize-after-underutilized-for", Self::parse_duration)?,
      optimization_range: Self::number(fields, "optimization-range")?,
      explore_step_size: Self::number(fields, "explore-step-size")?,
      chance_of_exploration: Self::number(fields, "chance-of-exploration")?,
      downsize_ratio: Self::number(fields, "downsize-ratio")?,
      weight_of_latest_metric: Self::number(fields, "weight-of-latest-metric")?,
    })
  }

  fn instances(fields: &mut Fields) -> Result<DeploySetting<NumberOfInstances>, SerializationError> {
    Ok(Self::text(fields, "nr-of-instances")?.map_or(DeploySetting::NotGiven, |text| {
      DeploySetting::Given(match text.parse() {
        | Ok(value) => NumberOfInstances::Value(value),
        | Err(_) => NumberOfInstances::NotANumber(text),
      })
    }))
  }

  fn paths(fields: &mut Fields) -> Result<DeploySetting<Vec<String>>, SerializationError> {
    let items = match fields.remove("paths") {
      | None | Some(ConfigJson::Null) => return Ok(DeploySetting::NotGiven),
      | Some(ConfigJson::List(items)) => items,
      | Some(_) => return Err(Self::invalid("routees.paths", "it is no list")),
    };
    let paths: Option<Vec<String>> = items.iter().map(|path| path.scalar().map(String::from)).collect();
    paths.map(DeploySetting::Given).ok_or_else(|| Self::invalid("routees.paths", "it holds more than texts"))
  }

  fn take_object(fields: &mut Fields, key: &str) -> Result<Option<Fields>, SerializationError> {
    match fields.remove(key) {
      | None | Some(ConfigJson::Null) => Ok(None),
      | Some(ConfigJson::Object(nested)) => Ok(Some(nested)),
      | Some(_) => Err(Self::invalid(key, "it is no object")),
    }
  }

  /// Puts back what is left of an object after its known keys are taken.
  fn put_back(fields: &mut Fields, key: &str, rest: Fields, keeps_empty: bool) {
    if keeps_empty || !rest.is_empty() {
      fields.insert(String::from(key), ConfigJson::Object(rest));
    }
  }

  fn text(fields: &mut Fields, key: &str) -> Result<Option<String>, SerializationError> {
    match fields.remove(key) {
      | None | Some(ConfigJson::Null) => Ok(None),
      | Some(value) => {
        value.scalar().map(|text| Some(String::from(text))).ok_or_else(|| Self::invalid(key, "it is no single value"))
      },
    }
  }

  fn read<T>(
    fields: &mut Fields,
    key: &str,
    parse: impl FnOnce(&str) -> Option<T>,
  ) -> Result<DeploySetting<T>, SerializationError> {
    let Some(text) = Self::text(fields, key)? else {
      return Ok(DeploySetting::NotGiven);
    };
    let value = parse(text.trim()).ok_or_else(|| Self::invalid(key, &format!("[{text}] has the wrong type")))?;
    Ok(DeploySetting::Given(value))
  }

  fn number<T: FromStr>(fields: &mut Fields, key: &str) -> Result<DeploySetting<T>, SerializationError> {
    Self::read(fields, key, |text| text.parse().ok())
  }

  /// The names of `Config.getBoolean`, which takes them in lower case only.
  fn parse_flag(text: &str) -> Option<bool> {
    match text {
      | "true" | "yes" | "on" => Some(true),
      | "false" | "no" | "off" => Some(false),
      | _ => None,
    }
  }

  fn parse_duration(text: &str) -> Option<Duration> {
    let (number, unit) = text.split_at(text.find(|character: char| character.is_alphabetic()).unwrap_or(text.len()));
    let (_, nanos) = Self::UNITS.iter().find(|(names, _)| names.contains(&unit))?;
    let number = number.trim();
    let total = match number.parse::<u128>() {
      | Ok(whole) => whole.checked_mul(*nanos)?,
      | Err(_) => {
        let fraction = number.parse::<f64>().ok().filter(|fraction| fraction.is_finite() && *fraction >= 0.0)?;
        (fraction * *nanos as f64) as u128
      },
    };
    let seconds = u64::try_from(total / 1_000_000_000).ok()?;
    Some(Duration::new(seconds, (total % 1_000_000_000) as u32))
  }

  fn collect_settings(prefix: &str, fields: Fields, settings: &mut BTreeMap<String, DeploymentValue>) {
    for (key, value) in fields {
      let part = Self::part(key);
      let path = if prefix.is_empty() { part } else { format!("{prefix}.{part}") };
      match value {
        | ConfigJson::Object(nested) if !nested.is_empty() => Self::collect_settings(&path, nested, settings),
        | leaf => {
          settings.insert(path, leaf.into_value());
        },
      }
    }
  }

  fn invalid(key: &str, reason: &str) -> SerializationError {
    Self::malformed(&format!("key [{key}]: {reason}"))
  }

  fn malformed(reason: &str) -> SerializationError {
    SerializationError::new(SerializationErrorKind::NotSerializable, format!("Invalid Config: {reason}"))
  }
}
