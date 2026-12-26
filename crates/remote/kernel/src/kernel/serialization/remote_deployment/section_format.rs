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

//! Between a [`DeploymentSection`], this workspace's `Config` of a deployment, and the [`Config`] that
//! crosses the wire (`DaemonMsgCreateSerializer.scala:59-90, 120-180`).

use alloc::{
  collections::BTreeMap,
  format,
  string::{String, ToString},
  vec::Vec,
};
use core::time::Duration;

use fraktor_actor_kernel::kernel::{
  actor::deploy::{
    DeploymentSection, DeploymentValue, NumberOfInstances, OptimalSizeExploringResizerSection, ResizerSection,
    RouterSelection,
  },
  serialization::SerializationError,
};
use fraktor_actor_kernel_domain::actor::DeploySetting;

use super::{config::Config, config_json::ConfigJson};

type Fields = BTreeMap<String, ConfigJson>;

/// Gives the keys of `pekko.actor.deployment` to a [`Config`], and takes them from one.
pub(super) struct SectionFormat;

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

  /// The configuration with the keys that `section` gives. A value in `settings` that reads as its field
  /// stands for that field, so it leaves as it came (`DaemonMsgCreateSerializer.scala:62-67`).
  pub(super) fn to_config(section: &DeploymentSection) -> Result<Config, SerializationError> {
    if section.pool_dispatcher.given().is_some() {
      return Err(Self::invalid(Self::POOL_DISPATCHER, "its settings cannot be sent"));
    }
    let mut fields = Fields::new();
    for (path, value) in &section.settings {
      let value = ConfigJson::from_value(value, 1).map_err(|reason| Self::invalid(path, &reason))?;
      Self::put(&mut fields, path, value)?;
    }
    let as_read = Self::known_fields(&Self::read_section(&fields))?;
    Self::add_known(&mut fields, Self::known_fields(section)?, &as_read)?;
    Ok(Config::new(ConfigJson::into_values(fields)))
  }

  /// Adds the values of the fields. One that is there already stays when `as_read`, what the fields hold
  /// after reading it, is the value to add; otherwise the field was set later, and its value counts.
  fn add_known(fields: &mut Fields, known: Fields, as_read: &Fields) -> Result<(), SerializationError> {
    for (key, value) in known {
      let read = as_read.get(&key);
      match (fields.get_mut(&key), value) {
        | (Some(ConfigJson::Object(nested)), ConfigJson::Object(known)) => {
          let nothing = Fields::new();
          Self::add_known(nested, known, if let Some(ConfigJson::Object(read)) = read { read } else { &nothing })?;
        },
        | (Some(ConfigJson::Object(_)), _) | (Some(_), ConfigJson::Object(_)) => {
          return Err(Self::invalid(&key, "the key holds a value and an object"));
        },
        | (Some(_), value) if read == Some(&value) => {},
        | (_, value) => {
          fields.insert(key, value);
        },
      }
    }
    Ok(())
  }

  /// What the fields of `section` hold, each value in the one form that this side writes it in.
  fn known_fields(section: &DeploymentSection) -> Result<Fields, SerializationError> {
    let mut fields = Fields::new();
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
    Ok(fields)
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

  /// Reads a section. Its `settings` take the values that its fields would not write back as they came, by
  /// their paths and with their types: `Deploy` keeps the whole `Config` that was read
  /// (`DaemonMsgCreateSerializer.scala:122-136, 176`). Those are the keys without a field, the values that
  /// their field cannot hold, and the ones that it holds in another form, such as `1.5` as `1`.
  pub(super) fn from_config(config: &Config) -> Result<DeploymentSection, SerializationError> {
    let fields = ConfigJson::from_root(config.root()).map_err(|reason| Config::malformed(&reason))?;
    let mut section = Self::read_section(&fields);
    let known = Self::known_fields(&section)?;
    Self::collect_settings("", Self::without_known(fields, &known), &mut section.settings);
    Ok(section)
  }

  /// `fields` without the values that are in `known` in the same form.
  fn without_known(fields: Fields, known: &Fields) -> Fields {
    let rest = fields.into_iter().filter_map(|(key, value)| match (value, known.get(&key)) {
      | (ConfigJson::Object(nested), Some(ConfigJson::Object(known))) => {
        let rest = Self::without_known(nested, known);
        (!rest.is_empty()).then_some((key, ConfigJson::Object(rest)))
      },
      | (value, Some(known)) if value == *known => None,
      | (value, _) => Some((key, value)),
    });
    rest.collect()
  }

  /// The fields of a section as the getters of `Config` read them. A value that its field cannot hold
  /// leaves the field unset.
  fn read_section(root: &Fields) -> DeploymentSection {
    let object = |key: &str| match root.get(key) {
      | Some(ConfigJson::Object(nested)) => Some(nested),
      | _ => None,
    };
    DeploymentSection {
      router: Self::read(root, "router", |name| Some(RouterSelection::from_setting(name))),
      nr_of_instances: Self::read(root, "nr-of-instances", |text| {
        Some(
          Self::parse_integer(text)
            .map_or_else(|| NumberOfInstances::NotANumber(text.into()), NumberOfInstances::Value),
        )
      }),
      within: Self::read(root, "within", Self::parse_duration),
      virtual_nodes_factor: Self::integer(root, "virtual-nodes-factor"),
      dispatcher: Self::read(root, "dispatcher", |name| Some(String::from(name))),
      mailbox: Self::read(root, "mailbox", |name| Some(String::from(name))),
      resizer: object(Self::RESIZER).map(Self::resizer).map_or(DeploySetting::NotGiven, DeploySetting::Given),
      optimal_size_exploring_resizer: object(Self::EXPLORING_RESIZER)
        .map(Self::exploring_resizer)
        .map_or(DeploySetting::NotGiven, DeploySetting::Given),
      pool_dispatcher_given: object(Self::POOL_DISPATCHER).is_some(),
      routees_paths: object("routees").map_or(DeploySetting::NotGiven, Self::paths),
      tail_chopping_interval: object("tail-chopping-router")
        .map_or(DeploySetting::NotGiven, |nested| Self::read(nested, "interval", Self::parse_duration)),
      ..DeploymentSection::empty()
    }
  }

  fn resizer(fields: &Fields) -> ResizerSection {
    ResizerSection {
      enabled: Self::read(fields, "enabled", Self::parse_flag),
      lower_bound: Self::integer(fields, "lower-bound"),
      upper_bound: Self::integer(fields, "upper-bound"),
      pressure_threshold: Self::integer(fields, "pressure-threshold"),
      rampup_rate: Self::read(fields, "rampup-rate", Self::parse_double),
      backoff_threshold: Self::read(fields, "backoff-threshold", Self::parse_double),
      backoff_rate: Self::read(fields, "backoff-rate", Self::parse_double),
      messages_per_resize: Self::integer(fields, "messages-per-resize"),
    }
  }

  fn exploring_resizer(fields: &Fields) -> OptimalSizeExploringResizerSection {
    OptimalSizeExploringResizerSection {
      enabled: Self::read(fields, "enabled", Self::parse_flag),
      lower_bound: Self::integer(fields, "lower-bound"),
      upper_bound: Self::integer(fields, "upper-bound"),
      chance_of_ramping_down_when_full: Self::read(fields, "chance-of-ramping-down-when-full", Self::parse_double),
      action_interval: Self::read(fields, "action-interval", Self::parse_duration),
      downsize_after_underutilized_for: Self::read(fields, "downsize-after-underutilized-for", Self::parse_duration),
      optimization_range: Self::integer(fields, "optimization-range"),
      explore_step_size: Self::read(fields, "explore-step-size", Self::parse_double),
      chance_of_exploration: Self::read(fields, "chance-of-exploration", Self::parse_double),
      downsize_ratio: Self::read(fields, "downsize-ratio", Self::parse_double),
      weight_of_latest_metric: Self::read(fields, "weight-of-latest-metric", Self::parse_double),
    }
  }

  fn paths(fields: &Fields) -> DeploySetting<Vec<String>> {
    let Some(ConfigJson::List(items)) = fields.get("paths") else {
      return DeploySetting::NotGiven;
    };
    let paths: Option<Vec<String>> = items.iter().map(|path| path.scalar().map(String::from)).collect();
    paths.map_or(DeploySetting::NotGiven, DeploySetting::Given)
  }

  /// The value of the key, when `parse` can read it.
  fn read<T>(fields: &Fields, key: &str, parse: impl FnOnce(&str) -> Option<T>) -> DeploySetting<T> {
    let value = fields.get(key).and_then(ConfigJson::scalar).and_then(parse);
    value.map_or(DeploySetting::NotGiven, DeploySetting::Given)
  }

  fn integer<T: TryFrom<i32>>(fields: &Fields, key: &str) -> DeploySetting<T> {
    Self::read(fields, key, |text| T::try_from(Self::parse_integer(text)?).ok())
  }

  /// The number as `Config.getInt` gives it: without its fraction, when the rest fits in 32 bits.
  fn parse_integer(text: &str) -> Option<i32> {
    let text = text.trim();
    let whole = text.parse::<i64>().ok().or_else(|| {
      let number = text.parse::<f64>().ok().filter(|number| number.is_finite())?;
      Some(number as i64)
    })?;
    i32::try_from(whole).ok()
  }

  fn parse_double(text: &str) -> Option<f64> {
    text.trim().parse().ok()
  }

  /// The names of `Config.getBoolean`, which takes them in lower case only.
  fn parse_flag(text: &str) -> Option<bool> {
    match text.trim() {
      | "true" | "yes" | "on" => Some(true),
      | "false" | "no" | "off" => Some(false),
      | _ => None,
    }
  }

  /// A number and the letters at its end, which name the unit. The letter of an exponent is none of them.
  fn parse_duration(text: &str) -> Option<Duration> {
    let text = text.trim();
    let number = text.trim_end_matches(char::is_alphabetic);
    let unit = &text[number.len()..];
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
    Config::malformed(&format!("key [{key}]: {reason}"))
  }
}
