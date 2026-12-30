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

//! The DNS name server and resolver configuration, with its cache policy.

mod cache_policy;
mod dns_settings;
mod dns_settings_config;
mod dns_settings_error;
mod dns_settings_values;
mod nameservers_setting;
mod ndots_setting;
mod non_positive_ttl_error;
mod search_domains_setting;
mod ttl;
mod ttl_setting;

pub(crate) use cache_policy::whole_millis;
pub use cache_policy::CachePolicy;
pub use dns_settings::DnsSettings;
pub use dns_settings_config::DnsSettingsConfig;
pub use dns_settings_error::DnsSettingsError;
pub use dns_settings_values::DnsSettingsValues;
pub use nameservers_setting::NameserversSetting;
pub use ndots_setting::NdotsSetting;
pub use non_positive_ttl_error::NonPositiveTtlError;
pub use search_domains_setting::SearchDomainsSetting;
pub use ttl::Ttl;
pub use ttl_setting::TtlSetting;
