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

//! Port of `remote/src/test/scala/org/apache/pekko/remote/artery/ArterySettingsSpec.scala`
//! (Pekko v2.0.0) onto `ArterySettings`, with the defaults of `reference.conf:780-1186` and the
//! `requiring` checks of `ArterySettings.scala` beside it.

extern crate fraktor_remote_testkit;

use core::time::Duration;

use fraktor_remote_kernel::kernel::{
  artery::artery_settings::{
    AdvancedSettings, AdvancedValues, AdvertisementValues, ArterySettings, ArteryTransport, ArteryValues,
    HeavyHitterSketch, HostnameSetting, InvalidArterySetting,
  },
  handshake::HandshakeTransportSettings,
  large_message::{LargeMessageError, LargeMessageRouter},
  shutdown::IdleShutdownSettings,
};
use fraktor_remote_kernel_domain::framing::TcpMagic;
use fraktor_stream_kernel::kernel::{attributes::DispatcherAttribute, materializer::MaterializerSettings};

fn magic(value: &str) -> TcpMagic {
  let bytes = value.as_bytes();
  TcpMagic::new([bytes[0], bytes[1], bytes[2], bytes[3]])
}

#[test]
fn default_to_pekk_then_akka_in_configuration_order() {
  let defaults = ArterySettings::default();
  assert_eq!(defaults.advanced().tcp_magic_values(), &[magic("PEKK"), magic("AKKA")]);
  assert_eq!(defaults.advanced().tcp_magic(), magic("PEKK"));
  // `reference.conf:921` configures `tcp-magic = ["PEKK", "AKKA"]`.
  assert_eq!(defaults, ArterySettings::from_tcp_magic_strings(&["PEKK", "AKKA"]).expect("valid magics"));
}

#[test]
fn preserve_configuration_order() {
  let settings = ArterySettings::from_tcp_magic_strings(&["AKKA", "PEKK"]).expect("valid magics");
  assert_eq!(settings.advanced().tcp_magic_values(), &[magic("AKKA"), magic("PEKK")]);
}

#[test]
fn use_the_first_configured_value_as_the_outbound_magic() {
  let settings = ArterySettings::from_tcp_magic_strings(&["AKKA", "PEKK"]).expect("valid magics");
  assert_eq!(settings.advanced().tcp_magic(), magic("AKKA"));
}

#[test]
fn drop_duplicates_keeping_the_first_occurrence() {
  let settings = ArterySettings::from_tcp_magic_strings(&["PEKK", "AKKA", "PEKK"]).expect("valid magics");
  assert_eq!(settings.advanced().tcp_magic_values(), &[magic("PEKK"), magic("AKKA")]);
}

#[test]
fn truncate_each_value_to_4_bytes_and_deduplicate_after_truncating() {
  let single = ArterySettings::from_tcp_magic_strings(&["PEKKO"]).expect("valid magics");
  assert_eq!(single.advanced().tcp_magic_values(), &[magic("PEKK")]);

  let deduped = ArterySettings::from_tcp_magic_strings(&["PEKKO", "PEKK"]).expect("valid magics");
  assert_eq!(deduped.advanced().tcp_magic_values(), &[magic("PEKK")]);
}

#[test]
fn reject_a_value_shorter_than_4_utf8_bytes() {
  let refused = ArterySettings::from_tcp_magic_strings(&["PEK"]).map_err(|refusal| refusal.to_string());
  let text = "tcp-magic value [PEK] must produce at least 4 UTF-8 bytes, but produced [3] bytes";
  assert!(matches!(&refused, Err(refusal) if refusal == text), "{refused:?}");
}

#[test]
fn reject_an_empty_list() {
  let refused = ArterySettings::from_tcp_magic_strings(&[]).map_err(|refusal| refusal.to_string());
  assert!(matches!(&refused, Err(refusal) if refusal == "tcp-magic must not be empty"), "{refused:?}");
}

#[test]
fn the_defaults_are_the_ones_of_the_reference_configuration() {
  let settings = ArterySettings::default();
  let values = settings.values();
  assert!(values.enabled);
  assert_eq!(values.transport, ArteryTransport::Tcp);
  assert_eq!((values.canonical_port, settings.bind_port()), (17_355, 17_355));
  assert_eq!(values.canonical_hostname, HostnameSetting::HostAddress);
  assert_eq!(settings.bind_hostname(), &HostnameSetting::HostAddress);
  assert_eq!(values.bind_timeout, Duration::from_secs(3));
  assert!(values.large_message_destinations.is_empty() && values.trusted_selection_paths.is_empty());
  assert!(!values.untrusted_mode && !values.log_received_messages && !values.log_sent_messages);
  assert_eq!(values.log_frame_size_exceeding, None);
  assert!(!values.propagate_harmless_quarantine_events);

  let advanced = settings.advanced().values();
  assert!(!advanced.test_mode);
  assert_eq!(advanced.dispatcher, "pekko.remote.default-remote-dispatcher");
  assert_eq!(advanced.control_stream_dispatcher, "pekko.actor.internal-dispatcher");
  assert_eq!((advanced.outbound_lanes, advanced.inbound_lanes), (1, 4));
  assert_eq!(advanced.system_message_buffer_size, 20_000);
  assert_eq!(advanced.outbound_message_queue_size, 3_072);
  assert_eq!(advanced.outbound_control_queue_size, 20_000);
  assert_eq!(advanced.outbound_large_message_queue_size, 256);
  assert_eq!((advanced.inbound_max_restarts, advanced.outbound_max_restarts), (5, 5));
  assert_eq!((advanced.maximum_frame_size, advanced.buffer_pool_size), (256 * 1024, 128));
  assert_eq!((advanced.maximum_large_frame_size, advanced.large_buffer_pool_size), (2 * 1024 * 1024, 32));
  assert_eq!(settings.advanced().inbound_hub_buffer_size(), 64);
}

/// `ArterySettings.scala:80`, `reference.conf:1197`.
#[test]
fn name_the_provider_of_the_tls_engines() {
  let defaults = ArterySettings::default();
  let provider = "org.apache.pekko.remote.artery.tcp.ConfigSSLEngineProvider";
  assert_eq!(defaults.values().ssl_engine_provider, provider);
  let values = ArteryValues { ssl_engine_provider: "rotating".to_owned(), ..ArteryValues::default() };
  let settings = ArterySettings::from_values(values, AdvancedSettings::default()).expect("any name is valid");
  assert_eq!(settings.values().ssl_engine_provider, "rotating");
}

/// `ArterySettings.scala:103-108`, `ArteryTransport.scala:1024`.
#[test]
fn write_the_highest_header_version() {
  assert_eq!(ArterySettings::VERSION, 0);
}

#[test]
fn the_default_times_are_the_ones_of_the_reference_configuration() {
  let settings = ArterySettings::default();
  let advanced = settings.advanced().values();
  let seconds = [
    (advanced.system_message_resend_interval, 1),
    (advanced.handshake_timeout, 20),
    (advanced.handshake_retry_interval, 1),
    (advanced.inject_handshake_interval, 1),
    (advanced.give_up_system_message_after, 6 * 60 * 60),
    (advanced.stop_idle_outbound_after, 5 * 60),
    (advanced.quarantine_idle_outbound_after, 6 * 60 * 60),
    (advanced.stop_quarantined_after_idle, 3),
    (advanced.remove_quarantined_association_after, 60 * 60),
    (advanced.shutdown_flush_timeout, 1),
    (advanced.shutdown_streams_timeout, 10),
    (advanced.inbound_restart_timeout, 5),
    (advanced.outbound_restart_backoff, 1),
    (advanced.outbound_restart_timeout, 5),
    (advanced.tcp.connection_timeout, 5),
    (advanced.aeron.give_up_message_after, 60),
    (advanced.aeron.client_liveness_timeout, 20),
    (advanced.aeron.publication_unblock_timeout, 40),
    (advanced.aeron.image_liveness_timeout, 10),
    (advanced.aeron.driver_timeout, 20),
  ];
  for (index, (value, expected)) in seconds.into_iter().enumerate() {
    assert_eq!(value, Duration::from_secs(expected), "row {index}");
  }
  assert_eq!(advanced.death_watch_notification_flush_timeout, Some(Duration::from_secs(3)));
}

#[test]
fn the_default_sections_are_the_ones_of_the_reference_configuration() {
  let settings = ArterySettings::default();
  let advanced = settings.advanced().values();
  let table = AdvertisementValues { max: Some(256), advertisement_interval: Duration::from_secs(60) };
  assert_eq!((advanced.compression.actor_refs, advanced.compression.manifests), (table, table));
  assert_eq!(advanced.compression.frequency_sketch, HeavyHitterSketch::Fast);
  assert_eq!(advanced.tcp.outbound_client_hostname, None);
  let aeron = &advanced.aeron;
  assert!(!aeron.log_aeron_counters && aeron.embedded_media_driver && aeron.delete_aeron_directory);
  assert_eq!((aeron.aeron_directory.as_str(), aeron.idle_cpu_level), ("", 5));
}

/// Changes one value of the defaults.
type Change = fn(&mut AdvancedValues);

fn refusal(change: Change) -> Option<String> {
  let mut values = AdvancedValues::default();
  change(&mut values);
  AdvancedSettings::new(values).err().map(|refusal| refusal.to_string())
}

#[test]
fn refuse_each_size_out_of_its_bounds_with_the_text_of_pekko() {
  let cases: [(Change, &str); 11] = [
    (|v| v.outbound_lanes = 0, "outbound-lanes must be greater than zero"),
    (|v| v.inbound_lanes = 0, "inbound-lanes must be greater than zero"),
    (|v| v.system_message_buffer_size = 0, "system-message-buffer-size must be more than zero"),
    (|v| v.outbound_message_queue_size = 0, "outbound-message-queue-size must be more than zero"),
    (|v| v.outbound_control_queue_size = 0, "outbound-control-queue-size must be more than zero"),
    (|v| v.outbound_large_message_queue_size = 0, "outbound-large-message-queue-size must be more than zero"),
    (|v| v.maximum_frame_size = 32 * 1024 - 1, "maximum-frame-size must be greater than or equal to 32 KiB"),
    (|v| v.buffer_pool_size = 0, "buffer-pool-size must be greater than 0"),
    (
      |v| v.maximum_large_frame_size = 32 * 1024 - 1,
      "maximum-large-frame-size must be greater than or equal to 32 KiB",
    ),
    (|v| v.large_buffer_pool_size = 0, "large-buffer-pool-size must be greater than 0"),
    (|v| v.tcp_magic = vec!["PEKK".into(), "é€".into(), "PEK".into()], SHORT_MAGIC),
  ];
  for (change, text) in cases {
    assert_eq!(refusal(change).as_deref(), Some(text));
  }
}

const SHORT_MAGIC: &str = "tcp-magic value [PEK] must produce at least 4 UTF-8 bytes, but produced [3] bytes";

#[test]
fn refuse_each_time_out_of_its_bounds_with_the_text_of_pekko() {
  let cases: [(Change, &str); 17] = [
    (|v| v.system_message_resend_interval = Duration::ZERO, "system-message-resend-interval must be more than zero"),
    (|v| v.handshake_timeout = Duration::ZERO, "handshake-timeout must be more than zero"),
    (|v| v.handshake_retry_interval = Duration::ZERO, "handshake-retry-interval must be more than zero"),
    (|v| v.inject_handshake_interval = Duration::ZERO, "inject-handshake-interval must be more than zero"),
    (|v| v.give_up_system_message_after = Duration::ZERO, "give-up-system-message-after must be more than zero"),
    (|v| v.stop_idle_outbound_after = Duration::ZERO, "stop-idle-outbound-after must be more than zero"),
    (|v| v.quarantine_idle_outbound_after = v.stop_idle_outbound_after, QUARANTINE_NOT_LATER),
    (|v| v.stop_quarantined_after_idle = Duration::ZERO, "stop-quarantined-after-idle must be more than zero"),
    (
      |v| v.remove_quarantined_association_after = Duration::ZERO,
      "remove-quarantined-association-after must be more than zero",
    ),
    (|v| v.shutdown_flush_timeout = Duration::ZERO, "shutdown-flush-timeout must be more than zero"),
    (|v| v.shutdown_streams_timeout = Duration::ZERO, "shutdown-streams-timeout must be more than zero"),
    (
      |v| v.death_watch_notification_flush_timeout = Some(Duration::ZERO),
      "death-watch-notification-flush-timeout must be more than zero, or off",
    ),
    (|v| v.inbound_restart_timeout = Duration::ZERO, "inbound-restart-timeout must be more than zero"),
    (|v| v.outbound_restart_backoff = Duration::ZERO, "outbound-restart-backoff must be more than zero"),
    (|v| v.outbound_restart_timeout = Duration::ZERO, "outbound-restart-timeout must be more than zero"),
    (|v| v.tcp.connection_timeout = Duration::ZERO, "connection-timeout must be more than zero"),
    (
      |v| {
        v.shutdown_flush_timeout = Duration::ZERO;
        v.handshake_timeout = Duration::ZERO;
      },
      "handshake-timeout must be more than zero",
    ),
  ];
  for (change, text) in cases {
    assert_eq!(refusal(change).as_deref(), Some(text));
  }
}

#[test]
fn refuse_a_compression_table_size_that_no_table_can_have() {
  let not_a_power = "Maximum numbers of heavy hitters should be in form of 2^k for any natural k";
  let too_large = "compression max [131072] must be at most [65536]";
  let cases: [(Change, Option<&str>); 6] = [
    (|v| v.compression.actor_refs.max = Some(300), Some(not_a_power)),
    (|v| v.compression.manifests.max = Some(usize::MAX), Some(not_a_power)),
    (|v| v.compression.actor_refs.max = Some(1 << 17), Some(too_large)),
    (|v| v.compression.manifests.max = Some(1 << 17), Some(too_large)),
    (|v| (v.compression.actor_refs.max, v.compression.manifests.max) = (Some(1 << 16), Some(1)), None),
    (|v| (v.compression.actor_refs.max, v.compression.manifests.max) = (Some(0), None), None),
  ];
  for (change, text) in cases {
    assert_eq!(refusal(change).as_deref(), text);
  }
}

const QUARANTINE_NOT_LATER: &str = "quarantine-idle-outbound-after must be greater than stop-idle-outbound-after";

#[test]
fn accept_the_values_at_the_edge_of_their_bounds() {
  let cases: [Change; 4] = [
    |v| (v.maximum_frame_size, v.maximum_large_frame_size) = (32 * 1024, 32 * 1024),
    |v| v.quarantine_idle_outbound_after = v.stop_idle_outbound_after + Duration::from_nanos(1),
    |v| v.death_watch_notification_flush_timeout = None,
    |v| (v.inbound_max_restarts, v.outbound_max_restarts) = (0, 0),
  ];
  for (index, change) in cases.into_iter().enumerate() {
    assert_eq!(refusal(change), None, "case {index}");
  }
}

#[test]
fn a_frame_size_ends_at_the_largest_int() {
  let largest = i32::MAX as usize;
  let values = AdvancedValues {
    maximum_frame_size: usize::MAX,
    maximum_large_frame_size: largest + 1,
    ..AdvancedValues::default()
  };
  let settings = AdvancedSettings::new(values).expect("the sizes are large enough");
  assert_eq!((settings.values().maximum_frame_size, settings.values().maximum_large_frame_size), (largest, largest));
}

fn on(transport: ArteryTransport, change: Change) -> Result<ArterySettings, InvalidArterySetting> {
  let mut advanced = AdvancedValues::default();
  change(&mut advanced);
  let advanced = AdvancedSettings::new(advanced).expect("no check outside of the aeron section fails");
  ArterySettings::from_values(ArteryValues { transport, ..ArteryValues::default() }, advanced)
}

/// `Aeron` is a lazy object. `ArteryAeronUdpTransport` reads it at the start, the other transports do not.
#[test]
fn only_the_aeron_transport_checks_the_aeron_section() {
  let cases: [(Change, &str); 9] = [
    (|v| v.aeron.embedded_media_driver = false, "aeron-dir must be defined when using external media driver"),
    (|v| v.aeron.idle_cpu_level = 0, "idle-cpu-level must be between 1 and 10"),
    (|v| v.aeron.idle_cpu_level = 11, "idle-cpu-level must be between 1 and 10"),
    (|v| v.aeron.give_up_message_after = Duration::ZERO, "give-up-message-after must be more than zero"),
    (|v| v.aeron.client_liveness_timeout = Duration::ZERO, "client-liveness-timeout must be more than zero"),
    (|v| v.aeron.publication_unblock_timeout = Duration::ZERO, "publication-unblock-timeout must be greater than zero"),
    (|v| v.aeron.image_liveness_timeout = Duration::ZERO, "image-liveness-timeout must be more than zero"),
    (|v| v.aeron.driver_timeout = Duration::ZERO, "driver-timeout must be more than zero"),
    (
      |v| v.aeron.image_liveness_timeout = v.handshake_timeout,
      "image-liveness-timeout must be less than handshake-timeout",
    ),
  ];
  for (change, text) in cases {
    let refusal = on(ArteryTransport::AeronUdp, change).expect_err(text);
    assert_eq!(refusal.to_string(), text);
    assert!(on(ArteryTransport::Tcp, change).is_ok() && on(ArteryTransport::TlsTcp, change).is_ok(), "{text}");
  }
  let external: Change = |v| {
    (v.aeron.idle_cpu_level, v.aeron.embedded_media_driver, v.aeron.aeron_directory) = (10, false, "/dev".into());
  };
  assert!(on(ArteryTransport::AeronUdp, external).is_ok());
}

#[test]
fn refuse_a_bind_timeout_of_zero() {
  let values = ArteryValues { bind_timeout: Duration::ZERO, ..ArteryValues::default() };
  let refusal = ArterySettings::from_values(values, AdvancedSettings::default()).expect_err("no time to bind");
  assert_eq!(refusal.to_string(), "bind-timeout can not be negative");
}

#[test]
fn read_the_names_of_transports_and_sketches_in_any_case() {
  for transport in [ArteryTransport::AeronUdp, ArteryTransport::Tcp, ArteryTransport::TlsTcp] {
    assert_eq!(ArteryTransport::from_setting(&transport.config_name().to_uppercase()), Ok(transport));
  }
  for sketch in [HeavyHitterSketch::CountMin, HeavyHitterSketch::Fast] {
    assert_eq!(HeavyHitterSketch::from_setting(&sketch.config_name().to_uppercase()), Ok(sketch));
  }
  let transport = ArteryTransport::from_setting("UDP").expect_err("no transport has the name");
  assert_eq!(transport.to_string(), r#"Unknown transport [udp], possible values: "aeron-udp", "tcp", or "tls-tcp""#);
  let sketch = HeavyHitterSketch::from_setting("Exact").expect_err("no sketch has the name");
  assert_eq!(sketch.to_string(), "Unknown frequency-sketch-implementation: exact");
}

#[test]
fn read_a_hostname_and_put_an_ipv6_address_in_brackets() {
  let resolved = |setting: &str| HostnameSetting::from_setting(setting).resolve("10.0.0.7", "node-a").to_string();
  let cases = [
    ("<getHostAddress>", "10.0.0.7"),
    ("<getHostName>", "node-a"),
    ("example.org", "example.org"),
    ("127.0.0.1", "127.0.0.1"),
    ("::1", "[::1]"),
    ("[::1]", "[::1]"),
    ("::ffff:1.2.3.4", "[::ffff:1.2.3.4]"),
    ("fe80::1%eth0", "[fe80::1%eth0]"),
    ("fe80::1%", "fe80::1%"),
    ("", ""),
  ];
  for (setting, expected) in cases {
    assert_eq!(resolved(setting), expected, "{setting}");
  }
}

#[test]
fn bind_where_the_settings_say_or_at_the_canonical_place() {
  let bound = |values| ArterySettings::from_values(values, AdvancedSettings::default()).expect("valid settings");
  let canonical = ArteryValues {
    canonical_port: 0,
    canonical_hostname: HostnameSetting::from_setting("outside"),
    ..ArteryValues::default()
  };
  let same = bound(canonical.clone());
  assert_eq!((same.bind_port(), same.bind_hostname()), (0, &HostnameSetting::from_setting("outside")));
  let inside = HostnameSetting::from_setting("inside");
  let other = bound(ArteryValues { bind_port: Some(7), bind_hostname: Some(inside.clone()), ..canonical });
  assert_eq!((other.bind_port(), other.bind_hostname()), (7, &inside));
}

#[test]
fn turn_the_compression_off() {
  let settings = ArterySettings::default();
  assert!(settings.advanced().values().compression.enabled());
  let disabled = settings.with_disabled_compression();
  let compression = disabled.advanced().values().compression;
  assert!(!compression.actor_refs.enabled() && !compression.manifests.enabled() && !compression.enabled());
  assert!(!AdvertisementValues { max: Some(0), ..AdvertisementValues::default() }.enabled());
}

#[test]
fn hand_the_settings_to_the_stages() {
  let defaults = AdvancedSettings::default();
  assert_eq!(defaults.handshake(), HandshakeTransportSettings::DEFAULT);
  let idle = IdleShutdownSettings::new(Duration::from_secs(5 * 60), Duration::from_secs(6 * 60 * 60));
  assert_eq!(Some(defaults.idle_shutdown()), idle);

  let mut values = AdvancedValues { stop_quarantined_after_idle: Duration::from_secs(7), ..AdvancedValues::default() };
  values.tcp.connection_timeout = Duration::from_secs(9);
  let changed = AdvancedSettings::new(values).expect("valid settings").idle_shutdown();
  let expected = idle.and_then(|idle| idle.with_stop_quarantined_after_idle(Duration::from_secs(7)));
  assert_eq!(Some(changed), expected.map(|idle| idle.with_connection_timeout(Duration::from_secs(9))));
}

/// `ArterySettings.scala:145-151`
#[test]
fn run_the_streams_with_the_materializer_section() {
  let dispatchers = |settings: &AdvancedSettings| {
    [settings.materializer_attributes(), settings.control_stream_materializer_attributes()]
      .map(|attributes| attributes.get::<DispatcherAttribute>().expect("a dispatcher").dispatcher().to_owned())
  };
  let defaults = AdvancedSettings::default();
  assert_eq!(defaults.values().materializer, MaterializerSettings::defaults());
  assert_eq!(dispatchers(&defaults), ["pekko.remote.default-remote-dispatcher", "pekko.actor.internal-dispatcher"]);

  let values = AdvancedValues {
    dispatcher: "messages".to_owned(),
    control_stream_dispatcher: "control".to_owned(),
    ..AdvancedValues::default()
  };
  assert_eq!(dispatchers(&AdvancedSettings::new(values).expect("valid settings")), ["messages", "control"]);
}

#[test]
fn route_large_messages_by_the_settings() {
  let router = |destinations: &[&str]| {
    let large_message_destinations = destinations.iter().map(ToString::to_string).collect();
    let values = ArteryValues { large_message_destinations, ..ArteryValues::default() };
    let advanced = AdvancedValues { outbound_lanes: 3, ..AdvancedValues::default() };
    let advanced = AdvancedSettings::new(advanced).expect("valid settings");
    LargeMessageRouter::<()>::from_settings(&ArterySettings::from_values(values, advanced).expect("valid settings"))
  };
  let stream = |destinations: &[&str]| {
    let mut router = router(destinations).expect("valid destinations");
    assert_eq!(router.outbound_lanes(), 3);
    router.select_route("/user/large", 1).stream_id()
  };
  assert_eq!(stream(&["/user/large"]), LargeMessageRouter::<()>::LARGE_STREAM_ID);
  assert_eq!(stream(&[]), LargeMessageRouter::<()>::ORDINARY_STREAM_ID);
  let refusal = router(&["/user/large**"]).expect_err("the pattern is not valid");
  assert!(matches!(*refusal, LargeMessageError::InvalidDestination(_)), "{refusal}");
}
