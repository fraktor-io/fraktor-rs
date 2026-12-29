// SPDX-License-Identifier: Apache-2.0

use std::hint::black_box;

use codspeed_criterion_compat::{criterion_group, criterion_main, Criterion, Throughput};
use fraktor_config_kernel::Config;

/// The defaults of a small server, as a library ships them in its `reference.conf`.
const REFERENCE: &str = r#"
server {
  host = localhost
  port = 8080
  address = ${server.host}":"${server.port}
  modules = [http]
  modules += metrics
  jvm-path = /opt/server/lib
}
pool-defaults { min = 2, max = 8, queue { size = 64, policy = block } }
pools {
  read = ${pool-defaults}
  write = ${pool-defaults} { max = 4 }
}
region = local
storage { primary = "store-"${region}, backup = ${storage.primary}"-backup" }
"#;

/// What one deployment changes. It overrides, appends to, and refers back to the defaults.
const APPLICATION: &str = r#"
region = eu
server {
  host = 0.0.0.0
  modules += tracing
  modules += ${?server.extra-module}
  jvm-path = ${server.jvm-path}":/opt/plugins"
}
pools.read { max = 32, queue.size = 512 }
pools.write = ${pools.write} { queue { policy = drop } }
"#;

fn parse_resolve(c: &mut Criterion) {
  let mut group = c.benchmark_group("config");
  group.throughput(Throughput::Bytes((REFERENCE.len() + APPLICATION.len()) as u64));
  group.bench_function("parse_resolve", |b| {
    b.iter(|| {
      let reference = Config::parse_str(black_box(REFERENCE)).expect("reference.conf parses");
      let application = Config::parse_str(black_box(APPLICATION)).expect("application.conf parses");
      let config = application.with_fallback(&reference).resolve().expect("every substitution resolves");
      for (path, expected) in [
        ("server.address", "0.0.0.0:8080"),
        ("server.jvm-path", "/opt/server/lib:/opt/plugins"),
        ("storage.backup", "store-eu-backup"),
        ("pools.read.queue.policy", "block"),
        ("pools.write.queue.policy", "drop"),
      ] {
        assert_eq!(config.get_string(path).as_deref(), Ok(expected), "{path}");
      }
      for (path, expected) in
        [("pools.read.min", 2), ("pools.read.max", 32), ("pools.read.queue.size", 512), ("pools.write.max", 4)]
      {
        assert_eq!(config.get_int(path), Ok(expected), "{path}");
      }
      let modules = config.get_string_list("server.modules").expect("a list of modules");
      assert_eq!(modules, ["http", "metrics", "tracing"], "appended modules");
      config
    });
  });
  group.finish();
}

criterion_group!(benches, parse_resolve);
criterion_main!(benches);
