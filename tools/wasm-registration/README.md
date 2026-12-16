# Verify Wasm library extensions

## Register and initialize

A library gives its extension ID expression a stable static name with
`library_extension!(pub NAME => id)`. For example, given a unit struct
`MetricsId` implementing `ExtensionId`, write this in the metrics crate.

```rust
use fraktor_actor_kernel::library_extension;

library_extension!(pub METRICS => MetricsId);
```

Anonymous registration remains available on native targets. For
`wasm32-unknown-unknown`, use the named form and declare
`wasm_library_extensions!(N; ...)` once in the final application crate.
Count only external entries. Startup references the sentinel and serialization
directly. The final constructor collects every listed static even if the linker
skips its dependency constructor. Collection deduplicates by static address.
An unlisted entry that reaches the registry still fails validation.

```rust
use fraktor_actor_kernel::wasm_library_extensions;

wasm_library_extensions!(1; metrics::METRICS);
```

For an application with no external extensions, replace the declaration with
`wasm_library_extensions!(0;);`. An omitted declaration fails startup.
The embedder must ensure constructors run before the first actor system starts.
When automatic initialization is enabled, leave it in charge. For manual
initialization, expose a wrapper in the final crate as in
[the fixture](../../crates/fraktor-actor-kernel/tests/support/wasm_registration/module.rs)
and call its `initialize` export once before starting the system. It calls
`__wasm_call_ctors`. The loader does not call application exports. Repeated
registration constructors are idempotent, but unrelated constructors may have
side effects.

## Approve the final bytes independently

Direct instantiation can start a partial application if the same entry disappears
from the binary and its list. The in-module checks cannot detect that loss.
Distributions must verify the final artifact against independent release inputs
before instantiation. Keep the single `fraktor.extensions.v1` custom section
through all post-processing.

1. The application owner supplies a separately reviewed UTF-8 JSON array of
   distinct registration paths, for example `["metrics::METRICS"]`. Use the
   exact path spelling in the final macro, without whitespace. Order is immaterial
   for the set comparison. Never generate this inventory from the module or list.
2. A trusted release reviewer approves the final post-processed Wasm and the
   inventory. Deliver the record through an authenticated channel independent
   of the artifact. Hash each file's exact bytes, including trailing newlines,
   and replace the placeholders below with lowercase SHA-256 hex digests.
   Explicit zero requires both `[]` and approval for count zero.

```json
{
  "scheme": "fraktor-loader/v1",
  "target": "wasm32-unknown-unknown",
  "mode": "standard",
  "count": 1,
  "artifactSha256": "<64 hex digits for the final module>",
  "inventorySha256": "<64 hex digits for the reviewed inventory>"
}
```

The loader trusts the supplied record. It cannot authenticate its origin or
protect against simultaneous replacement of the approval and its inputs.
Fixture approvals are synthetic and unsuitable for distribution.

## Load from Node

From the repository root, pass three file paths and optional application
bindings to the synchronous CommonJS function. It returns a
`WebAssembly.Instance` or throws. The only accepted mode is `standard`
(the default). Both host and module must leave `fraktor_loader_v1` unused.

```js
const { instantiate } = require("./tools/wasm-registration/loader.cjs");
const instance = instantiate({
  artifact: "dist/application.wasm",
  inventory: "policy/extensions.json",
  approval: "trusted/release.json",
  imports: {},
});
// For a manually initialized application with these exports:
instance.exports.initialize();
instance.exports.start();
```

The loader hashes one private copy of the bytes, inspects the compiled module
and instantiates that same module. It never reopens the artifact for startup.

## Reproduce locally

Use Bash, Git, Python 3 for Cargo artifact paths, Node 24, Rust nightly-2026-06-03
with rustfmt and the wasm32-unknown-unknown target, and a populated offline Cargo
cache. Run serially from the repository root with a fresh external output path.

```bash
set -euo pipefail
export RUSTUP_TOOLCHAIN=nightly-2026-06-03
export RESULTS="$(mktemp -d)"
export CARGO_TARGET_DIR="$RESULTS/native"
export CARGO_BUILD_JOBS=1 RAYON_NUM_THREADS=1 RUST_TEST_THREADS=1
cargo test --locked --offline -j1 -p fraktor-testkit --test integration -- library_extension_from_another_crate_test --test-threads=1
cargo test --locked --offline -j1 -p fraktor-actor-kernel --test extension_registry_mbt_test
bash tools/wasm-registration/replay.sh off
bash tools/wasm-registration/replay.sh fat
```

Each run uses 16 codegen units for dependencies, fixtures and the final module.
It checks and builds both kernels without defaults, then links ten
Wasm modules with both kernel rlibs. The final cdylib uses optimization level
2 and the selected LTO setting. Cargo dependencies use dev with embedded
bitcode. Outputs and logs are under `$RESULTS/off` and `$RESULTS/fat`.

The split fixture omits the second dependency constructor. Both entries must
load. The lost fixture also removes its final collection step and must fail
before either ID runs.

The Node host exercises two starts, reverse order, manual initialization,
serialization and explicit zero. It supplies two chunks to the stream kernel
JSON framer and compares the returned bytes for two frames, incomplete input
and invalid input. This exercises framing, not a materialized stream graph.
The controls cover omitted or duplicate names and sections, partial lists,
missing initialization, missing or mismatched approvals, reserved imports,
artifact replacement and a path swap during loading. The direct partial case
demonstrates the bypass. Anonymous Wasm registration and a wrong static count
must fail compilation. Inspect the final success line and preserve the logs.
