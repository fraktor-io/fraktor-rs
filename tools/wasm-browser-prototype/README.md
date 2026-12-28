# Wasm browser prototype

English | [日本語](./README.ja.md)

This crate drives a classic `ActorSystem` on a single-threaded WebAssembly host, a browser main thread or the Node event loop, through the kernel's existing ports (#765). The design and the decisions behind it are in [the design document](../../docs/design/issue-765-browser-wasm-actor-system.md).

The crate is outside the root workspace and has no runtime dependency beyond the actor crates of this repository. `fraktor-actor-typed-kernel` is built with `blocking-api`, which gates the standalone `AskPattern` (#3109).

## How it works

- The JavaScript host owns every timer and every pump. The module asks for them through `env` imports, and the host calls back through exports. Every import that schedules a callback, and every export, names the generation it is for.
- `HostWakeSignal` waits on a host timer named by a token. `HostTaskSpawner` runs each turn of `ActorSystem::drive_async` in place and then yields to the host, so one `pump` runs at most one turn.
- `InstanceSlot` keeps the one system of the instance by generation. A call for any other generation changes nothing and is counted as stale.
- `AskDemo` starts typed asks and looks at them after each pump with `is_completed()` and `try_await_result(Duration::ZERO)`. A blocking wait such as `await_result` must not be called on the browser main thread, because the reply and the deadline both need a later turn of that thread.
- A build with the `atomics` target feature stops at a `compile_error!`, because the adapter assumes one thread.

## Files

| File | Purpose |
|---|---|
| `src/` | The adapter, the generation slot, and the module's imports and exports (`src/wasm.rs`). |
| `scenario.mjs` | The host and the scenario that both runtimes run. |
| `approve.mjs` | Writes a synthetic #751 approval record for a built module and `extensions.json`. |
| `run-node.mjs` | Loads the module through `tools/wasm-registration/loader.cjs` and prints the Node report. |
| `run-browser.mjs`, `index.html`, `browser.mjs` | Serve the same files to headless Chrome, repeat the loader's checks in the page, and print the browser report. |
| `specs/`, `tests/`, `examples/quint_trace.rs` | The Quint models, the MBT replays with their fixtures, the tests, and the fixture generator. |

## Run it

You need Rust with the `wasm32-unknown-unknown` target, Node 24 and Chrome. The single-thread gate test also needs `nightly-2026-11-25` with that target, because stable Rust never sets the `atomics` cfg. Run these commands from this directory, with `RESULTS` set to an empty directory outside the checkout:

```bash
rustup target add wasm32-unknown-unknown
rustup toolchain install nightly-2026-11-25 --profile minimal --target wasm32-unknown-unknown
cargo test --locked
cargo build --locked --target wasm32-unknown-unknown
WASM=target/wasm32-unknown-unknown/debug/wasm_browser_prototype.wasm
node approve.mjs "$WASM" extensions.json "$RESULTS/approval.json"
node run-node.mjs "$WASM" extensions.json "$RESULTS/approval.json" > "$RESULTS/node.json"
node run-browser.mjs "/path/to/chrome" "$WASM" extensions.json "$RESULTS/approval.json" > "$RESULTS/browser.json"
```

Each runner exits with status 0 only when every check of the scenario held.

To check that the MBT fixtures match the specs, run the pinned Quint:

```bash
QUINT="npx -y @informalsystems/quint@0.35.0" cargo run --locked --example quint_trace -- --check
```

## The scenario and its report

One instance runs three generations:

1. Generation 1 exchanges five pings between two actors and delivers one 30 ms tick. It also starts two typed asks: one to an actor that never replies, which must end with its timeout error after 30 ms, and one to an actor that replies, with a deadline of 60 s. The generation stops only after both have completed and the reply has cancelled the scheduled 60 s timeout.
2. Generation 2 stops while its tick is pending, a host timer is armed, and a long exchange is queued.
3. Generation 3 is created next. First it receives stale callbacks: a late timer callback for every token generation 2 armed, and other calls for earlier generations. Then it does the work of generation 1.

The report names the runtime and the artifact's SHA-256. It also has these fields:

- `recreateWithOldIdRefused`: re-creating generation 2 was refused.
- `staleAnswers` and `staleRejections`: the answers to the stale callbacks, and how many calls the slot rejected.
- `openTimers` and `pendingPumps`: the host timers and pump requests still outstanding at the end.
- One entry per generation, with its event log, pumps, armed tokens, cleared and fired timers, pongs, ticks, ticks that came before their delay, and the asks that ended with a reply, a cancelled timeout, a timeout, a timeout before the deadline, or another failure.
