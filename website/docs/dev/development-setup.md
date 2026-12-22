# Development setup

English | [日本語](development-setup.ja.md)

## Preview the documentation site

Install Python 3.11 or later and `uv`. Run these commands from the repository root. Include Zensical in the test environment so the integration test builds the site.

```sh
uv run --with zensical==0.1.6 bash website/scripts/run_tests.sh
uv run --with zensical==0.1.6 python3 website/scripts/build_site.py --out website/.build/site
python3 website/scripts/verify_site.py website/.build/site
python3 -m http.server 8000 --bind 127.0.0.1 --directory website/.build/site
```

Open `http://127.0.0.1:8000/` and `http://127.0.0.1:8000/ja/`. Check that the language switch takes you to the same page in the other language. Press Ctrl+C to stop the server.

## Set up Rust development

Install Rust with `rustup` (`rust-toolchain.toml` pins the toolchain version), Node.js 22 or later, npm and `jq`. Add the embedded `no_std` target and install the development tools, including Quint.

```sh
rustup target add thumbv7em-none-eabihf
npm ci
```

## Upstream Pekko baseline source

Ledger checks and license-origin verification read the Apache Pekko v2.0.0 reference tree under `pekko/`. Prepare it once with:

```sh
bash tools/pekko-source/prepare_pekko_source.sh
```

`scripts/check_fast_gates.sh` also invokes this script automatically when a selected gate requires `pekko/`.

## Working on Lean targets

Use `tools/lean/scripts/build.sh` for Charon and Aeneas extraction. The script holds a machine-wide lock so only one extraction runs at a time. Leave proof builds and the axiom audit to Lean Verify in CI. See the [Lean guide](https://github.com/fraktor-io/fraktor-rs/blob/main/docs/guides/lean-aeneas.md).

## Related guides

- [Contributing to fraktor-rs](contributing.md)
- [Testing and verification](testing-and-verification.md)
- [Documentation policy](documentation-policy.md)
