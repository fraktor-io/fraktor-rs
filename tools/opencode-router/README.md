# opencode-router

English | [日本語](README.ja.md)

A thin wrapper placed in front of `opencode` when launched via `TAKT_OPENCODE_PATH`.

On each launch, it reads DGX vLLM's `/metrics` endpoint. If `vllm:num_requests_waiting` for `deepseek-v4.1-flash` exceeds the configured threshold, it rewrites only the `dgx` provider endpoint to Ollama Cloud (local ollama proxy `http://localhost:11434/v1`) and `exec`s the real `opencode` binary without changing the model name (`dgx/deepseek-v4.1-flash`). When at or below the threshold, or on any probe failure, it launches against DGX unchanged (fail-open).

Routing applies only to DeepSeek V4.1 Flash (`dgx/deepseek-v4.1-flash` or `dgx/deepseek-v4.1-flash-high`). Invocations with other models (such as `ollama/*`) or without `model` are passed through directly without probing or logging.

## Startup Configuration

```sh
export TAKT_OPENCODE_PATH="$PWD/tools/opencode-router/opencode_router.py"
export TAKT_OPENCODE_VERSION=v2
takt ...
```

- `TAKT_OPENCODE_VERSION=v2` matches the real `opencode` 2.x major version (e.g., `2.2.5`).
- Workflow runtime configuration files are not modified; pass these two environment variables at startup.
- By default, the wrapper looks for the real binary at `$HOME/.nix-profile/bin/opencode`. Override with `OPENCODE_ROUTER_REAL_OPENCODE` if installed elsewhere.

## Substitution Mechanism

`opencode 2.2.5` reads configuration from `OPENCODE_CONFIG` (file) and `OPENCODE_CONFIG_CONTENT` (inline JSON string). The wrapper parses `OPENCODE_CONFIG_CONTENT`, replaces only `provider.dgx` with the Ollama Cloud definition (`options.baseURL` and both model `id`s set to `deepseek-v4.1-flash:cloud`), writes the JSON back into the environment variable, and `exec`s `opencode`.

- Creates no temporary files, leaving nothing to clean up after `exec`.
- Never reads `~/.config/opencode/opencode.json` (which may contain secrets); `dgx` defaults (`limit`, `tools`) are constants in the wrapper.
- Preserves `model`, `agents`, `plugins`, `permissions`, and all other `provider` entries untouched.
- Because `baseURL` is per-provider, both `deepseek-v4.1-flash` and `deepseek-v4.1-flash-high` switch to Cloud IDs while keeping `options.reasoningEffort: "high"` on the high variant.

## Threshold and Logging Environment Variables

| Setting | Environment Variable | Default |
|---|---|---|
| Metrics URL | `OPENCODE_ROUTER_METRICS_URL` | `http://10.0.1.60:8000/metrics` |
| Threshold | `OPENCODE_ROUTER_THRESHOLD` | `0` (integer; negative allowed; routes to Cloud when `waiting > threshold`) |
| Timeout (seconds) | `OPENCODE_ROUTER_METRICS_TIMEOUT` | `1.5` (positive float; non-numeric or `<= 0` falls back to DGX with `invalid_timeout`) |
| Log path | `OPENCODE_ROUTER_LOG` | `${XDG_STATE_HOME:-$HOME/.local/state}/opencode-router/route.log` |
| Real `opencode` binary | `OPENCODE_ROUTER_REAL_OPENCODE` | `$HOME/.nix-profile/bin/opencode` |

Each log line is a JSON object with `time` (ISO8601 UTC), `waiting`, `threshold`, `route` (`dgx` or `cloud`), and `reason` (`below_or_equal_threshold`, `above_threshold`, `connect_error`, `timeout`, `format_error`, `invalid_threshold`, `invalid_timeout`, or `invalid_config_content`). Secrets (`OPENCODE_PASSWORD`, config body, API keys) are never logged, and log write errors never block startup.

## Manual Verification

When invoking manually, set `model` in `OPENCODE_CONFIG_CONTENT` so the wrapper recognizes a routed target:

```sh
export OPENCODE_CONFIG_CONTENT='{"model":"dgx/deepseek-v4.1-flash"}'
```

### Idle (routes to DGX)

```sh
tools/opencode-router/opencode_router.py --version
OPENCODE_CONFIG_CONTENT='{"model":"dgx/deepseek-v4.1-flash"}' \
OPENCODE_ROUTER_LOG=/tmp/route-idle.log \
  tools/opencode-router/opencode_router.py serve --hostname=127.0.0.1 --port=4096 &
sleep 2 && curl -s http://127.0.0.1:4096/models | head -c 200; kill %1
cat /tmp/route-idle.log   # route is "dgx"
```

### Simulated Busy (routes to Cloud)

```sh
OPENCODE_CONFIG_CONTENT='{"model":"dgx/deepseek-v4.1-flash"}' \
OPENCODE_ROUTER_THRESHOLD=-1 OPENCODE_ROUTER_LOG=/tmp/route-busy.log \
  tools/opencode-router/opencode_router.py serve --hostname=127.0.0.1 --port=4097 &
sleep 2 && kill %1
cat /tmp/route-busy.log   # route is "cloud", reason is "above_threshold"
```

### Non-Routed Model Pass-Through

```sh
OPENCODE_CONFIG_CONTENT='{"model":"ollama/glm-5.3:cloud"}' \
OPENCODE_ROUTER_THRESHOLD=-1 OPENCODE_ROUTER_LOG=/tmp/route-other.log \
  tools/opencode-router/opencode_router.py serve --hostname=127.0.0.1 --port=4098 &
sleep 2 && kill %1
test ! -e /tmp/route-other.log && echo "no routing record (as expected)"
```

## Constraints

- Routing is decided once at server startup and does not dynamically switch mid-process.
- Both `deepseek-v4.1-flash` and `deepseek-v4.1-flash-high` under `provider.dgx` switch to Cloud model IDs together.
- Only those two DeepSeek V4.1 Flash models are routed; all other models and invocations without `model` bypass `/metrics` probing and logging.
