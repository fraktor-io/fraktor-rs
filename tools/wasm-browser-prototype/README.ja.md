# Wasm ブラウザ・プロトタイプ

[English](./README.md) | 日本語

このクレートは、カーネルの既存のポートを通して、classic の `ActorSystem` を単一スレッドの WebAssembly ホストで動かす（#765）。ホストはブラウザのメインスレッドか Node のイベントループである。設計と判断の経緯は[設計文書](../../docs/design/issue-765-browser-wasm-actor-system.ja.md)にある。

クレートはルートのワークスペースの外にある。実行時の依存は `fraktor-actor-kernel`（既定のフィーチャなし）と `fraktor-actor-port` だけである。

## 仕組み

- タイマーとポンプは、すべて JavaScript のホストが持つ。モジュールは `env` の import でそれを頼み、ホストは export を呼んで返す。コールバックを予約する import と、すべての export は、対象の世代を名指す。
- `HostWakeSignal` は、トークンで名指したホストのタイマーで待つ。`HostTaskSpawner` は `ActorSystem::drive_async` の各ターンをその場で実行し、そのあとホストに制御を返す。そのため `pump` 1 回で進むのは高々 1 ターンである。
- `InstanceSlot` は、インスタンスで動く 1 つのシステムを世代ごとに保持する。他の世代あての呼び出しは何も変えず、古い呼び出しとして数える。
- `atomics` ターゲット機能を有効にしたビルドは `compile_error!` で止まる。アダプタが単一スレッドを前提にするためである。

## ファイル

| ファイル | 役割 |
|---|---|
| `src/` | アダプタ、世代スロット、モジュールの import と export（`src/wasm.rs`）。 |
| `scenario.mjs` | 両方の実行環境で動かすホストとシナリオ。 |
| `approve.mjs` | ビルドしたモジュールと `extensions.json` に対する、合成の #751 承認記録を書く。 |
| `run-node.mjs` | `tools/wasm-registration/loader.cjs` でモジュールを読み込み、Node の報告を出す。 |
| `run-browser.mjs`、`index.html`、`browser.mjs` | 同じファイルを headless Chrome に配り、ページの中でローダーと同じ確認を繰り返し、ブラウザの報告を出す。 |
| `specs/`、`tests/`、`examples/quint_trace.rs` | Quint モデル、MBT の再生とその fixture、試験、fixture の生成器。 |

## 動かし方

`wasm32-unknown-unknown` ターゲットを入れた Rust、Node 24、Chrome が要る。単一スレッドの確認試験には、同じターゲットを入れた `nightly-2026-11-25` も要る。stable の Rust は `atomics` の cfg を決して立てないためである。`RESULTS` にチェックアウトの外の空ディレクトリを指定し、このディレクトリで次のコマンドを実行する。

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

どちらの実行も、シナリオのすべての確認が成り立ったときだけ終了コード 0 で終わる。CI は `no-std-reentry` ジョブで `xtask wasm run` を通してこの手順を実行し、続けて2つの報告が一致することを確かめる（#1718）。

`scripts/check_pr.sh` は同じ手順を `xtask wasm run` で実行し、Chrome の実行ファイルを `CHROME` から読む。スクリプトを実行する前に、たとえば次のように設定する。

```bash
# macOS
export CHROME="/Applications/Google Chrome.app/Contents/MacOS/Google Chrome"
# Linux（Chrome か Chrome for Testing が PATH にある場合）
export CHROME="$(command -v google-chrome || command -v chrome)"
```

`CHROME` の代わりに `CHROME_FOR_TESTING` にディレクトリを設定すると、CI と同じ Chrome for Testing 159.0.8154.112 で実行する。`xtask wasm run` がそこに一度だけ取得し、zip の SHA-256 が固定した値と一致するときだけ入れる。どちらもなければ、Node の実行は行い、Chrome を実行しなかったことを `NOT RUN: headless Chrome` という目立つ表示で示して、終了コード 1 で終わる。

MBT の fixture が仕様と一致するかは、版を固定した Quint で確かめる。

```bash
QUINT="npx -y @informalsystems/quint@0.35.0" cargo run --locked --example quint_trace -- --check
```

## シナリオと報告

1 つのインスタンスで 3 つの世代を動かす。

1. 世代 1 は、2 つのアクターの間で ping を 5 回往復させ、30 ms のティックを 1 回届けてから止まる。
2. 世代 2 は、ティックが未着で、ホストのタイマーが張られ、長いやり取りが待ち行列にある状態で止まる。
3. 次に世代 3 を作る。世代 3 はまず古いコールバックを受ける。世代 2 が張った各トークンの遅れたタイマー・コールバックと、前の世代あての他の呼び出しである。そのあと世代 1 と同じ仕事をする。

報告には、実行環境と成果物の SHA-256 が載る。ほかに次の項目がある。

- `recreateWithOldIdRefused`: 世代 2 の作り直しが拒否されたこと。
- `staleAnswers` と `staleRejections`: 古いコールバックへの応答と、スロットが拒否した呼び出しの数。
- `openTimers` と `pendingPumps`: 最後に残ったホストのタイマーとポンプ要求。
- 世代ごとの項目: イベントログ、ポンプ回数、張ったトークン、消したタイマーと発火したタイマー、pong の数、ティックの数、遅延より前に届いたティックの数。
