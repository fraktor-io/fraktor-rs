# #951 adaptor-tokio の crate（#931 S11）

- S11 の前半は [#1066](https://github.com/fraktor-io/fraktor-rs/pull/1066) で Tokio adaptor と契約試験を追加した。後半は S10 で分けた workspace とバンドルに接続する。
- 元の設計：`docs/design/issue-931-crate-split.md` の §7、§9.3、決定 D8。

## 入れるもの

`crates/fraktor-actor-adaptor-tokio` は、fraktor の crate では `fraktor-actor-port` だけに依存する。外部の依存は tokio（`rt`、`sync`、`time`）だけである。kernel を知らず、kernel を駆動しない。

| モジュール | 型 | 実装する port |
|:---|:---|:---|
| `boundary` | `TokioChannel<E>` | `Transport<E>`。tokio の unbounded の mpsc と `Notify` で運ぶ。`wake_signal()` は、post が上げる `TokioSignal` を返す |
| `dispatch` | `TokioSignal` | `WakeSignal`。旗と `Notify` |
| `time` | `TokioClock` | `Clock`。渡された runtime の時計で測る。読むときに runtime に入るので、runtime の外のスレッド（系を駆動する呼び手）も同じ時計を読む。試験が止めた時計は、試験が進めた分だけ進む。系の時計にだけ使い、待ちの期限には使わない |
| `scheduler` | `TokioTickDriver` | `SchedulerTick` を回す入力の adaptor。渡された runtime の task で `next_tick` を呼び、`Sleep` の間は runtime の timer で眠る |
| `wait`（crate の中だけ） | なし | `Notify` の future を、runtime なしで期限まで待つ。`Instant` で表せない長い `max` は、期限なしとして待つ |

モジュールの名前は、port と adaptor-std の S6c のまとまりにそろえた。型が1つのまとまりは末端のモジュールのままで、crate の根から再公開する。

D8 のとおり、port は同期のままである。`poll_within` と `wait` は呼んだスレッドを止める。runtime がなくても動くが、runtime の worker のスレッドから呼ぶと、その worker の task が止まる。async の駆動は S12 で判断する。

## 契約の試験

port の trait ごとに、契約の1項目を1つの汎用の関数にし、std と tokio の実装でそれぞれ実体化する（§7）。試験の名前は `<port>::adaptor_std::<項目>` と `<port>::adaptor_tokio::<項目>` になる。

| port | 項目の数 | 元にした試験 |
|:---|---:|:---|
| `Transport<E>` | 8 | adaptor-std の `boundary_test.rs`（#1015 の2本を含む）。2つの待ちが2つの post を1つずつ取る項目を足した |
| `WakeSignal` | 4 | adaptor-std の `dispatch_test.rs`。最大時間の待機を通知で終える項目を含む（#1068） |
| `Clock` | 2 | 新規 |
| `SchedulerTick` の driver | 3 | adaptor-std の `scheduler_test.rs`。driver を止めた後に wheel を進めない項目を足した |

adaptor-std の単体の試験は、そのまま残す。

## workspace と CI

`fraktor-actor-adaptor-tokio` はルートの workspace に属し、ルートの `Cargo.lock` と lint 設定を使う。`scripts/check_crate_dependencies.py` が fraktor 内の依存先を `fraktor-actor-port` に限る。

契約試験はバンドルの `tests/port_contract/` に置く。CI の `check` では、workspace の既定の試験で std の17件を実行する。バンドルの `--features tokio --test port_contract` では std と tokio の34件を実行する。`--no-default-features` は `thumbv7em-none-eabihf` 向けのビルドで確かめる。

バンドルの feature `tokio` は `std` と Tokio adaptor を有効にする。利用者は `fraktor_actor_adaptor_tokio` の型を直接使う。
