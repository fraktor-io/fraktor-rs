# CodSpeed ホットパスベンチマーク

[English](README.md) | 日本語

`fraktor-rs` のホットパスを測るベンチマーク。[CodSpeed](https://codspeed.io/) で継続計測できるよう [`codspeed-criterion-compat`](https://crates.io/crates/codspeed-criterion-compat) で書いている。`benchmarks/codspeed` は独自の Cargo ワークスペースと `Cargo.lock` を持つ。`crates/` 配下のライブラリクレートとルートワークスペースは、ここから依存を受けない。

## 実行方法

`heavy-queue` を `PATH` に置き、リポジトリのルートで実行する。

```sh
heavy-queue run -- cargo bench --manifest-path benchmarks/codspeed/Cargo.toml --locked -- --test
heavy-queue run --exclusive -- cargo bench --manifest-path benchmarks/codspeed/Cargo.toml --locked
```

`--test` は各ケースを 1 回ずつ実行し、結果を検証する。`--test` を付けなければ、互換レイヤーが Criterion と同じく実時間を測る。CodSpeed のランナー（`cargo codspeed build` と `cargo codspeed run`）の下では、同じベンチマークを CodSpeed の CPU シミュレーションで測る。

## 継続的インテグレーション

[`.github/workflows/codspeed.yml`](../../.github/workflows/codspeed.yml) は、`main` への push、`crates/**`・`benchmarks/codspeed/**`・`Cargo.toml`・`rust-toolchain.toml`・ワークフロー自体のいずれかを変更する同一リポジトリの `main` 向け PR、`workflow_dispatch` のたびに、これらのベンチマークを CodSpeed の CPU シミュレーションで実行する。CodSpeed は各 PR を `main` のベースラインと比較し、PR にレポートを投稿する。結果は [app.codspeed.io/fraktor-io/fraktor-rs](https://app.codspeed.io/fraktor-io/fraktor-rs) で確認できる。

ワークフローは `benchmarks/codspeed` で、次のローカル実行と同じコマンドを実行する。

```sh
cargo install cargo-codspeed --version 6.1.0 --locked
cargo codspeed build --measurement-mode simulation --locked
codspeed run --mode simulation -- cargo codspeed run
```

`cargo-codspeed` のバージョンは `Cargo.lock` の `codspeed-criterion-compat` と揃える。結果のアップロードは [`codspeed` CLI](https://codspeed.io/docs/cli) が行い、CLI なしの `cargo codspeed run` はベンチマークを実行するだけである。

マルチスレッドのランタイム間ウォールクロック比較は [`benchmarks/actor-compare`](../actor-compare/README.ja.md) に分離している。定期実行の `ubuntu-latest` ワークフロー（[`.github/workflows/bench-actor-compare.yml`](../../.github/workflows/bench-actor-compare.yml)）が `--test` と `cargo deny` で劣化を防ぎ、参考値も計測する。基準にするウォールクロック比較は専用ハードウェア上で測る。

## 計測ケース

| ケース | 1 回の反復 |
| --- | --- |
| `classic_actor/tell_100` | classic アクター 1 体へ `tell` を 100 回送り、呼び出し元スレッドがシステムをアイドルまで駆動する。アクターが受け取った合計を検証する。 |
| `classic_actor/ask_round_trip` | エコーアクターへ classic の `ask` を 1 回送り、アイドルまで駆動する。返信を検証する。 |
| `classic_actor/spawn_stop` | classic アクター 32 体を 1 バッチで生成して停止し、アイドルまで駆動する。`pre_start` と `post_stop` の件数を検証する。 |
| `classic_actor/ping_pong` | classic アクター 2 体の間で 50 往復の ping-pong を行い、アイドルまで駆動する。全往復の完了を検証する。 |
| `classic_actor/ping_pong_on_executor` | ディスパッチャーが executor を持つアクター 2 体の間で、同じ 50 往復を行う。executor のタスクは呼び出し元スレッドが実行する。全往復の完了を検証する。 |
| `classic_actor/router_round_robin_100` | `Router` と `RoundRobinRoutingLogic` で 4 体のルーティーへ 100 件を配送し、アイドルまで駆動する。各ルーティーへの配送と合計を検証する。 |
| `typed_actor/tell_100` | typed のガーディアンへ `tell` を 100 回送り、アイドルまで駆動する。ガーディアンが受け取った合計を検証する。 |
| `typed_actor/ask_10` | typed アクター 2 体の間で `ActorContext::ask` の往復を順に 10 回行い、アイドルまで駆動する。10 件の応答がすべて届いたことを検証する。 |
| `typed_actor/spawn_stop` | typed のガーディアンから子アクター 32 体を 1 バッチで生成して停止し、アイドルまで駆動する。起動件数と `Signal::PostStop` 件数を検証する。 |
| `typed_actor/ping_pong` | typed アクター 2 体の間で 50 往復の ping-pong を行い、アイドルまで駆動する。全往復の完了を検証する。 |
| `serialization_addressing/actor_path_parse_format` | UID 付きのリモート `ActorPath` 文字列をパースし、`to_serialization_format` で再整形する。末尾のアクター名と整形結果を検証する。 |
| `serialization_addressing/byte_string_chunks` | 共有 64 バイトの `ByteString` チャンク 4 個を連結し、チャンク境界で分割、スライス、再連結、コンパクションを行う。最終長と境界バイトを検証する。 |
| `serialization_addressing/serialization_encode_decode` | `SerializationExtension` から組み込みの `ByteString` シリアライザを取得し、`Serializers::manifest_for` でマニフェストを求めて 128 バイトをエンコード・デコードする。ペイロードの一致を検証する。 |
| `stream_pipeline/map_map_fold_1000` | 融合した `GraphDsl` のグラフ（範囲ソース、`MapStage` 2 段、畳み込みシンク）をマテリアライズし、`GraphInterpreter` で 1,000 要素を完了まで流す。畳み込んだ合計を検証する。 |
| `stream_pipeline/broadcast_merge_1000` | 融合した `Broadcast` と `Merge` のダイヤモンドグラフ（`MapStage` 分岐 2 本）をマテリアライズし、`GraphInterpreter` で 1,000 要素を完了まで流す。合流後の合計を検証する。 |
| `stream_pipeline/balance_merge_1000` | 融合した `Balance` と `Merge` のダイヤモンドグラフ（`MapStage` 分岐 2 本）をマテリアライズし、`GraphInterpreter` で 1,000 要素を完了まで流す。合流後の合計を検証する。 |
| `stream_pipeline/length_field_framing_256` | 融合した `SimpleFramingProtocolEncoderStage` と `LengthFieldFramingStage` のパイプラインをマテリアライズし、64 バイトの `ByteString` 256 件を完了まで流す。フレーム数と合計バイト長を検証する。 |
| `remote_codec/tcp_framing_decode_32` | 1 接続分のバイト列から `TcpFramingDecoder` で 64 バイトのフレームを 32 個切り出す。フレーム数とペイロードの大きさを検証する。 |
| `remote_codec/envelope_encode_decode` | `EnvelopeHeader` と 64 バイトのペイロードを再利用するバッファへエンコードし、`EnvelopeDecoder` でデコードする。ヘッダーとペイロードを検証する。 |
| `config/parse_resolve` | 決まった `reference.conf` と `application.conf` のテキストを解析し、後者を前者に重ねて、置換、連結、マージのスタック、自己参照、`+=` による追加を解決する。解決した文字列、数値、リストを検証する。 |

アクターのベンチマークは既定のアクターシステムを使う。このシステムは、呼び出し元スレッドが `run_until_idle` で駆動したときだけメッセージを配送する。そのため全ケースが 1 スレッドで動き、計測区間にスレッドプールが入らず、結果が再現しやすい。`classic_actor/ping_pong_on_executor` は 2 体のアクターを executor を持つディスパッチャーに置き、executor のタスクも呼び出し元スレッドで実行する。メッセージはスレッドプールの上と同じ経路を通り、2 本目のスレッドは動かない。例外が 1 つある。`typed_actor/ask_10` は往復ごとにシステムのスケジューラへ ask のタイムアウトを登録し、応答が届くと取り消す。スケジューラのホイールは実時間で進むため、このケースだけは遅い実行でわずかに仕事が増えることがある。システムの起動とグラフの構築は計測区間の外にある。グラフのマテリアライズは計測区間に含む。

各ケースは計測ループの中で結果を検証する。配送経路が壊れると、速い時間を報告するのではなく実行が失敗する。

## ベンチマーク追加の方針

メッセージ単位・要素単位・フレーム単位・設定読み込み単位のホットパスを新しく追加または最適化するときは、代表的な決定的シングルスレッドのベンチマークを `benchmarks/codspeed` に追加する。この方針は今後の M10 Persistence と M11 Config モジュールにも適用する。新規ケースは `benchmarks/codspeed` 内に閉じた形を保ち、計測ループ内にスレッドプールを入れず、毎反復で出力や件数を厳密に検証する。

## 依存

`codspeed-criterion-compat` のライセンスは `MIT OR Apache-2.0`。`benchmarks/codspeed/Cargo.lock` がリポジトリのライセンス方針を満たすかは次で確認する。

```sh
heavy-queue run -- cargo deny --config deny.toml --workspace --locked --manifest-path benchmarks/codspeed/Cargo.toml check licenses bans sources
```
