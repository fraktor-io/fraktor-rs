# Changelog

[English](CHANGELOG.md) | 日本語

## Unreleased

### Changed

- kernel を crate `fraktor-actor-kernel` に分けた（#931 S10-3、#950）。`fraktor_actor::kernel::...` と `fraktor_actor::adaptor::...` の公開のパスは変わらない。ask の一族の 9 つの型と固有メソッドは kernel の crate に移り、`fraktor_actor::adaptor::...` の旧いパスは同じ型を指す。
- 型の表示が変わる：kernel の型と ask の一族の型の名前は `fraktor_actor_kernel::kernel::...` で始まる（`type_name`、`payload_type_name`、dead letter の行、`pekkoMessageClass`）。型名を文字列で照合している利用者は新しい型名へ直す。
- `fraktor-actor-port` を 0.2.0 にし、リンクの記号の名前に版を持たせた（`__fraktor_actor_port_execution_host_v0_2_0`）。

### Added

- 期限の時計の口 `fraktor_actor_port::{DeadlineTimer, deadline_timer, DeadlineDecision, DeadlineJob}` と、host と期限の時計を 1 つの提供元で登録する `define_execution_host!(Host, deadlines)`（#931 S10 の A2）。kernel の `blocking-api` を有効にした `ActorSystem` は、ask を呼ばなくても期限の時計を必要とする。std のバンドルでは adaptor-std が期限の時計を持つ。`blocking-api` を有効にしなければ、1 つの引数の `define_execution_host!(Host)` がそのまま使える。
- `fraktor_actor_port::define_execution_host!` を公開の API にした（`#[doc(hidden)]` を外した）。doc に 2 つの形と、1 つのバイナリにリンクする host はちょうど 1 つであることを書き、形ごとにリンクして動く例を足した。バンドル `fraktor-actor` に依存するバイナリでは、バンドルが呼ぶので利用者は呼ばない。
