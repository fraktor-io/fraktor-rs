# クラスタの移植の計画：crate・状態の持ち主・検証・順番（#884）

[English](cluster-port-plan.md) | 日本語

- 状態：設計は 2026-12-23 に承認済み。オーナーは 2026-12-27 に、remote の層を必要としない部分（9 節のレーン A）について、実装の開始を承認した。同じ日に、9.8 節の 7 項目もすべて承認した。kernel のスライスは、#2804 と、9.3〜9.7 節の設計の承認を待つ。
- 出典：#884 の本文。1〜9 節の番号は #884 と同じである。2026-12-24 に設計を改め、実行モデルも Pekko に合わせた。3.1 節、3.2 節、9 節の段階の設計の条件が新しく、それに合わせて 2 節、4 節、5.1 節、6.4〜6.6 節を直した。同じ日に、オーナーが Pekko HTTP を参考資料にすること（D7）と、LMDB を依存に入れること（D8）を承認し、レビューを受けて 2 節、3.1 節、3.2 節、4 節、6.4 節、9 節を直した。2026-12-27 に、9 節を 3 つのマイルストーンの形に書き直し、最初のマイルストーンの設計の表を加えた。同じ日にオーナーが 4 つの決定（Q1〜Q4）を行い、2 節、3 節、4 節、6.1 節、8 節、10 節をいまの状態に合わせた。
- 関連：#886（永続化）。Pekko の `cluster-sharding` モジュールは `persistence` に依存する。
- 根拠：Pekko と Pekko Management の動きについての記述は、コードを読んだ結果である。どれも実行はしていない。

版とパス：

- fraktor-rs のパスと行は、`main` の `bd6ceba03` のものである。9 節と、そう断っている箇所では、`5c40a3f9aa`（2026-12-27）のものである。
- Pekko のパスと行は、v2.0.0（`9fbd2283b1cf701c90a1223bf621942c191db61f`）のものである。
- Pekko のパスは短く書く。`cluster/X.scala` や、ただの `X.scala` は、その箇所で説明しているモジュールの、その名前の本体のソースファイルを指す。`cluster-sharding.md` と `cluster-sharding-concepts.md` は `docs/src/main/paradox/typed/` に、`rolling-updates.md` は `docs/src/main/paradox/additional/` にある。
- Apache Pekko Management のパスと行は、その v2.0.0（`6835c9e7f3ca43d4929e13ab80f098fdf8ebdb4a`）のものである。Pekko とは別のリポジトリである。`mgmt:` で始め、ファイル名だけを書く。`mgmt:<module>/reference.conf` は `<module>/src/main/resources/reference.conf` である。同じ名前のファイルが 2 つあるときは、`scaladsl` か `rolling-update-kubernetes` にある方を指す。

## 要約

1. **範囲。** Pekko v2.0.0 のクラスタのモジュールを、メンバー管理からシャーディングまで移植する。Pekko Management v2.0.0 に従うクラスタの管理機能も加える（1 節）。仮想アクターは先送りする（D1）。Pekko のノードも入るクラスタには対応しない（D4）。
2. **crate。** Pekko のモジュールと依存の向きに従う。`fraktor-cluster-port` は、最初は作らない。クラスタの kernel は、config の構文解析器を使ってよい（Q3）。どのモジュールも classic を先に移植し、typed の API はその上の crate にする（2 節）。
3. **状態と実行。** Pekko と同じく、どの状態も 1 つの actor が持つ（3 節）。actor が始まる場所と、動くディスパッチャーとスケジューラーも、Pekko と同じにする（3.1 節）。Pekko のとおりに作れないものには、先に承認が要る（3.2 節）。
4. **シャーディング。** 最初のリリースに、coordinator を専用のノードで動かす選択肢（5 節）と、ローリングアップデートへの対応（6.4 節）を入れる。シャーディングが何を保証し、どこまでかは 7 節に書く。
5. **検証。** 8 節で、それぞれの主張を Lean、Quint、本物の経路での再生、複数ノードの試験のどれで確かめるかを決める。契約と内部の手順は、別のモデルにする。
6. **順番。** 複数のノードのクラスタ（M1）、classic のシャーディング（M2）、typed のシャーディング（M3）の順に進める。ほかのモジュールは、それぞれに要る部分だけを作る。エンティティの記憶は M3 のすぐ後にする（Q2）。先にそろえる必要があるもの、スライス、M1 の設計の表のすべては、9 節に挙げる。

## 1. 目的と範囲

Apache Pekko v2.0.0 のクラスタのモジュールを移植し、Pekko の本体に無い部分を 1 つ加える。

1. **Pekko v2.0.0 のクラスタのモジュール。** メンバー管理、ダウン判定、シングルトン、publish-subscribe、分散データ、シャーディングと、それぞれの typed の API。
2. **クラスタの管理機能。** ブートストラップ、ヘルスチェックとクラスタの状態を返す HTTP のエンドポイント、Kubernetes 向けの部分。これらは、別の Apache-2.0 のプロジェクトである Apache Pekko Management v2.0.0 に従う（D6）。

クラスタのメンバーは、すべて fraktor のノードである。JVM 上の Apache Pekko のノードも入るクラスタには対応しない（D4）。

仮想アクター（識別子で宛先を指定し、必要になったときに起動する actor。grain とも呼ばれる）は、この範囲に入れない。シャーディングと並べて出すと、利用者は最初から難しい選択を迫られる。coordinator を使わない配置には、独自の引き継ぎの手順も要る。Cluster Sharding では足りない実際の用途が出たら、改めて考える。D1 と[付録](#付録仮想アクター先送り)を参照。

`fraktor-edge`（#2062）は別の提案である。この設計では、エッジのノードはクラスタのメンバーではない。`fraktor-edge-*` の crate はクラスタの crate に依存せず、逆の依存も無い。

### 当てはまるワークスペースの決まり

- crate の名前に `-rs` を付けない。
- `*-domain` の crate は `no_std` で、依存が無く、Lean 4 の証明を持つ。
- `*-port` の crate は `no_std` で、依存が無い。
- `*-kernel` の crate は `alloc` を使う `no_std` で、ログの窓口を持たず、ロックを持ったまま利用者のコールバックを呼ばない。
- ソケットを開くコード、DNS クライアント、Kubernetes クライアントは、`*-adaptor-*` の crate にだけ置く。

## 2. Pekko のモジュールに合わせた crate の地図

モジュールは classic を先に移植する。typed の API は、Pekko と同じく、その上の別の crate にする。crate の名前は仮のものである。

| Pekko のモジュール | Pekko での依存（`build.sbt`） | fraktor の crate | 中身 |
|---|---|---|---|
| `coordination` | actor（622-623） | `fraktor-coordination` と、純粋な判定のための `fraktor-coordination-kernel-domain` | `Lease`。リースを使うダウン判定の戦略、シングルトン、シャーディングが使う |
| `discovery` | actor（615-616） | `fraktor-discovery` | `ServiceDiscovery` と、その config、aggregate、DNS の方式 |
| `cluster` | remote、coordination（160-163） | `fraktor-cluster-kernel-domain`、`-kernel` と、バンドルの `fraktor-cluster` | メンバー管理、ゴシップ、到達可能性、障害検知、ダウン判定、`ClusterActorRefProvider`、`ClusterRemoteWatcher`、クラスタ対応のルーター、`JoinConfigCompatChecker`、複数のデータセンター |
| `cluster-tools` | cluster、coordination（205-208） | `fraktor-cluster-tools` | シングルトン、分散 publish-subscribe、クラスタクライアント |
| `distributed-data` | cluster（216-217） | `fraktor-distributed-data-kernel-domain`、`-port`、`-kernel`、永続の保存先の adaptor と、バンドル | `Replicator`、CRDT、永続の保存先 |
| `cluster-typed` | actor-typed、cluster、cluster-tools、distributed-data（548-553） | `fraktor-cluster-typed` | typed の `Cluster`、typed のシングルトン、`ClusterReceptionist`、typed の分散データ |
| `cluster-sharding` | cluster、distributed-data、persistence、cluster-tools（188-197） | `fraktor-cluster-sharding-kernel-domain`、`-kernel` と、バンドル | coordinator、region、シャード、割り当て、passivation、記憶するエンティティ、coordinator の配置（5 節）、ローリングアップデートへの対応（6.4 節） |
| `cluster-sharding-typed` | cluster-typed、cluster-sharding、任意で persistence-typed（567-573） | `fraktor-cluster-sharding-typed` | `ClusterSharding`、`EntityRef`、`ShardedDaemonProcess`、シャーディング越しの信頼できる配達 |
| `cluster-metrics` | cluster（175-177） | 最初の計画には入れない | 上のほかのモジュールは、これに依存しない |
| `pki` | actor。注釈 1 つのためだけ（419-421） | `fraktor-pki` | PEM のデータ（`pki/.../PEMDecoder.scala:67`）と、PKCS#1 か PKCS#8 の形の秘密鍵（`pki/.../DERPrivateKeyLoader.scala:47`）を読む。fraktor にはまだ無い |
| Pekko Management の `management` | pekko-stream、pekko-http。クラスタのモジュールには依存しない（`mgmt:project/Dependencies.scala:81-89`） | `fraktor-cluster-management-core` | HTTP のサーバー、経路の提供元、ヘルスチェック（6.6 節） |
| Pekko Management の `management-pki` | pekko-pki。クラスタのモジュールには依存しない（`mgmt:project/Dependencies.scala:91-93`） | `fraktor-cluster-management-pki` | クライアントの TLS。PEM ファイルの証明書を信頼し、TLS の最低の版を強制する（`mgmt:PemManagersProvider.scala:165-202`） |
| Pekko Management の `management-cluster-bootstrap` | `management`、`management-pki`、cluster、discovery、pekko-http-core（`mgmt:project/Dependencies.scala:132-140`、`mgmt:build.sbt:157-168`） | `fraktor-cluster-management-bootstrap` | ブートストラップ（6.6 節） |
| Pekko Management の `management-cluster-http` | `management`、cluster、cluster-sharding、pekko-http-core（`mgmt:project/Dependencies.scala:121-130`、`mgmt:build.sbt:145-155`） | `fraktor-cluster-management-http` | クラスタとシャードの HTTP のエンドポイント、メンバーかどうかを見る準備の検査（6.6 節） |
| Pekko Management の `rolling-update-kubernetes` | `management-pki`、cluster、pekko-http（`mgmt:project/Dependencies.scala:142-149`、`mgmt:build.sbt:178-188`） | `fraktor-cluster-management-rolling-update` | Kubernetes から取る `app-version`、Pod の削除コスト（6.6 節） |
| Pekko Management の `discovery-kubernetes-api` | discovery、`management-pki`、pekko-stream、pekko-http（`mgmt:project/Dependencies.scala:57-63`、`mgmt:build.sbt:85-91`） | `fraktor-discovery-adaptor-kubernetes` | `ServiceDiscovery` の Kubernetes の方式（6.5 節）。クラスタには依存しない |

管理の crate は、Pekko Management のモジュールと 1 対 1 にする。ヘルスチェックだけが要るプログラムはクラスタに依存せず、シャーディングに依存するのは `fraktor-cluster-management-http` だけになる。HTTP は #2694 の crate を使う。Apache Pekko HTTP v2.0.1 を、fraktor の stream の上に移植するものである（D7）。pekko-http-core に当たる `fraktor-http-core`、pekko-http に当たる `fraktor-http`、ソケットと TLS の `fraktor-http-adaptor-tokio` がある。名前と分け方は、その Issue で決める。Kubernetes と話すコードは adaptor の crate に置き（1 節）、そのために管理の crate を必要に応じて分ける。

分散データの LMDB の保存先は、独立した crate にする。仮の名前は `fraktor-distributed-data-adaptor-lmdb` である。LMDB に直接依存するのは、この crate だけである（D8）。バンドルの `fraktor-distributed-data` は、ほかの adaptor と同じようにこの crate をつなぐ。そのため、バンドルを使うプログラムには LMDB も入る。Pekko も同じで、`distributed-data` のモジュールは `lmdbjava` に依存し（`project/Dependencies.scala:297`）、LMDB の保存先が既定である（`distributed-data/src/main/resources/reference.conf:115`）。既定では、保存先の actor は動かない。`durable.keys` が空で（`:98`）、`Replicator` は永続にするキーがあるときだけ保存先の actor を始めるからである（`Replicator.scala:1334-1347`）。シャーディングは、自分の `Replicator` に `shard-*` を設定するが（`cluster-sharding/src/main/resources/reference.conf:406`）、使うのはエンティティを記憶するときだけである（`ClusterSharding.scala:745-748`）。

**`fraktor-cluster-port` は、最初は作らない。** クラスタがホストから得るものは、乱数と壁時計である。どちらも `ExecutionHost` にある（`random_u64` と `wall_clock_millis`、`crates/actor/port/src/execution_host.rs:134`、`:139`）。単調な時刻は `Clock` から得る（`crates/actor/port/src/clock.rs:33`）。`DowningProvider` は port の crate に置けない。`Props` を返すが（`DowningProvider.scala:55-77`）、port の crate は依存を持たないからである。既存の port に無い OS の機能が要ると分かったときにだけ、この crate を作る。`fraktor-distributed-data-port` は、永続の保存先と一緒に足す。扱うのは `Arc<str>` のキーとバイト列だけなので、これも依存を持たない。

Pekko Management のほかのモジュールは予定に無い。Kubernetes のリース、ログのレベル、Consul と AWS による discovery である。

### 依存の向き

バンドルは、kernel をその adaptor につなぐ。kernel はほかの kernel に依存し、バンドルには決して依存しない。`crates/persistence` と `crates/remote` は、すでにこの向きである。

```mermaid
flowchart TD
  AK["fraktor-actor-kernel"]
  AT["fraktor-actor-typed"]
  RK["fraktor-remote-kernel"]
  CFG["fraktor-config-kernel"]
  CO["fraktor-coordination"]
  COD["fraktor-coordination-kernel-domain"]
  DI["fraktor-discovery"]
  CK["fraktor-cluster-kernel"]
  CD["fraktor-cluster-kernel-domain"]
  CT["fraktor-cluster-tools"]
  DD["fraktor-distributed-data-kernel"]
  DDD["fraktor-distributed-data-kernel-domain"]
  DDP["fraktor-distributed-data-port"]
  CTY["fraktor-cluster-typed"]
  SK["fraktor-cluster-sharding-kernel"]
  SD["fraktor-cluster-sharding-kernel-domain"]
  STY["fraktor-cluster-sharding-typed"]
  ST["fraktor-stream-kernel"]
  HC["fraktor-http-core"]
  HT["fraktor-http"]
  PKI["fraktor-pki"]
  MC["fraktor-cluster-management-core"]
  MP["fraktor-cluster-management-pki"]
  MB["fraktor-cluster-management-bootstrap"]
  MH["fraktor-cluster-management-http"]
  MR["fraktor-cluster-management-rolling-update"]
  DK["fraktor-discovery-adaptor-kubernetes"]

  RK --> AK
  CO --> AK
  CO --> COD
  DI --> AK
  CK --> CD
  CK --> RK
  CK --> CO
  CK --> CFG
  CT --> CK
  CT --> CO
  DD --> CK
  DD --> DDD
  DD --> DDP
  CTY --> AT
  CTY --> CK
  CTY --> CT
  CTY --> DD
  SK --> CK
  SK --> DD
  SK --> CT
  SK --> SD
  STY --> CTY
  STY --> SK
  ST --> AK
  HC --> ST
  HT --> HC
  MC --> ST
  MC --> HT
  MP --> PKI
  MB --> MC
  MB --> MP
  MB --> CK
  MB --> DI
  MB --> HC
  MH --> MC
  MH --> CK
  MH --> SK
  MH --> HC
  MR --> MP
  MR --> CK
  MR --> HT
  DK --> DI
  DK --> MP
  DK --> ST
  DK --> HT
```

`fraktor-cluster-sharding-kernel` は、Pekko のモジュールと違い、まだ永続化に依存しない。それが要るのは、`state-store-mode = persistence` と、記憶するエンティティのイベントソースの保存先だけである。どちらかを足す変更が、依存も足す（9.2 節）。

次の 2 つの検査で守る。検査は、crate ができる前からその名前を知っている。そのため、最初の crate を足す pull request から検査が効く。

- **config との境界。** `xtask crate-boundary`（`tools/xtask/xtask/src/crate_boundary.rs`）が、クラスタ、分散データ、シャーディングのバンドルを挙げている。バンドルは、`config` feature の後ろで config の crate を使ってよい。クラスタの系の kernel のうち、config の crate に依存してよいのは `fraktor-cluster-kernel` だけで、相手は `fraktor-config-kernel`、種類は normal だけである（Q3）。この規則は Lean で証明し、`tools/xtask/specs/crate_boundary.qnt` で再生する。
- **依存の向き。** `tools/xtask/crate-boundary-domain/src/cluster_family.rs` が、どの crate が登録済みかと、各 crate が依存してよい相手を決める。`scripts/check_crate_dependencies.py` は、`xtask cluster-boundary` を通してその判定を受け取る。依存が通るのは、上の図にバンドルの辺を加えたものに、相手までの経路があるときだけである。ただし `Withheld` が挙げる経路は通らない。これは `tools/lean/tooling/CrateBoundary/ClusterFamily.lean` で証明している。名前がこの系のものなのに登録されていない crate は、失敗になる。たとえば `fraktor-cluster-port` である。管理と discovery の crate は、足すときに登録する。

## 3. 状態の持ち主

次のどの状態も、1 つの actor に属する。ほかの actor は、メッセージか、公開されたイベントを通して読む。持ち主もその名前も Pekko のものである。これらの actor がどこで始まり、何の上で動くかは、3.1 節に書く。

| 状態 | 持ち主の actor | 何が変えるか | ほかからの読み方 |
|---|---|---|---|
| ゴシップ、メンバー、到達可能性、ベクタークロック | `ClusterCoreDaemon`（`cluster/ClusterDaemon.scala:341`）。`ClusterDaemon`（`:220`）と `ClusterCoreSupervisor`（`:288`）の下にある | join、leave、down の指示、受け取ったゴシップ、障害検知の定期的な確認、`QuarantinedEvent`（`:624`） | `CurrentClusterState`（`ClusterEvent.scala:105`）と `ClusterDomainEvent`（`:76`） |
| 同期で読むクラスタの状態（`Cluster.state`、`selfMember`、`Cluster.scala:257-262`） | 書き手が 1 つの読み取り用の写し。その listener の actor が、変更できないスナップショットを丸ごと置き換える（`ClusterReadView.scala:51-162`） | `ClusterDomainEvent` | 誰でもスナップショットを読める。Pekko と同じく、core daemon の状態より古いことがある |
| イベントの購読者と、最後に公開した状態 | `ClusterDomainEventPublisher`（`ClusterEvent.scala:654`） | core daemon からの新しいゴシップ | 購読。`ReachabilityChanged`（`:429`）はクラスタのモジュールの内部だけのもの |
| 監視するノードへのハートビート | `ClusterHeartbeatSender`（`ClusterHeartbeat.scala:107`）と受け手（`:42`） | タイマー、メンバーのイベント | 障害検知の登録簿（`Cluster.scala:129-134`） |
| ダウン判定の戦略と、安定を待つ期限 | `SplitBrainResolver`（`sbr/SplitBrainResolver.scala:107`） | クラスタのイベント、`ThisActorSystemQuarantinedEvent`（`:123-127`）、定期のタイマー（`:181-183`） | どのノードをダウンさせるかを、クラスタに伝える |
| 監視している遠隔のノード | `ClusterRemoteWatcher`（`ClusterRemoteWatcher.scala:70`） | メンバーのイベントとハートビート | `AddressTerminated`、続いて各監視者への `Terminated` |
| シングルトンを動かすノード | `ClusterSingletonManager`（`cluster-tools/.../ClusterSingletonManager.scala:503`）。ノードごとに 1 つ | 最古のメンバーの交代、引き継ぎのメッセージ | `ClusterSingletonProxy` |
| トピックの登録簿 | `DistributedPubSubMediator`（`cluster-tools/.../DistributedPubSubMediator.scala:556`） | 購読のメッセージ、登録簿のゴシップ | publish と send のメッセージ |
| 複製したデータ | `Replicator`（`distributed-data/.../Replicator.scala:1282`） | 更新、ゴシップ、ノードの除去後の刈り取り | get と subscribe のメッセージ |
| シャードから region への対応表 | `ShardCoordinator`（`cluster-sharding/.../ShardCoordinator.scala:707`）。エンティティの型ごとに 1 つで、5 節で述べるノードの上のクラスタシングルトンとして動く（`ClusterSharding.scala:834-838`） | region の登録、割り当て、再配置、終了 | `ShardRegion` が各シャードの居場所を手元に覚える |
| シャードを待つメッセージ | `ShardRegion`（`ShardRegion.scala:618`） | 居場所の分からないシャード、引き渡し | 読めない |
| 1 つのシャードのエンティティ | `Shard`（`Shard.scala:432`） | エンティティの開始、passivation、終了、引き渡し | region を通るエンティティのメッセージ |
| ブートストラップ：接触点、それらが報告する seed node、判定の最中かどうか | `BootstrapCoordinator`（`mgmt:BootstrapCoordinator.scala:141`、`:165-168`）。ノードごとに 1 つ（`mgmt:ClusterBootstrap.scala:111-112`） | discovery の結果、問い合わせへの答え、タイマー | 読めない。クラスタに join の指示を送って止まる（`mgmt:BootstrapCoordinator.scala:283-308`） |
| Pod の削除コストのための、古い順のメンバー | `PodDeletionCostAnnotator`（`mgmt:PodDeletionCostAnnotator.scala:53`）。ノードごとに 1 つ | `MemberUp` と `MemberRemoved` のイベント（`:68-84`） | 自分の Pod のコストを Kubernetes に書く |

Pekko Management はヘルスチェックの結果を持たない。要求のたびに検査を走らせる（`mgmt:HealthChecksImpl.scala:204-231`）。シャーディングの検査は、自分の値を 2 つ持つ。登録を見たかどうかと、このメンバーが up になったのを最初に見た時刻である（`ClusterShardingHealthCheck.scala:81-99`）。

判断は、domain の純粋な関数が計算する。状態を持つ actor が、それを当てはめる。actor の外にあるメンバーの情報は、読み取り用の写しの、変更できないスナップショットだけである。これは 1 つの actor が丸ごと置き換える。

Pekko には、actor の外で共有する値もいくつかある。fraktor も同じものを、同じ書き手で持つ。`Cluster` の拡張が持つ障害検知の登録簿（`Cluster.scala:129-144`）と、`ClusterSharding` の拡張が持つ、始めた region とプロキシへの参照（`ClusterSharding.scala:189-190`）である。

### 3.1 actor が動く場所

fraktor は、状態の持ち主だけでなく、実行モデルも Pekko に合わせる。この節では、`pekko.actor.internal-dispatcher` を「内部用」、`pekko.actor.default-dispatcher` を「既定」と呼ぶ。actor のディスパッチャーは、次の 3 つの決まりで決まる。

- 子が親のディスパッチャーで動くのは、Pekko のコードがそれを渡している所だけである。
- `Props` がディスパッチャーを名指しすることがある。設定から取る場合と、固定の場合がある。
- `Props` が名指ししない actor は、「既定」で動く。システムアクターでも、「内部用」で動く actor の子でも同じである（`actor/.../actor/Props.scala:159-162`、`actor/.../actor/ActorRefProvider.scala:703-715`）。

次の actor は、システムアクターとして `/system` の下で始まる。

| システムアクター | ディスパッチャー | その子 |
|---|---|---|
| `ClusterDaemon`（`Cluster.scala:208-212`） | `pekko.cluster.use-dispatcher`。初期値は「内部用」（`cluster/src/main/resources/reference.conf:161`） | 同じもので動く：監督者、core daemon、publisher、ハートビートの受け手（`ClusterDaemon.scala:254-262`、`:299-306`）、ハートビートの送り手（`:592-596`）、協調シャットダウンのときにクラスタから離れる actor（`:273-274`）、seed node の処理（`:756-762`）。「既定」で動く：Pekko のダウン判定の actor（下を参照）と、「メンバーが up になった」「メンバーが除かれた」のコールバックを走らせる actor（`:269-272`） |
| 読み取り用の写しの listener（`ClusterReadView.scala:69-162`） | 同じ設定 | 無し |
| typed の `Cluster` の購読と manager。`clusterStateSubscriptions` と `clusterCommandManager`（`cluster-typed/.../internal/AdaptedClusterImpl.scala:173-186`）。manager は、初めて使われたときに始まる | 「既定」。`Props` が空だからである | 無し。失敗したとき、購読は resume で状態を保ち（`:175-176`）、manager は restart する（`:182-183`） |
| `ClusterRemoteWatcher`。provider が始める（`ClusterActorRefProvider.scala:68-74`） | 「内部用」に固定（`ClusterRemoteWatcher.scala:51`） | 無し |
| `DistributedPubSubMediator`（`DistributedPubSubMediator.scala:952-959`） | `pekko.cluster.pub-sub.use-dispatcher`。初期値は「内部用」（`cluster-tools/src/main/resources/reference.conf:39`） | 「既定」で動く：トピックとグループ（`:917`、`:449`） |
| クラスタクライアントの receptionist（`ClusterClient.scala:643-655`） | `pekko.cluster.client.receptionist.use-dispatcher`。初期値は「内部用」（`cluster-tools/src/main/resources/reference.conf:77`） | 「既定」で動く：応答の中継（`:1028`） |
| typed のシングルトンの manager とプロキシ（`AdaptedClusterSingletonImpl.scala:61-76`、`:86-89`）。classic の API では、利用者が両方を始める | 「内部用」に固定（`ClusterSingletonManager.scala:187`、`ClusterSingletonProxy.scala:146`）。これを変える設定は無い | 同じもので動く：最も古いメンバーの変化をためる、manager の actor（`ClusterSingletonManager.scala:643`）。シングルトンは、自分の `Props` のディスパッチャーで動く（`:922`） |
| `Replicator`（`DistributedData.scala:64`）と、その前に立つ typed の仲介（`ddata/typed/scaladsl/DistributedData.scala:112-118`） | `pekko.cluster.distributed-data.use-dispatcher`。初期値は「内部用」（`distributed-data/src/main/resources/reference.conf:41`） | 同じもので動く：読み書きの集約（`Replicator.scala:1660`、`:1769`、`:1892`）。専用のスレッドで動く：永続の保存先（下を参照） |
| typed の receptionist（`internal/receptionist/ReceptionistImpl.scala:46-49`） | 「内部用」に固定 | クラスタでは、自分専用の `Replicator`（`ClusterReceptionist.scala:203`）。`pekko.cluster.typed.receptionist.distributed-data.use-dispatcher` で動く。変えなければ、分散データの設定と同じ値である（`ClusterReceptionistSettings.scala:50`、`cluster-typed/src/main/resources/reference.conf:32`） |
| `ClusterShardingGuardian`（`ClusterSharding.scala:192-197`） | `pekko.cluster.sharding.use-dispatcher`。初期値は「内部用」（`cluster-sharding/src/main/resources/reference.conf:421`） | 同じもので動く：各 coordinator のシングルトンの manager（`ClusterSharding.scala:834-838`）、region とプロキシ（`:858-870`、`:892-902`）、その下のシャード（`ShardRegion.scala:1350-1364`）。role ごとの `Replicator` は、自分の設定のディスパッチャーで動く（`ClusterSharding.scala:751-764`）。残りは下に書く |
| typed のシャーディングの補助の actor（`ClusterShardingImpl.scala:204-206`、`:313`、`ReplicatedShardingExtensionImpl.scala:80-82`）と、external の割り当ての状態の actor（`ExternalShardAllocationStrategy.scala:147-151`） | 「既定」 | 無し |
| `SD-DNS`。システムが `async-dns` を使わないときの、DNS による discovery の resolver（`DnsServiceDiscovery.scala:88-96`） | `pekko.io.dns.dispatcher`。初期値は「内部用」（`actor/.../io/Dns.scala:107-115`、`actor/src/main/resources/reference.conf:1196`） | 同じもので動く：resolver 1 つ（`discovery/src/main/resources/reference.conf:7-17`）。「既定」で動く：その上のルーター（`actor/.../routing/RoundRobin.scala:87`）と、ネームサーバーごとのクライアント（`actor/.../io/dns/internal/AsyncDnsManager.scala:78-84`） |
| `BootstrapCoordinator`（`mgmt:ClusterBootstrap.scala:111-112`）と `PodDeletionCostAnnotator`（`mgmt:PodDeletionCost.scala:70`） | 「既定」（`mgmt:BootstrapCoordinator.scala:55-56`、`mgmt:PodDeletionCostAnnotator.scala:220`） | 「既定」で動く：接触点ごとに 1 つの、問い合わせの actor（`mgmt:BootstrapCoordinator.scala:404-405`） |

- **ダウン判定の actor。** 「既定」で動く。ただし、Pekko のコードの意図は違う。core daemon は、ディスパッチャーの名指しが無いダウン判定の actor に、親のディスパッチャーを渡そうとして、`props.dispatcher` が空の文字列かを見る（`ClusterDaemon.scala:458-462`）。このメソッドは、空の文字列の代わりに「既定」の名前を返す（`actor/.../actor/Props.scala:159-162`）。そのため、この条件は決して真にならない。`SplitBrainResolver.props` はディスパッチャーを名指ししない（`sbr/SplitBrainResolver.scala:50-51`）。fraktor は、Pekko のコードの意図ではなく、実際の動きに従う。「内部用」で扱うのは、リースの答えだけである（`:188-189`、`:379`、`:640`）。`Props` がディスパッチャーを名指しするダウン判定の actor は、そこで動く。
- **利用者の actor。** エンティティとシングルトンは、利用者の `Props` が名指しするディスパッチャーで動き、名指しが無ければ「既定」で動く。上の設定は、これらには効かない（`Shard.scala:1178`、`cluster-sharding/src/main/resources/reference.conf:417-421`）。
- **「既定」で動くシャーディングの actor。** シャードの coordinator と、その上の backoff の監督者の `Props` は、ディスパッチャーを名指ししない（`ShardCoordinator.scala:69`、`:83-90`、`ClusterSharding.scala:819-829`）。そのため、さらに上のシングルトンの manager は「内部用」で動くのに、この 2 つは「既定」で動く。再配置の作業の actor は coordinator に従う（`ShardCoordinator.scala:1372-1379`）。記憶するエンティティの保存先（`Shard.scala:461`、`ShardCoordinator.scala:1612`）、それらのエンティティを始める actor（`ShardRegion.scala:686`、`RememberEntityStarter.scala:94`）、引き渡しのときにエンティティを止める actor（`Shard.scala:914`）も「既定」で動く。
- **シャーディング越しの信頼できる配達。** Pekko が送り手、受け手、永続のキューのために始める controller は、親のディスパッチャーで動く（`ShardingProducerControllerImpl.scala:252`、`:348-351`、`ShardingConsumerControllerImpl.scala:104-107`）。親は、利用者の actor かエンティティである。エンティティの中の、利用者の consumer は「既定」で動く（`ShardingConsumerControllerImpl.scala:39`）。
- **クラスタ対応のルーター。** 利用者が始める。ルーターの actor は、クラスタのイベントを自分で購読する（`ClusterRouterConfig.scala:548-551`）。動くのは、包んでいるローカルのルーターのディスパッチャーで、名指しが無ければ「既定」である（`:391`、`actor/.../routing/RoundRobin.scala:87`）。プールは、routee をほかのノードで始める（`:425-434`）。routee は、自分の `Props` のディスパッチャーで動く。それが「既定」で、プールが専用のディスパッチャーを使うなら、そこで動く（`:343-349`、`actor/.../routing/RouterConfig.scala:217-224`）。
- **永続の保存先。** 再起動の後にも残す分散データは、`Replicator` の子の 1 つの actor が書く。この actor は `pinned-store` で動く。専用のスレッドを 1 本与えるディスパッチャーである（`Replicator.scala:1338-1345`、`distributed-data/src/main/resources/reference.conf:117-122`）。そのため、待ちの入る書き込みが「内部用」のディスパッチャーをふさぐことは無い。
- **メールボックス。** クラスタの監督者、core daemon、publisher、読み取り用の写しの listener は、上限の無いメールボックスを要求する（`ClusterDaemon.scala:222`、`:290`、`:343`、`ClusterEvent.scala:656`、`ClusterReadView.scala:71`）。
- **クラスタのスケジューラー。** システムのスケジューラーの刻みが `pekko.cluster.scheduler.tick-duration` より長いと、`Cluster` の拡張は専用のスケジューラーを始め、終了のときに閉じる（`Cluster.scala:168-205`、`:498-519`）。初期値は 10 ミリ秒と 33 ミリ秒なので、初期設定ではシステムのスケジューラーを使う（`actor/src/main/resources/reference.conf:948`、`cluster/src/main/resources/reference.conf:277-284`）。このスケジューラーを使うのは、core daemon（`ClusterDaemon.scala:429-451`、`:1319-1320`）、ハートビートの送り手（`ClusterHeartbeat.scala:141-146`、`:227`、`CrossDcClusterHeartbeat.scala:87`、`:184`）、最初の seed node の処理（`SeedNodeProcess.scala:216`）だけである。
- **ほかのタイマーはどれも**システムのスケジューラーを使う。actor のタイマーは、いつもそうである（`actor/.../actor/dungeon/TimerSchedulerImpl.scala:100-104`）。split brain resolver と遠隔の監視者もこれに入る。
- **止まって待つ所。** `Cluster` の拡張は、作られるときに自分の core daemon を待つ（`Cluster.scala:217-230`）。シャーディングの `start` と `startProxy` は、region を待つ（`ClusterSharding.scala:304-313`、`:563`）。これらの待つ上限は `pekko.actor.creation-timeout` である。Pekko Management の join の判定は、自分のノードの接触点が分かるのを待つ。待つのは多くて 1 度、上限は 30 秒である（`mgmt:SelfAwareJoinDecider.scala:55`、`:79-94`、`mgmt:ClusterBootstrap.scala:159`）。これは `BootstrapCoordinator` の中から呼ばれるので（`mgmt:BootstrapCoordinator.scala:433`）、待つ間は「既定」のスレッドを 1 本使う。ふつうの順番では待たない。coordinator は、その接触点が分かった後に初めて仕事を始めるからである（`mgmt:ClusterBootstrap.scala:112-116`）。既定の実行器のスレッドが待つとき、Pekko はそれをプールに知らせ、プールは別のスレッドを始められる（`actor/.../dispatch/ThreadPoolBuilder.scala:224-231`）。fraktor の fork-join の実行器も、#2715 から同じことができる。ただし、kernel からはまだ使えない（4 節）。
- **管理。** 経路とヘルスチェックは、Pekko Management の actor ではない。ヘルスチェックは、「既定」の上の future として走る（`mgmt:HealthChecksImpl.scala:47`、`:204-231`）。シャーディングの検査は、region の答えを「内部用」で扱う（`ClusterShardingHealthCheck.scala:79`、`:101-131`）。Kubernetes のモジュールは、トークンと証明書のファイルを `pekko.actor.default-blocking-io-dispatcher` で読む（`mgmt:KubernetesApiImpl.scala:441-456`、`mgmt:KubernetesApiServiceDiscovery.scala:178-193`）。経路は Pekko HTTP の中で走る。何の上で走るかは、#2694 が書く（6.6 節）。

### 3.2 まず Pekko のとおりに

この順番は、どの段階にも、この設計のどの部分にも当てはまる。D1、D2、D4、D6、D7、D8 と Q1〜Q3 の決定は承認済みで、そのままである。

1. **Pekko のとおりに作る。** 動きだけでなく、実行モデルと作りも含む。システムアクター、状態の持ち主、ディスパッチャー、スケジューラー、プラグイン、時間の上限、非同期の結果の戻り方である。手間がかかることや、変更が大きいことは、違えてよい理由にならない。
2. **JVM か Scala だけにある仕組みに限り、Rust での相当物にする。** 設計には、Pekko の行、それが JVM か Scala に固有である理由、相当物を書く。
3. **それ以外で Pekko のとおりに作れないものは、実装の前に project owner の承認を得る。** 設計で代わりの作りを決めない。Pekko の行、Pekko のとおりに作るために試した方法、それぞれが成り立たない具体的な理由を挙げる。

2 に当たる仕組みで、いま分かっているもの：

| Pekko の仕組み | JVM に固有である理由 | Rust での相当物 |
|---|---|---|
| 設定に書いたクラス名からプラグインを作る：ダウン判定の provider（`DowningProvider.scala:32-40`）、join の検査（`JoinConfigCompatChecker.scala:150-157`）、リース（`coordination/.../scaladsl/LeaseProvider.scala:104-117`）、discovery の方式（`Discovery.scala:77-91`）、永続の保存先（`Replicator.scala:1342`）、記憶するエンティティの独自の保存先（`CustomStateStoreModeProvider.scala:41-46`）、クラスタの typed の receptionist（`internal/receptionist/ReceptionistImpl.scala:31-42`）、スケジューラー（`Cluster.scala:183-187`）、障害検知（`Cluster.scala:129-144`、`remote/.../FailureDetectorRegistry.scala:78-90`）、DNS の provider（`actor/.../io/Dns.scala:103`、`:152`）、Pekko Management の join の判定（`mgmt:ClusterBootstrap.scala:167-179`）、経路の提供元（`mgmt:PekkoManagement.scala:249-282`）、ヘルスチェック（`mgmt:HealthChecksImpl.scala:109-130`） | リフレクションである。Rust は、実行時に名前から型を見つけられない | プラグインも、その設定のキーも残す。プログラムが実装を名前で登録し、キーがそれを選ぶ。Pekko がクラスを読み込めずに失敗する所では、知らない名前をエラーにする |
| JMX（`Cluster.scala:236-241`、`ClusterJmx.scala:148-150`） | JMX は JVM の管理の口である | MBean は作らない。MBean の属性と操作と、fraktor がそれぞれをどこで出すかは、9.7 節に挙げる |
| `ForkJoinPool.managedBlock`。プールのスレッドが待っていることを、プールに知らせる（`actor/.../dispatch/ThreadPoolBuilder.scala:224-231`） | Java の標準のクラスライブラリの一部である。Rust の標準ライブラリに、このようなプールは無い | `blocking()` が、スレッドが待つことを fraktor の実行器に知らせ、実行器は別のスレッドを始められる（4 節） |
| `javax.net.ssl` による TLS（`mgmt:PemManagersProvider.scala:30`、`:165-202`）と、`java.security` の鍵の型（`pki/.../DERPrivateKeyLoader.scala:47`） | どちらも Java の標準のクラスライブラリの一部である。Rust の標準ライブラリには、どちらも無い | #2694 と同じく、同じ設定の裏で `rustls` を使う。`fraktor-pki` が PEM のデータと鍵を読み、`fraktor-cluster-management-pki` がそこから TLS の設定を作る（ライセンスは 9 節） |

## 4. いまある層への影響

クラスタには、actor の層を含めて、いまある層の変更が要る。次のつなぎ目は、`main` にあるか、まだ無い。

| つなぎ目 | `main` での状態 | 作業 |
|---|---|---|
| `CoordinatedShutdown` の段階 | ある | 無し |
| 拡張、障害検知の登録簿、直列化 | ある | 無し |
| ディスパッチャーとシステムアクター | ある。「内部用」、「既定」、ブロッキング I/O 用のディスパッチャー（`crates/actor/kernel/src/kernel/dispatch/dispatchers.rs:51-59`）、actor ごとにスレッドを持つディスパッチャー、`system_actor_of`（`crates/actor/kernel/src/kernel/actor/actor_system/guardians.rs:118`） | 無し |
| 2 つ目のスケジューラー（3.1 節） | スケジューラーは自分の刻みの速さを答える（`crates/actor/kernel/src/kernel/actor/scheduler/scheduler_trait.rs:129`）。しかし、そのスレッドを始められるのは、システムの開始の処理だけである（`crates/actor/kernel/src/kernel/actor/scheduler/light_array_revolver_scheduler.rs:762`） | C5（9 節）：`Cluster` の拡張が、専用のものを始めて閉じられるようにする。まだ Issue が無い |
| 待っているプールのスレッド（3.1 節） | std には #2715 からある。`blocking()` が fork-join の実行器に知らせ、実行器は別のスレッドを始められる（`5c40a3f9aa` の `crates/actor/adaptor-std/src/thread_pool/managed_blocking.rs:41`）。kernel は adaptor を呼べない。使えるのは `ExecutionHost` の合図だけで、その待ちには期限が無く、プールにも知らせない | C5 の前：9.8 節の 6。まだ Issue が無い |
| actor が自分に送る、future の結果 | #2684 からある。future は、呼んだ側が指定したディスパッチャーで poll する。ふつうは、その actor のディスパッチャーである（`5c40a3f9aa` の `crates/actor/kernel/src/kernel/pattern/pipe.rs`）。core daemon は自分のディスパッチャーを使う（`ClusterDaemon.scala:426`、`:814`）。split brain resolver は「既定」で動くが、ここでは「内部用」を指定する（`sbr/SplitBrainResolver.scala:379-388`、`:640-644`） | 無し |
| provider の選択 | `ProviderSelection` は、製品のコードがどこも読まない値である（`crates/actor/kernel/src/kernel/actor/provider_selection.rs:53`） | #453 の Sub-issue の #2500：actor の作り方を差し替えられるようにする |
| TCP と TLS の上の Artery | stream の一部はある。しかし、バンドルは transport を始めない。handshake、encoder と decoder、システムメッセージの配送、control junction は、まだ stream の段になっていない。2 つのノードは通信できない | #2802。その後に #2804 |
| remote のシリアライザ | ほとんどがある | 残りは #2803 と #445 |
| 配置の scope | `Scope` は開いた trait（`crates/actor/kernel/src/kernel/actor/deploy/scope.rs`）で、`RemoteScope` の manifest は `RS`（`crates/remote/kernel/src/kernel/remote_deployer/remote_scope.rs`）。これに従って動く provider はまだない | #445 の Sub-issue の #2501：完了。#455：それに従って動く |
| typed の receptionist | typed のシステムは、`ReceptionistSetup` で差し替えない限り、ローカルのものを始める（`Receptionist::create`） | #2502：`ReceptionistSetup`。Pekko が試験用と書いている差し替えである。provider に応じて `ClusterReceptionist` を選ぶこと（`internal/receptionist/ReceptionistImpl.scala:27-51`）と、receptionist のメッセージを使えるようにすることは、T3（9 節）で行う |
| `AddressTerminated` | actor の kernel は、遠隔のアクターを監視する者を購読させ、アドレスが公開されると監視を終わらせる（`ActorSystem::publish_address_terminated`）。公開する者がまだいない | #2804：公開する遠隔の監視役 |
| 遠隔の監視者 | 判定と配り分けはあるが（`crates/remote/kernel/src/kernel/remote_watcher/remote_death_watch.rs:142-196`）、それを動かす actor が無い | #2804。Draft の #3267 が、この actor を足す |
| 隔離のイベント | `ThisActorSystemQuarantinedEvent` は、戻り値かクロージャへの引数として渡るだけで（`crates/remote/kernel/src/kernel/quarantine/inbound_quarantined_handler.rs:51-70`）、event stream には誰も出さない。このシステムが相手を隔離したときの、Pekko の `QuarantinedEvent` は無い | #453 が 1 つ目のイベントを出す（[コメント](https://github.com/fraktor-io/fraktor-rs/issues/453#issuecomment-7978025006)）。2 つ目も #453 が出す（[コメント](https://github.com/fraktor-io/fraktor-rs/issues/453#issuecomment-7985566060)）。split brain resolver が 1 つ目を、cluster daemon が 2 つ目を購読する |
| 遠隔のノードの識別 | `UniqueAddress` の uid は `u64` で、順序が無い（`crates/remote/kernel/src/kernel/control/unique_address.rs:28-31`） | クラスタはこの型を使い、順序を足す（6.1 節） |
| 複数ノードの試験 | 土台がまだ無い | #459 |

## 5. coordinator の配置

エンティティの型ごとに、`ShardCoordinator` が 1 つある。これはクラスタシングルトンで、シャードをどこに置くかを決める。region がシャードの居場所を知った後は、メッセージは coordinator を通らない（`cluster-sharding-concepts.md:16-20`）。

既定では、シャードを置けるノードのうち最古のもので動く。そのため、アプリケーションのローリングアップデートで coordinator も動く。

- 古いノードから順に入れ替えると、何度も動くことがある。最古のノードを最後に入れ替えれば、1 度で済む（`rolling-updates.md:78-86`）。
- 動くたびに、coordinator の無い短い時間ができる（`ClusterSingletonManager.scala:469-472`）。居場所の分かっているシャードは動き続ける。ほかのシャードへのメッセージは、region の上限のあるバッファで待つ。
- coordinator のノードが落ちると、そのノードがクラスタから除かれた後に、初めて新しいものが始まる（`cluster-sharding-concepts.md:95-99`）。

### 5.1 専用のノードに置く coordinator

最初のシャーディングのリリースに、Pekko の coordinator 専用の role を、選択肢として入れる。既定では使わない。使うと、既定の配置には無い危険が加わる。**専用のノードがすべて同時に止まると、1 つのシャードが 2 か所で動くことがある**（下の限界を参照）。

この選択肢を使うと、coordinator が動くのは、coordinator の role を持つノードが入れ替わるか失われたときだけになる。シャードだけを置くノードの入れ替えでは動かない。

次は Pekko の設定のキーである。fraktor は名前と初期値を変えず、根元だけを `pekko` から `fraktor` に変える（[config-hocon-architecture.ja.md](config-hocon-architecture.ja.md) の 8 節）。

```hocon
pekko.cluster.sharding {
  role = "shard"
  coordinator-singleton-role-override = off
  coordinator-singleton.role = "coordinator"
}
```

既定は Pekko と同じく `coordinator-singleton-role-override = on` で、coordinator にシャードの role を与える（`cluster-sharding/src/main/resources/reference.conf:364-376`）。`off` のとき、Pekko v2.0.0 は次のように動く。

| 問い | コードにある答え | そこから言えること |
|---|---|---|
| どのノードが何を置くか | シャードには `role` が、coordinator には `coordinator-singleton.role` が要る。空の role はどのノードにも合う（`ClusterShardingSettings.scala:928-940`） | 両方の role を設定する必要がある。`role` が空だと、専用のノードもシャードを置く |
| 専用のノードでもシャーディングを始める必要があるか | ある。エンティティの型ごとに要る。coordinator の role だけを持つノードでは、classic の `start` が coordinator のシングルトンと proxy を始める。どちらの role も無ければ proxy だけを始める（`ClusterSharding.scala:321-332`、`:796-840`）。`startProxy` だけでは coordinator は始まらない（`:550-569`） | 専用のノードも、アプリケーションのシャーディングの登録を動かす。新しいエンティティの型や、変えた割り当ての戦略は、そこにも配る必要がある |
| region はどうやって coordinator を見つけるか | coordinator の role を持つメンバーを古い順に見て、`Up` のうち最古のものと、それより古く `Up` でないすべてのメンバーの、coordinator のパスに登録を送る。答えが来るまで繰り返す（`ShardRegion.scala:723-763`） | 別の探索の仕組みは要らない。`startProxy` で始めた proxy は role を設定から読む（`ClusterSharding.scala:561`）。そのため role は設定に書き、すべてのノードで同じにする |
| coordinator の状態をどのノードが複製するか | coordinator の role を持つノードだけ（`ClusterSharding.scala:810`、`:739-764`）。`reference.conf:397-398` のコメントはシャードの role だと書いているが、それは両方の role が等しいときだけ正しい | 下の限界を参照 |
| 分散データに記憶するエンティティを、どのノードが複製するか | 2 つの role が違うときは、データセンターのすべてのノード（`ClusterSharding.scala:781-785`） | シャードのノードは引き続き持つ。どちらの role も無いノードも複製先に数えられるが、`start` はそこに replicator を作らないので、答えられない。そうしたノードと、記憶するエンティティの組み合わせは、試験が要る |

文書に書く限界：

- **専用のノードは 2 つ以上にし、すべてを同時に止めない。** 分散データにある coordinator の状態は、これらのノードのメモリにしか無い（`cluster-sharding.md:590-592`）。シャードのノードが動いたまま専用のノードがすべて同時に止まると、次の coordinator は空の状態で始まる（`ShardCoordinator.scala:1656-1659`）。region は登録のときに、動いているシャードを報告しない（`:780-797`）。coordinator が知らないシャードは、改めて割り当てられる（`:819-828`、`:1112-1126`）。すると、まだ動いているシャードが 2 つ目の region でも始まり、7 節の保証が破れることがある。1 つ目の region が失敗するのは、後で新しい居場所を知らされたときだけなので（`ShardRegion.scala:1044-1052`）、重複は気づかれないまま残りうる。既定の配置ではシャードのノードが状態を持つので、状態が失われるのは、それらもすべて止まったときだけである。
- **専用のノードは 1 つずつ入れ替える。** replicator は、自分のノードが抜けるときにデータを引き渡さない。そのノードに exiting の印を付けるだけである（`Replicator.scala:2464-2466`）。専用のノードを続けざまにすべて入れ替えると状態が失われるかどうかは、試験が要る。ノードをいくつにするかは、次の点との兼ね合いになる。
- **既定の設定では、小さな集まりは全ノードを必要とする。** 読み書きは、過半数にそれぞれ 5 と 3 を足した数で、少なくとも 5 のノードを求める（`reference.conf:385-405`、`Replicator.scala:2622-2625`）。そのため、8 ノードまでの集まりでは書き込みのたびに、12 ノードまでの集まりでは読み取りのたびに、すべての複製が要る。専用のノードが 1 つ落ちると、クラスタから除かれるまで、新しいシャードの配置が待たされることがある。小さなクラスタの既定の配置でも同じである。専用のノードを使うと、クラスタが大きくなっても集まりは小さいままである。ノードの数やほかの値を勧める前に、影響を測る必要がある。
- **role は、ローリングアップデートでは変えられない。** 各 replicator の名前に role が入っているので、分散データを使っていると、変えるにはクラスタ全体の再起動が要る（`cluster-sharding.md:598-602`、`rolling-updates.md:123-126`）。この設定に最初のリリースから対応する、いちばんの理由である。
- **待ちがすべて無くなるわけではない。** 入れ替えるノードのシャードは、やはり引き渡しが要る。専用のノードもクラスタのメンバーなので、ダウン判定で数に入る。

これらの限界は、コードを読んだ結果である。実行はしていない。

**typed の API。** Pekko v2.0.0 では、シャードの role を持たないノードで typed の `init` を呼ぶと、classic の `startProxy` を呼ぶ（`cluster-sharding-typed/.../internal/ClusterShardingImpl.scala:196-241`）。これは coordinator を始めない。コードを読んだ結果で、実行はしておらず、これを確かめる typed の Spec も無い。fraktor も同じにする。シャードの role を持たないノードでは、typed の `init` は coordinator を始めない。文書には、必要な手順として次を書く。

1. シャードのノードで、エンティティの型ごとに typed の `init` を呼ぶ。
2. 専用のノードで、エンティティの型ごとに classic の `start` を呼ぶ。名前はその `EntityTypeKey` のもの、role は同じものを渡す。ここで typed の `init` だけを呼ぶと、そのエンティティの型には coordinator が無いままになる。
3. 割り当ての戦略は、専用のノードの classic の `start` に渡す。coordinator は自分が始まったときの戦略を使うので、シャードのノードの typed の `init` にだけ渡しても効かない。6.4 節の `app-version` の決まりが働くのは、この戦略がその決まりを持つものであるときだけである。

### 5.2 検討して選ばなかったもの

- **クラスタの外に置く coordinator。** Pekko にこの形は無い。どのノードが生きているかを 2 つの仕組みが判断することになり、食い違いうる。
- **シャードの範囲ごとに 1 つの coordinator。** Pekko にこの形は無い。動く回数の合計は変わらず、範囲をまたいで負荷をならすのは難しくなる。専用のノードを使っても待ちが問題だと測定で分かったら、改めて考える。

## 6. 中心になる型

次の下書きは、持ち主と形を示すものである。最終のシグネチャではない。

### 6.1 クラスタの domain

`Address` は actor の domain に、`UniqueAddress` は remote の kernel にある。そのため、依存の無い domain の crate はこれらの名前を書けない。アドレスのハッシュで代えてもならない。Pekko はメンバーをアドレス、uid の順に並べる。この順がリーダーを決める。年齢が同じときは、アドレスだけで順を決める。関数は、順序を持つノードのキーについてジェネリックにし、kernel が本物のアドレスを渡す。

```rust
/// The nine states of Pekko v2.0.0 (`cluster/Member.scala:243-251`).
/// No `Ord`: transitions are not linear, and the merge priority is not declaration order.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum MemberStatus {
  Joining, WeaklyUp, Up, Leaving, Exiting, Down, Removed, PreparingForShutdown, ReadyForShutdown,
}

impl MemberStatus {
  /// `Member.scala:301-311`.
  pub fn can_become(self, next: Self) -> bool;
}

/// `N` is the node key. It is ordered by address, then uid, as in Pekko (`Member.scala:352-356`).
/// The key also gives the address order without the uid, which `is_older_than` needs.
pub struct Member<N> {
  node: N,
  status: MemberStatus,
  up_number: Option<UpNumber>, // Pekko uses `Int.MaxValue` for "not up yet" (`Member.scala:121`).
  roles: Roles,                // Includes the data center role.
  app_version: AppVersion,
}

impl<N: NodeKey> Member<N> { // `NodeKey: Ord + Clone`, plus the address order.
  /// `Member.scala:83-91`. A node that is not up yet is younger than every node that is.
  /// Members of different data centers cannot be compared.
  pub fn is_older_than(&self, other: &Self) -> Result<bool, DifferentDataCenters>;
  /// `Member.scala:205-225`.
  pub fn highest_priority(a: Self, b: Self) -> Self;
}

/// `MembershipState.scala:179-195`. The node itself counts as reachable.
pub fn leader_of<N: NodeKey>(members: &Members<N>, reachability: &Reachability<N>, self_node: &N, dc: &DataCenter) -> Option<N>;
```

Pekko のメンバーの順序は、host と port だけを比べ、protocol とシステム名は等しいと見なす（`Member.scala:132-138`）。fraktor の `Address` の順序は、protocol、システム名、host、port を比べる（`crates/actor/kernel-domain/src/actor/address.rs:134-147`）。kernel のキーは Pekko の順序を自分で定義し、derive で得てはならない。

`uid` は、fraktor の remote の層では `u64`、Pekko では符号付きの `Long` である。remote の層の型は変えない。クラスタのノードのキーは、uid を符号付き 64 ビットの値として比べる。これで順序は Pekko と同じになり（`Member.scala:352-356`）、移植する `MemberOrderingSpec.scala:93-101` は変えずに通る。同じ順序が、2 つのタイムスタンプが等しいときに `LWWRegister` がどちらの値を残すかも決める（`ddata/LWWRegister.scala:174-178`）。

**値の変え方。** Pekko の `Gossip`、`Reachability`、`VectorClock`、CRDT は不変である。操作は新しい値を返し、何も変わらなければ同じ値を返す。fraktor では、ワークスペースのほかの部分と同じく、操作は `&mut self` を取り、その場で値を変える（#3162）。外から見えることは変えない。配ったり送ったりしたゴシップは独立した値で、後の変更の影響を受けない。Pekko が同じインスタンスを返す操作は、「変わらなかった」と答える。core daemon は、それで配るかどうかを決めるからである。マージの Lean の法則は値についての命題なので、この選択に左右されない。

**名前。** role、データセンター、エンティティの id、シャードの id は、ほぼすべてのメッセージで複製される。ほかの層と同じく、これらは `Arc<str>` にし、シリアライザの manifest は借用にする（`Cow<'static, str>`）（#3172）。`alloc` を使わない domain の crate では、型引数を通して扱う。

### 6.2 ほかのモジュールが読むクラスタの状態

トポロジーのスナップショットの型（`ClusterTopologySnapshot`）も、そのハッシュ（`topology_hash`）も置かない。モジュールは、Pekko と同じく `CurrentClusterState` と `ClusterDomainEvent` を読む。`u64` のハッシュが 2 つ等しくても、メンバーの集合が等しい証明にはならない。ハッシュに、一意であることの保証は負わせられない。

### 6.3 split brain resolver

Pekko の判断は 8 つである（`cluster/sbr/DowningStrategy.scala:35-64`）。

```rust
pub enum DowningDecision {
  DownReachable,
  DownUnreachable,
  DownAll,
  DownIndirectlyConnected,
  ReverseDownIndirectlyConnected,
  DownSelfQuarantinedByRemote,
  AcquireLeaseAndDownUnreachable { acquire_delay: Duration },
  AcquireLeaseAndDownIndirectlyConnected { acquire_delay: Duration },
}
```

- 待つことは判断ではない。resolver は、安定を待つ期限が過ぎるまで待ってから（`SplitBrainResolver.scala:192-198`、`:308-330`）、戦略に尋ねる。
- 戦略には、状態と role を持つメンバー、到達可能性の個々の記録、いまのゴシップを見たノードが要る（`DowningStrategy.scala:83`、`:230-263`）。到達できないノードの集合だけでは、間接的につながっているノードを見つけられない。
- リースを使う戦略には、`fraktor-coordination` の `Lease` が要る。

### 6.4 シャーディング

名前と引数は Pekko に従う。戦略は、利用者が作って `start` に渡すオブジェクトで、fraktor では `Arc<dyn ShardAllocationStrategy>` として渡す。割り当てと再配置は非同期である（`ShardCoordinator.scala:142-172`）。

```rust
pub trait ShardAllocationStrategy: Send + Sync + 'static {
  /// Called before any other call, each time a coordinator starts (`ShardCoordinator.scala:756-765`).
  fn start(&self, _system: &WeakActorSystem) {}
  /// `ShardCoordinator.scala:155-158`.
  fn allocate_shard(&self, requester: &ActorRef, shard: &ShardId, current: &ShardAllocations) -> StrategyFuture<ActorRef>;
  /// `ShardCoordinator.scala:169-171`.
  fn rebalance(&self, current: &ShardAllocations, in_progress: &BTreeSet<ShardId>) -> StrategyFuture<BTreeSet<ShardId>>;
}

/// Borrows nothing from the strategy or the arguments, like a Scala `Future`.
pub type StrategyFuture<T> = Pin<Box<dyn Future<Output = Result<T, AllocationError>> + Send>>;
```

**`start` は同じ trait に置く。** Pekko には、このための trait が別に 2 つある。公開の `StartableAllocationStrategy` と、内部の `ActorSystemDependentAllocationStrategy` である（`ShardCoordinator.scala:180-206`）。coordinator は、オブジェクトがどちらを持つかを実行時に調べる。Rust の trait object は、実行時に別の trait へ変換できない。そこで trait を 1 つにし、何もしない `start` を既定で持たせる。渡すのは `WeakActorSystem` で、actor が持てるハンドルである（`crates/actor/kernel/src/kernel/actor/actor_context.rs:203`）。

**結果。** coordinator は、自分のメッセージの処理の中から戦略を呼ぶ（`ShardCoordinator.scala:824-849`、`:865-885`）。

- もう出ていて、失敗でない結果は、その場で使う。
- それ以外の結果は、メッセージとして coordinator に戻る。割り当ての失敗はログに残し、後の要求でやり直す。再配置の失敗は空の集合として扱い、ログには残さない。
- 前の結果が出る前に次の呼び出しが来ることがあるので、future は何も借りない。least-shard の戦略は、region のメンバーがまだ見えないとき、50 ミリ秒後に future の中から自分をもう一度呼ぶ（`internal/AbstractLeastShardAllocationStrategy.scala:69-73`）。そのために要るのは、システムとクラスタのハンドルだけなので（`:53-54`）、future はその写しを持つ。
- Rust の future は、poll されて初めて進む。Pekko が `Future.value` を見る所で、coordinator はその場で 1 度 poll する。まだなら、coordinator は future を自分のディスパッチャーに投入する。Pekko がこれらのコールバックを走らせる所である（`:745`）。future はそこで poll され、結果はメッセージとして coordinator に届く。起こす側は、future を同じディスパッチャーにもう一度投入するだけで、自分では poll しない。poll に要るロックを、起こす側が持っていることがあるからである。`pipe_to_self` も同じ形になる。各 future を、頼んだ actor のディスパッチャーに直接投入することを、オーナーが 2026-12-24 に決めた（#2684）。

**戦略を持つもの。** Pekko と同じく、coordinator の `Props` と coordinator が、戦略を参照で共有する（`ShardCoordinator.scala:83-90`）。

- 同じノードでもう一度始まった coordinator は、restart の後でも停止の後でも、同じオブジェクトをその状態ごと使う。coordinator は、始まるたびに戦略の `start` を呼ぶ。
- 同じオブジェクトを、2 つ以上の `start` に渡せる。それに意味があるかは戦略による。consistent hashing の戦略は、エンティティの型ごとに別のオブジェクトを作る（`ConsistentHashingShardAllocationStrategy.scala:52-53`）。

**戦略の状態。** Pekko の trait は、同時に呼ばれることについて何も述べない（`ShardCoordinator.scala:142-172`）。状態は戦略が自分で持つ。consistent hashing の戦略は、クラスタとハッシュの輪をふつうのフィールドに持ち（`ConsistentHashingShardAllocationStrategy.scala:63-68`、`:153-161`）、least-shard の戦略は、ハンドルを `@volatile` のフィールドに持つ（`internal/AbstractLeastShardAllocationStrategy.scala:53-54`）。Rust では、`Props` が共有するオブジェクトは `Send + Sync` でなければならず（`crates/actor/kernel/src/kernel/actor/props.rs:45`）、メソッドは `&self` を取る。そのため、状態を持つ戦略は、自分の中でそれを守る。

- fraktor が用意する戦略は、port のロックを使う。stream の kernel と同じである（`crates/stream/kernel/src/kernel/sync/lock_cell.rs:29-32`, `:49-51`）。
- ロックを持つのは、自分の計算の間だけである。`await` をまたぐ間、ログを書く間、利用者のコードを呼ぶ間は持たない。
- coordinator が 1 つなら、ロックは競合しない。coordinator は、メッセージを 1 つずつ処理する中で戦略を呼ぶからである。

細部は、M2 の設計で決める。

typed の API は `cluster-sharding-typed/.../scaladsl/ClusterSharding.scala` に従う。`init`（`:189`）と `entity_ref_for`（`:204`、`:219`）である。

**ローリングアップデート。** 最初のシャーディングのリリースに、次の 4 つを、5 節の coordinator の配置とともに入れる。後から足すことにはしない。

- **`app-version` による配置。** これは coordinator ではなく、割り当ての戦略の仕事である。`ClusterShardAllocationMixin` を使うのは、least-shard の戦略と consistent hashing の戦略だけである（`internal/AbstractLeastShardAllocationStrategy.scala:51`、`ConsistentHashingShardAllocationStrategy.scala:60`）。least-shard の戦略は、次の比べ方で最小になる region に新しいシャードを置く（`internal/ClusterShardAllocationMixin.scala:46-62`）。2 つのメンバーの状態が違えば、`Leaving`、`Exiting`、`Down` のどれでもない方を、そうである方より先にし、ほかは比べない。状態が同じなら、`app-version` の高い方を先にする。版も同じなら、シャードの少ない region を先にする。consistent hashing の戦略はハッシュで置く（`ConsistentHashingShardAllocationStrategy.scala:83-95`）。external の戦略と、利用者が書いた戦略には、この決まりも次の決まりも働かない。`app-version` は `Member` の一部なので、段階 1 ですでに運ぶ。既定は `0.0.0` で、リリースのたびに上げなければ、この機能は何もしない。
- **アップデート中は再配置しない。** 同じ戦略は、region が違う版で動いている間と、同じデータセンターのメンバーが到達できないか joining の間、再配置を止める（`internal/ClusterShardAllocationMixin.scala:77-97`）。
- **穏やかな離脱と引き渡し。** `CoordinatedShutdown` は、まず region のシャードを引き渡し、次にクラスタを抜け、その後でシングルトンを引き継ぐ（`ShardRegion.scala:670-680`、`ShardCoordinator.scala:930-948`、`actor/src/main/resources/reference.conf:1402-1422`）。そのため、シャードを置き直すとき、coordinator はふつうまだ居る。これらの段階は、actor の kernel にすでにある。
- **準備ができたことの確認。** Pekko の本体に `ClusterShardingHealthCheck` がある（`ClusterShardingHealthCheck.scala:64-134`、`cluster-sharding/src/main/resources/reference.conf:447-469`）。挙げたエンティティの型が coordinator に登録されると通り、その後はいつも通る。`disabled-after`（10 秒）が過ぎたときも通る。新しいエンティティの型がアップデートを妨げないようにするためである。Pekko はローリングアップデートでこれを勧めている（`rolling-updates.md:69-71`）。この検査はシャーディングの移植の一部とする。HTTP で出すのは管理の側である（6.6 節）。

記憶するエンティティは `RememberEntitiesProvider` を通す（`cluster-sharding/.../internal/RememberEntitiesStore.scala:28-45`）。Pekko にこの継ぎ目がすでにあるので、新しい `StateStorePort` はここに描かない。

### 6.5 discovery

`fraktor-discovery` はクラスタから独立している。`lookup` は `Lookup`（サービス名、ポート名、プロトコル）と時間の上限を取り、非同期である（`discovery/ServiceDiscovery.scala:147`、`:305`）。DNS の方式は、システムの resolver が `async-dns` なら `IO(Dns)` を使う。そうでなければ、これが初期設定だが、自分専用の非同期の resolver を、システムアクター `SD-DNS` として始める（`DnsServiceDiscovery.scala:88-96`、`actor/.../io/Dns.scala:96-117`）。DNS は #64 と [io-dns-port-plan.ja.md](io-dns-port-plan.ja.md) で計画している。

Kubernetes の方式は Pekko Management から来る。ラベルに合う Pod を Kubernetes の API に尋ねる。既定のラベルは `app=<service name>` である（`mgmt:discovery-kubernetes-api/reference.conf:41`）。`Running` で、削除中でない Pod を返し、準備ができているかは見ない（`mgmt:KubernetesApiServiceDiscovery.scala:70-81`）。ノードはクラスタに入って初めて準備ができるので、ブートストラップにはこの動きが要る。既定では、lookup のたびに Pod の一覧を取る。watch の方式も選べる（`mgmt:discovery-kubernetes-api/reference.conf:55-64`）。

### 6.6 管理

次の点は Pekko Management v2.0.0 のコードによる。fraktor は Pekko Management に従う。従えない所には 3.2 節が当てはまり、実装の前に、その違いについて project owner の承認を得る。

**ブートストラップ。** 各ノードは `ServiceDiscovery` で接触点を探し、それぞれに、知っているクラスタのメンバーを HTTP で尋ねる（`GET /bootstrap/seed-nodes`、`mgmt:HttpClusterBootstrapRoutes.scala:40-64`）。そして次のように決める（`mgmt:LowestAddressJoinDecider.scala:40-115`）。

1. どれかの接触点がメンバーを報告したら、そこに入る。ほかは何も確かめない。
2. そうでなければ、十分な数の接触点が答え（`required-contact-point-nr`、既定は 2）、一覧が `stable-margin`（5 秒）の間変わらず、すべての接触点が答える（`contact-with-all-contact-points`、既定で有効）まで、問い合わせを続ける。
3. その後、アドレスが最小の接触点が自分で、`new-cluster-enabled` が有効なら、新しいクラスタを作る。ほかのノードは、それが見えるまで問い合わせを続ける。

- `contact-with-all-contact-points = false` にすると、最小のアドレスは、答えた接触点の中からだけ選ばれる（`:159-163`）。2 つのノードがそれぞれ自分を最小と見て、クラスタを 2 つ作ることがある。
- `new-cluster-enabled` は既定で有効である。Pekko Management は、最初の起動の後に無効にすることを勧めている。ネットワークの分断中の再起動で、2 つ目のクラスタができないようにするためである（`mgmt:management-cluster-bootstrap/reference.conf:16-23`）。
- seed node が設定されていると、ブートストラップは動かない（`mgmt:ClusterBootstrap.scala:100-107`）。
- ノードは、答えた接触点ならどれからでも seed node を受け取り、クラスタに join を指示したらブートストラップは止まる（`mgmt:BootstrapCoordinator.scala:283-308`）。Pekko のシステムと fraktor のシステムがサービス名を共有すると、ノードが相手のシステムに入ろうとしたまま進めなくなることがある。そのため文書には、discovery のサービス名を別にするよう書く。

**ヘルスチェック。** エンドポイントは `/startup`、`/ready`、`/alive` の 3 つである（`mgmt:management/reference.conf:80-88`）。それぞれが検査を並行に走らせ、200 を返す。1 つでも失敗するか時間がかかりすぎると、500 を返す（`mgmt:HealthCheckRoutes.scala:41-66`）。

- クラスタは、準備の検査を 1 つ足す。このノードが `Up` か `WeaklyUp` であることである（`mgmt:management-cluster-http/reference.conf:18-36`）。6.4 節のシャーディングの検査が 2 つ目になる。Pekko の本体は、それをすでに Pekko Management 向けに登録している（`cluster-sharding/src/main/resources/reference.conf:473-476`）。
- 1 つの検査の上限は 1 秒である。シャーディングの検査は、答えを 5 秒待つことがある（`cluster-sharding/src/main/resources/reference.conf:455-457`）。既定では、短い方の上限で決まる。

**HTTP のエンドポイント。** 1 つのサーバーがすべての経路を出す。既定のポートは 7626 である。既定では、読むだけの経路が有効である（`route-providers-read-only`、`mgmt:management/reference.conf:72`）。ノードを join、leave、down させる経路は、これを無効にしたときだけある（`mgmt:ClusterHttpManagementRouteProvider.scala:47-52`）。既定では認証が無く、ログに警告が出るだけである（`mgmt:PekkoManagement.scala:197-203`）。Pekko Management は、サーバーもクライアントも Pekko HTTP の上で動かす（`mgmt:PekkoManagement.scala:164-172`、`mgmt:HttpContactPointBootstrap.scala:172`）。fraktor も同じ作りにし、Pekko HTTP を移植する #2694 の crate を使う（D7）。管理の crate と `fraktor-discovery-adaptor-kubernetes` は、HTTP のコードを自分では持たず、ほかの HTTP のライブラリも使わない。要るのは #2694 の段階 1〜3 である。モデルと通信の形式、サーバーとクライアント、最初の経路と接続のプールが、そこに入る。

**Kubernetes から取る `app-version`。** ノードは自分の Pod を読み、それを持つ ReplicaSet を見つけ、その `deployment.kubernetes.io/revision` の annotation を取る（`mgmt:KubernetesApiImpl.scala:338-372`）。クラスタは、入る前にこの値を待つ（`mgmt:AppVersionRevision.scala:58-59`、`ClusterDaemon.scala:792-817`）。

- 値を読めないと、ノードはクラスタに入らない（`ClusterDaemon.scala:801-803`）。
- StatefulSet の Pod のように、持ち主の ReplicaSet が無い Pod には、この値が無い（`mgmt:KubernetesApiImpl.scala:342-347`）。

**Pod の削除コスト。** Kubernetes は ReplicaSet を減らすとき、コストの低い Pod から除く。各ノードは、自分の Pod のコストを書く。クラスタの最古のメンバーは 10000、次からは 100 ずつ下げ、古い方から 3 つを越えると 0 である（`mgmt:CostStrategy.scala:34-44`、`mgmt:PodDeletionCostAnnotator.scala:144-178`、`mgmt:rolling-update-kubernetes/reference.conf:42-50`）。これで、既定でシングルトンを動かす最古のノードは、後の方で除かれる。

- 年齢は、role ごとではなく、すべてのメンバーで数える。coordinator の専用のノード（5.1 節）がコストを得るのは、クラスタ全体で古い方から 3 つに入るときだけである。
- データセンターの違うメンバーは年齢を比べられず（`Member.scala:83-87`）、この actor はそれを除かない。データセンターが複数あるときの動きは、試験が要る。

## 7. シャーディングが保証すること

各シャードの居場所は 1 つの coordinator が決めるので、エンティティはふつう 1 か所で動く。次の限界は、移植したシャーディングの文書に書く。

- **クラスタが 2 つなら、エンティティも 2 つ。** 分断の後のダウン判定でクラスタが 2 つに分かれると、それぞれの側が自分のエンティティを始める（`cluster-sharding.md:49-51`）。
- **失われたノード。** そのシャードは、ノードがクラスタから除かれ、設定した猶予が過ぎた後に、ほかで始まる。猶予（`down-removal-margin`）が効くのは、それが 0 でなく、終了が `AddressTerminated` によるもので、region がまだ生きていたときだけである（`ShardCoordinator.scala:1131-1138`）。分断で負けた側が本当に止まる場合にだけ、守りになる。
- **失われた coordinator の状態。** coordinator の専用のノードを使うとき、すべてを同時に止めると、シャードが動いたままその対応表が失われる（5.1 節）。すると、シャードがそのエンティティとともに 2 つ目の region で始まることがある。
- **「一度に 1 つ」は「ちょうど 1 回」ではない。** やり直した要求は 2 度動くことがある。

## 8. 検証の計画

Lean の命題は、名前の付いた Quint の不変条件から作る。どのスライスも、モデル、再生、証明を、同じ pull request に入れる。

- **モデルは 2 種類。** 表には対象ごとに 1 つの名前を書く。名前は仮のものである。`x.qnt` という名前は、その動きを持つ crate の、多くて 2 つのファイルを指す。1 つは公開の契約 `specs/interface/x_contract.qnt` で、Pekko の Spec だけから書く。もう 1 つは内部の手順の `specs/impl/x_impl.qnt` か `specs/boundary/x_boundary.qnt` で、その契約に結び付ける（[Spec の種類](spec-kind.ja.md)）。最初から分けて書き、`spec-version: 0.2.0` を使う。
- **再生。** 新しい再生は、`"mode": "quint-connect"` でだけ登録する。本物の経路で動かし、どこで食い違うかを名指しする負の対照を付ける。

| 対象 | 主張 | 場所 | Quint のモデル |
|---|---|---|---|
| ベクタークロック | マージが可換、結合的、冪等である | Lean | `gossip.qnt` |
| メンバーの状態 | `can_become` が、`Member.scala:301-311` から写したモデルの遷移の表と等しい。`highest_priority` の法則 | Lean。遷移は一直線ではないので、「単調」とは言わない | `membership.qnt` |
| 到達可能性 | 記録のマージの法則 | Lean | `reachability.qnt` |
| 到達可能性とゴシップの広がり | ネットワークが安定し、メッセージが届くなら、すべてのノードの見方がそろう | Quint だけ。この条件の下で | `gossip.qnt` |
| リーダー | `leader_of` は、指定したデータセンターのメンバーで、`Down` でなく、到達できるか自分自身であるものを返す。リーダーになれる状態を優先する（`MembershipState.scala:179-195`） | Lean。見方の違う 2 つのノードは、別のリーダーを見ることがある | `membership.qnt` |
| 年齢の順序 | `is_older_than` は、1 つのデータセンターのメンバーの上で厳密な順序になる。アドレスごとにメンバーは 1 つとする | Lean | `membership.qnt` |
| ダウン判定 | 各戦略がモデルの不変条件を保つ。Pekko との一致は証明せず、移植した Spec で確かめる | Lean と Quint | `split_brain_resolver.qnt` |
| ダウン判定、両側 | 生き残るのは多くても片側だけ。各戦略が述べる条件の下に限る | Quint | `split_brain_resolver.qnt` |
| 割り当て | 1 回の再配置が、設定した上限を守る | Lean | `shard_allocation.qnt` |
| 時間を追った割り当て | メンバーが変わらなければ、割り当てが均される | Quint | `shard_allocation.qnt` |
| 引き渡し | 二重に届けず、送り手ごとの順序を保つ。失われるのは、挙げた経路だけ | Quint と再生 | `shard_handoff.qnt` |
| アップデート中の配置 | `ClusterShardAllocationMixin.scala:46-62` に書かれたとおりの、2 つの region の比べ方。状態が違う場合も含む。region が 3 つあると一貫した順序にならないので、そのときどれを選ぶかもモデルで決める。版が違う間は再配置しない | Lean | `shard_allocation.qnt` |
| 穏やかな離脱 | 穏やかに抜けるなら、region のシャードはそのノードが抜ける前に引き渡され、同時に動く coordinator は多くても 1 つである | Quint と再生 | `shard_handoff.qnt` |
| シャーディングが動く場所 | 5.1 節の設定のすべての組み合わせで、ノードがシャードか coordinator を置くのは、合う role を持つときだけである | 判断は Lean。`ClusterShardingCoordinatorRoleSpec` を複数ノードの試験として移植する | `coordinator_placement.qnt` |
| coordinator の専用のノードがある typed のシャーディング | 専用のノードで classic の `start`、シャードのノードで typed の `init` を使うと、メッセージは typed のエンティティに届き、シャードはすべてシャードのノードにあり、coordinator を動かす専用のノードが抜けると新しい coordinator が引き継ぐ。専用のノードで typed の `init` だけを使うと、coordinator は始まらない | 新しい複数ノードの試験。Pekko にはこの組み合わせの typed の Spec が無い | 無し |
| 記憶するエンティティ | エンティティの状態の表（`Shard.scala:141-287`）。無効な遷移で例外になるのは、`fail-on-invalid-entity-state-transition = on` のときだけである。既定ではログに出し、エンティティは新しい状態に移る | Lean | `remember_entities.qnt` |
| 記憶するエンティティ、保存と開始の順 | 記憶するエンティティは、保存先が確認した後にだけ始まる | Quint | `remember_entities.qnt` |
| ブートストラップの判断 | 設定のすべての組み合わせで、6.6 節の 3 つの手順をその順に行う | Lean | `bootstrap.qnt` |
| ブートストラップ、複数のノード | 新しいクラスタを作るノードは多くても 1 つ。**ただし**、クラスタができるまですべてのノードが同じ接触点を見ていて、すべての接触点の答えを必須にし、各接触点が 1 つのノードに対応する場合に限る。負の対照では `contact-with-all-contact-points` を無効にし、クラスタが 2 つできる場合を見つけなければならない | Quint と再生 | `bootstrap.qnt` |
| Pod の削除コスト、複数のデータセンター | 複数のデータセンターのメンバーが up のとき、この actor が何をするか（6.6 節） | 新しい複数ノードの試験 | 無し |
| Pod の削除コスト | コストを得るメンバーの中では、古い方が高いコストを得る | Lean | `pod_deletion_cost.qnt` |

**ローリングアップデートの比較。** 一定の負荷をかけながらノードを順に入れ替える、複数ノードの試験を作る。記録する数は 2 つで、メッセージが待つ時間と、エンティティが同時に 2 つ動いた回数である。シャーディングの設定どうしを比べる。

| 設定 | 値 |
|---|---|
| coordinator のノード | 専用のノード（5.1 節）、または既定 |
| 順番 | coordinator を動かすノードを最後に入れ替える、または最初に入れ替える |
| 抜け方 | 穏やかに抜ける、または穏やかな離脱をせずに止める |

- 専用のノードを使う場合は、シャードのノードだけを入れ替える回も行う。ふつうのアプリケーションのアップデートがこれである。ほかの回では専用のノードも入れ替える。そうしないと、順番に意味が無いからである。
- シャードを置くノードの数、負荷、障害検知の設定は、どの回でも同じにする。
- シャードのノードが動いたまま、専用のノードをすべて同時に止める回も行う。専用のノードを間を空けずに次々と入れ替える回も行う。どちらも、重複の数と、1 つ目の region が気づいたかどうかを記録し、結果を文書に書く。
- ノードを 1 つずつ止め、クラスタが落ち着くまで待つ回では、重複は 0 のはずである。待つ時間は報告して比べるが、機械によって変わるので、CI の合否の基準には使わない。
- これを測るまでは、専用のノードがどれだけ役に立つかを述べない。

成り立たないので、この設計が主張しないこと：

- **条件の無い「両側が生き残ることはない」。** 条件は戦略ごとに違う。`static-quorum` は、メンバーの数が `quorum-size * 2 - 1` 以下であることを必要とし、それより多く見えるとすべてをダウンさせる（`DowningStrategy.scala:379-391`）。余分なメンバーを見ていない側は気づかない。`keep-majority` は、分断と同時に起きたメンバーの変化を、少数派かもしれない側をダウンさせて扱う。そのため、クラスタ全体が止まることがある（`docs/src/main/paradox/split-brain-resolver.md:186-193`）。
- **引き渡しで「失わない」。** Pekko は、バッファがいっぱいになるとメッセージを捨てる（`ShardRegion.scala:1225-1234`）。引き渡しのときも、順序を保つために、そのシャードのためにためたメッセージを捨てる（`:882-892`）。どちらも dead letters に行く。
- **「`topology_hash` が等しければ持ち主は一意」と「`GrainId` ごとに動くのは多くても 1 つ」。** 6.2 節と[付録](#付録仮想アクター先送り)を参照。

複数ノードの試験には、#459 の土台が要る。クラスタのモジュールの multi-JVM の Spec は、まだ `ledger/nodes.yaml` に無い。それらを足すのは段階 1 の作業である。crate の地図の `cluster` から `cluster-sharding-typed` までのモジュールには、`src/test` の下に名前が `*Spec` か `*Test` のファイルが 183、`src/multi-jvm` の下に Spec が 128 ある。

## 9. 順番

Pekko のモジュールの依存に沿って進めるが、次のマイルストーンに要るものだけを取る。最初の目標は、複数のノードで動く typed のシャーディングである。この節の fraktor のパスは、`main` の `5c40a3f9aa` のものである。

実装は 2 つのレーンで始める（Q1）。

- **レーン A** は、remote の層を必要としない。`fraktor-coordination` と、クラスタ、分散データ、シャーディングの domain の crate である（C0〜C3、S2、S4）。いま始める。
- **レーン B** は、kernel に入るものすべて、つまり C4 以降である。#2804 と、9.3〜9.7 節についての project owner の承認を待つ。9.8 節の項目は承認済みである（Q4）。

### 9.1 前提

| 必要な部分 | 追跡先 | 何に要るか |
|---|---|---|
| actor の作り方の差し替え（provider の選択） | #2500 | #2804 |
| Artery の TCP/TLS の stream の残り：handshake、encoder と decoder、システムメッセージの配送、control junction を stream の段にすることと、バンドルの配線 | #2802 | #2804。これが無いと、2 つのノードは通信できない |
| remote のシリアライザ | #2803、#445。ほぼ終わっている | #2804 |
| actor の側の `AddressTerminated` | #2503 | #2804、`ClusterRemoteWatcher`（C5） |
| 遠隔の provider、`RemoteActorRef`、監視者の actor | #2804 と #453 の残り | C4 と、それより後の kernel のスライスすべて |
| event stream に出る `ThisActorSystemQuarantinedEvent` と `QuarantinedEvent` | #453 | ダウン判定（C9）と core daemon（C6） |
| 複数ノードの試験の土台 | #459。#2804 の後 | M1 の完了（C10） |
| 拡張が始めて閉じられるスケジューラー（4 節） | まだ Issue が無い。題名の案は "Let an extension start and close its own scheduler" | C5 |
| kernel での、期限があり、プールにも知らせる待ち（9.8 節の 6） | まだ Issue が無い | C5 |
| `ReceptionistSetup`（typed の receptionist の差し替え） | #2502 | M3 の試験。クラスタの receptionist そのものは、T3 で provider に応じて選ぶ |
| 遠隔の配置と `RemoteScope` | #2501（完了：scope と直列化の形式）、#455 | クラスタ対応のルーター。M1 より後 |
| actor として動く永続化 | #886, #2587 | `state-store-mode = persistence` と、記憶するエンティティのイベントソースの保存先だけ。M3 より後 |
| Kubernetes の公開の API 文書を参考資料として認める決まり | まだ Issue が無い | `fraktor-discovery-adaptor-kubernetes` と、管理の Kubernetes の部分 |
| HTTP の crate（6.6 節、D7） | #2694 の段階 1〜3 | 管理の crate と `fraktor-discovery-adaptor-kubernetes` |

管理の crate には、さらに次の 3 つが要る。

- Pekko の `pki` を移植する `fraktor-pki`。まだ Issue が無い。
- `deny.toml` への ISC の追加。`rustls` は Apache-2.0 で使えるが、必ず `rustls-webpki` に依存し、これは ISC だけである。オーナーが 2026-12-23 に、`rustls` と ISC ライセンスを承認した。`rustls` を使う TLS を最初に実装する pull request が足す。暗号の crate などで、`deny.toml` に無い別のライセンスが出たら、project owner の承認を得るまで足さない。
- ファイルの由来を確かめる道具（`tools/license-headers/`）が、Pekko Management を知っていること。いまは Pekko しか知らない。まだ Issue が無い。

Apache Pekko HTTP v2.0.1 を参考資料として認める決まり（D7）は、#2694 で `docs/guides/porting-and-design.md` の 9 節に入れる。`deny.toml` への LMDB の追加と、そのライセンスの文（D8）は、M3 の後に、そのための crate を足す pull request で入れる。

次の Issue は、最初の段階の前提として挙がっていたが、そうではない。

| Issue | 何に要るか | 根拠 |
|---|---|---|
| #948〜#952（typed の永続化、query） | どのマイルストーンにも要らない | coordinator の既定の保存先は分散データである（`cluster-sharding/src/main/resources/reference.conf:263-267`）。永続化を使うものは classic である（`ShardCoordinator.scala:1426`）。typed のシャーディングから persistence-typed への依存は、省略できる（`build.sbt`、567-573） |
| #455, #2501 | クラスタ対応のルーターだけ | `ClusterDeployer` が扱うのは、ルーターと `ClusterScope` である（`ClusterActorRefProvider.scala:95-156`）。シャーディングの actor は `Deploy.local` で始まる（`ShardRegion.scala:75`、`:99`、`Shard.scala:126`、`ShardCoordinator.scala:90`、`ClusterSharding.scala:829`） |
| #2502 | M3 の試験 | 試験で receptionist を差し替えるためのものである |
| #886, #2587 | 永続化を使う保存先 | 1 行目と同じ |

#2684（頼んだ actor のディスパッチャーで future を poll すること）は閉じた。もう妨げにならない。

```mermaid
flowchart TD
  I2500["#2500 provider"]
  I2503["#2503 AddressTerminated"]
  I2802["#2802 Artery stream"]
  I2803["#2803 / #445 serializers"]
  I2804["#2804 / #453 remote provider, watcher, quarantine events"]
  I459["#459 multi-node harness"]
  I2502["#2502 ReceptionistSetup"]
  I2501["#2501 deploy scope"]
  I455["#455 remote deployment"]
  A["Lane A: C0 to C3, S2, S4"]
  OK["Owner approves 9.3 to 9.7"]
  B["Lane B: C4 to C9"]
  M1["M1 cluster"]
  M2["M2 classic sharding"]
  M3["M3 typed sharding"]
  RE["Remembered entities, LMDB"]
  R["Cluster-aware routers"]

  I2500 --> I2804
  I2503 --> I2804
  I2802 --> I2804
  I2803 --> I2804
  I2804 --> I459
  I2804 --> B
  A --> OK
  OK --> B
  B --> M1
  I459 --> M1
  M1 --> M2
  M2 --> M3
  I2502 --> M3
  M3 --> RE
  I2501 --> I455
  I455 --> R
  M1 --> R
```

最も長い経路は、#2500 と #2802 の残り、#2804、#459、M1、M2、M3 の順である。

### 9.2 マイルストーン

2〜8 節は「段階」と書いている。マイルストーンとの対応は次のとおりである。段階 1 は M1、段階 2 と、段階 4 の classic の部分は M2、段階 3 と、段階 4 の typed の部分は M3 である。

どのスライスも、Pekko の Spec を移植し、それが失敗するのを見てから始める。契約は Pekko の Spec だけから書く。再生は本物の経路で動かし、負の対照を付ける（8 節）。どの actor も 9.3 節のとおりに動かす。ロックや共有の状態を actor の代わりにしない。スライスは、8 ポイント以下の Issue に分ける。

**M1：複数のノードのクラスタ**

| スライス | 中身 | crate | Pekko v2.0.0 | レーン |
|---|---|---|---|---|
| C0 | この文書、9.3〜9.8 節の表、依存の検査 | `tools/xtask`, `scripts` | 9.3〜9.7 節に挙げたソース | A |
| C1 | `Lease`, `LeaseProvider` | `fraktor-coordination`, `fraktor-coordination-kernel-domain` | `coordination/.../scaladsl/Lease.scala:21-63`, `coordination/.../scaladsl/LeaseProvider.scala:43-120` | A |
| C2 | `Member`、`VectorClock`、`Reachability`、`Gossip`、収束、リーダー | `fraktor-cluster-kernel-domain` | `Member.scala:83-92`, `:205-251`, `:301-311`, `:352-356`, `VectorClock.scala:126-202`, `Reachability.scala:132-219`, `Gossip.scala:179-281`, `MembershipState.scala:67-96`, `:179-195` | A |
| C3 | ダウン判定の戦略の判断 | `fraktor-cluster-kernel-domain` | `sbr/DowningStrategy.scala:34-65`, `:225-265`, `:371-392` | A |
| C4 | 設定、メッセージ、シリアライザ、join のときの設定の照合 | `fraktor-cluster-kernel` | `JoinConfigCompatChecker.scala:30-171`, `JoinConfigCompatCheckCluster.scala:35-56`, `protobuf/ClusterMessageSerializer.scala:103-104`, `:267-288` | B |
| C5 | `Cluster` の拡張、provider、遠隔の監視者 | `fraktor-cluster-kernel` | `Cluster.scala:93-99`, `:129-144`, `:168-232`, `ClusterActorRefProvider.scala:52-87`, `ClusterRemoteWatcher.scala:40-222` | B |
| C6 | seed node、join、welcome、ゴシップ、リーダー、leave、down | `fraktor-cluster-kernel` | `SeedNodeProcess.scala:95-337`, `ClusterDaemon.scala:308-316`, `:499-635`, `:661-1089`, `:1144-1409` | B |
| C7 | ハートビートと障害検知 | domain と kernel | `ClusterHeartbeat.scala:42-59`, `:107-260` | B |
| C8 | イベント、read view、協調した終了のときの leave | `fraktor-cluster-kernel` | `ClusterEvent.scala:654-751`, `ClusterReadView.scala:51-162`, `CoordinatedShutdownLeave.scala:36-79` | B |
| C9 | ダウン判定の actor と `DowningProvider` | kernel とバンドル | `sbr/SplitBrainResolver.scala:107-200`, `:302-400`, `DowningProvider.scala:55-85` | B |
| C10 | 複数ノードの試験：`JoinSeedNodeSpec`、`ConvergenceSpec`、`LeaderElectionSpec`、`NodeLeavingAndExitingSpec`、`ClusterDeathWatchSpec`、`RestartNodeSpec`、split brain resolver の Spec | バンドル | `cluster/src/multi-jvm` | B |

3 つ以上のノードが seed node を通して `Up` になり、leave、クラッシュ、分断のそれぞれの後で、メンバーの見方が Pekko の Spec のとおりにそろえば、M1 は完了である。

**M2：classic のシャーディング**

| スライス | 中身 | crate | Pekko v2.0.0 | レーン |
|---|---|---|---|---|
| S1 | シングルトンの manager | `fraktor-cluster-tools` | `cluster-tools/.../ClusterSingletonManager.scala:180-1254` | B |
| S2 | `LWWRegister`、`VersionVector`、刈り込みの状態、過半数の計算 | `fraktor-distributed-data-kernel-domain` | `ddata/LWWRegister.scala:95-208`, `ddata/VersionVector.scala`, `ddata/PruningState.scala`, `ddata/Replicator.scala:2618-2626` | A |
| S3 | `Replicator`：読み、書き、ゴシップ、購読、刈り込み | `fraktor-distributed-data-kernel` | `ddata/Replicator.scala:1282-1480` | B |
| S4 | 配置、エンティティの状態の表、coordinator の状態 | `fraktor-cluster-sharding-kernel-domain` | `internal/ClusterShardAllocationMixin.scala:35-114`, `internal/LeastShardAllocationStrategy.scala:53-136`, `ShardCoordinator.scala:335-363`, `Shard.scala:141-287` | A |
| S5 | `Shard`、`ShardRegion`、使われないエンティティの passivation | `fraktor-cluster-sharding-kernel` | `Shard.scala:425-620`, `ShardRegion.scala:731-957`, `:1044-1379`, `internal/EntityPassivationStrategy.scala:156-177` | B |
| S6 | 分散データを使う coordinator、再配置、引き渡し | `fraktor-cluster-sharding-kernel` | `ShardCoordinator.scala:609-698`, `:778-950`, `:1099-1352`, `:1571-2012` | B |
| S7 | `ClusterSharding`、設定、シリアライザ、統計、準備の検査、coordinator の role（5.1 節）。`remember-entities` を有効にすると、ここで失敗する | kernel とバンドル | `ClusterSharding.scala:180-345`, `:550-569`, `:739-840`, `ClusterShardingHealthCheck.scala:64-134` | B |
| S8 | 複数ノードの試験：`ClusterShardingSpec`、`ClusterShardingFailureSpec`、`ClusterShardingLeavingSpec`、`ClusterShardingGracefulShutdownSpec`、`ClusterShardingCoordinatorRoleSpec`、`RollingUpdateShardAllocationSpec` と、8 節の比較 | バンドル | `cluster-sharding/src/multi-jvm` | B |

3 つ以上のノードでエンティティにメッセージが届き、ノードの追加、leave、クラッシュの後にシャードが移り、同じエンティティが 2 か所で動かなければ、M2 は完了である。最後の点は、Pekko と同じく、ダウン判定の設定が正しいことが条件である（7 節）。

**M3：typed のシャーディング**

| スライス | 中身 | crate | Pekko v2.0.0 | レーン |
|---|---|---|---|---|
| T1 | typed の `Cluster` と、シャーディングが使うシングルトンの設定 | `fraktor-cluster-typed` | `cluster-typed/.../internal/AdaptedClusterImpl.scala:125-187` | B |
| T2 | `ORSet`、`ORMap`、`ORMultiMap`、差分の配送 | 分散データの domain と kernel | `ddata/ORSet.scala`, `ddata/ORMap.scala`, `ddata/ORMultiMap.scala`, `ddata/Replicator.scala:1349-1382` | B |
| T3 | `ClusterReceptionist`。typed のシステムは必ず receptionist を始め、クラスタではこれになる | `fraktor-cluster-typed` | `cluster-typed/.../ClusterReceptionist.scala:48-75`, `:190-240`, `internal/receptionist/ReceptionistImpl.scala:27-51` | B |
| T4 | typed の `ClusterSharding`、`EntityTypeKey`、`EntityRef` | `fraktor-cluster-sharding-typed` | `cluster-sharding-typed/.../internal/ClusterShardingImpl.scala:14-330` | B |
| T5 | typed の API の、複数ノードの試験 | バンドル | `cluster-sharding-typed/src/multi-jvm` | B |

`init` と `entity_ref_for` を通して、複数のノードの typed のエンティティに `tell` と `ask` が届けば、M3 は完了である。

**入れるものと、待つもの。** Pekko の既定で有効な機能は入れる。既定で無効なものの多くは後にする。待っている機能を有効にすると、始めるときに失敗する。黙って無視することはない。失敗させる crate を足す pull request が、それを一時的な差分として、開いた Issue とともに `docs/pekko-differences/` に記録する。

| 機能 | Pekko の既定 | マイルストーン |
|---|---|---|
| split brain resolver の 5 つの戦略すべて | 無効。`downing-provider-class` が空である（`cluster/src/main/resources/reference.conf:58`） | M1 |
| 分散データに置く coordinator の状態 | 有効（`cluster-sharding/src/main/resources/reference.conf:267`） | M2 |
| 使われないエンティティの passivation、least-shard の配置（新旧の両方） | 有効（同じファイルの `:44-57`、`:291-321`） | M2 |
| 穏やかな引き渡し、`app-version` による配置、更新中の再配置の停止、coordinator の role、準備の検査 | 5.1 節と 6.4 節 | M2 |
| 分散データの差分 | 有効（`distributed-data/src/main/resources/reference.conf:75-77`）。M2 で使う型は `LWWRegister` だけで、差分を持たない | M3 |
| `remember-entities`、そのための `GSet`、LMDB の永続の保存先 | 無効（`cluster-sharding/src/main/resources/reference.conf:26`） | M3 の次（Q2） |
| 上限のある passivation、`state-store-mode = persistence`、シャードのリース | 無効（同じファイルの `:44`、`:267`、`:426`） | 後 |
| 外部と consistent hashing の配置、シングルトンのプロキシ、typed のシングルトン、`ShardedDaemonProcess`、シャーディングの上の確実な配送、複製のシャーディング | 利用者が使うときだけ | 後。配置のトレイトは M2 から公開する |
| 複数のデータセンター | `default` の 1 つ | 後（9.8 節の 3）。データセンターの role は、C2 から `Member` に入れる |
| クラスタ対応のルーター | 利用者が使うときだけ | M1 より後。#2501 と #455 が要る（9.8 節の 7） |
| publish-subscribe、クラスタクライアント、ほかの CRDT、管理、discovery | シャーディングは使わない | 後 |

`fraktor-discovery` と `fraktor-pki` は、いつ始めてもよい。discovery の Kubernetes の方式と、管理の全体には、先に #2694 の段階 1〜3 が要る。TLS を使う部分には `fraktor-pki` も要る。管理は M1 の後に始められ、`fraktor-discovery` を必要とする。その部分は互いに独立している。ブートストラップ、クラスタの検査を含むエンドポイント、Kubernetes から取る `app-version`、Pod の削除コストである。シャーディングの検査は、M2 の後になる。シャードのエンドポイントと、それに伴う `fraktor-cluster-management-http` からシャーディングへの依存も同じである。

**レーン B と、後のマイルストーンすべての条件。** マイルストーンの設計が完成したと言えるのは、次のすべてが、Pekko の行とともにそろったときである。

- **各 actor。** 始まる場所、ディスパッチャーとメールボックス、監督者、失敗したときに何が起きるか。
- **各タイマー**と、それが使うスケジューラー。待ち合わせと非同期の結果については、その時間の上限。
- **すべての設定。** そのモジュールの `reference.conf` にあるもの全部について、初期値と、何が変わるか。
- **JVM か Scala だけにある各仕組み**と、Rust での相当物、その理由（3.2 節の 2）。
- **それ以外で Pekko のとおりに作れないものの一覧**（3.2 節の 3）。無ければ、無いと書く。実装を始める前に、この一覧について project owner の承認を得る。

9.3〜9.8 節が、M1 のこの設計である。M2 と M3 の設計は、S1 と T1 を始める前に作る。

### 9.3 M1：actor

「クラスタ」は、`pekko.cluster.use-dispatcher` が指すディスパッチャーで、初期設定では「内部用」である。「内部用」と「既定」は 3.1 節と同じ意味である。「親と同じ」は、親が渡したディスパッチャーで動くことを指す。行だけの番号は `ClusterDaemon.scala` のものである。同じ欄で先に別のファイルを挙げていれば、そのファイルのものである。

| actor とパス | 親と、始まるとき | ディスパッチャーとメールボックス | 失敗したとき | 始まりから終わりまで |
|---|---|---|---|---|
| `ClusterDaemon`<br>`/system/cluster` | システムの guardian。`Cluster` の拡張が始める（`Cluster.scala:208-212`） | 「クラスタ」。上限なし（`ClusterDaemon.scala:222`） | guardian の方針は既定なので（`actor/.../actor/ActorRefProvider.scala:539`）、`Exception` なら再起動する。再起動は `postStop` を呼び、そこで `CoordinatedShutdown` が始まる | `cluster-leave` と `cluster-shutdown` の仕事を登録する（`:232-244`）。core daemon を尋ねられたときに、監督者とハートビートの受け手を作る（`:254-268`）。`run-coordinated-shutdown-when-down` が有効なら、`postStop` が `CoordinatedShutdown` を走らせる（`:246-252`） |
| `ClusterCoreSupervisor`<br>`/system/cluster/core` | `ClusterDaemon`（`:254-262`） | 親と同じ。上限なし（`:290`） | `ClusterDaemon` の既定の方針 | publisher と core daemon を作り、core daemon を見張る（`:298-306`）。`Terminated` を処理しないので、core daemon が終わると `DeathPactException` で終わる。`postStop` が `Cluster.shutdown` を呼ぶ（`:316`） |
| `ClusterDomainEventPublisher`<br>`.../core/publisher` | 監督者（`:301`） | 親と同じ。上限なし（`ClusterEvent.scala:656`） | 止める。再起動はしない。監督者はログを書き、自分に `PoisonPill` を送り、子を止める（`ClusterDaemon.scala:308-314`）。拡張の全体が終わる | `postStop` が、`ClusterShuttingDown` と、空の状態への変化を配る（`ClusterEvent.scala:673-677`）。`preRestart` を上書きしているが（`:669-671`）、再起動は起きない |
| `ClusterCoreDaemon`<br>`.../core/daemon` | 監督者（`ClusterDaemon.scala:304-305`） | 親と同じ。上限なし（`:343`） | publisher と同じ | 状態は、初期化の前、join の途中、初期化の後の 3 つ（`:499-635`）。`cluster-exiting` と `cluster-exiting-done` の仕事を登録する（`:400-415`）。`QuarantinedEvent` を購読する（`:481-485`）。`postStop` がタイマーを取り消す（`:490-497`） |
| ダウン判定の actor、`SplitBrainResolver`<br>`.../daemon/downingProvider` | core daemon。provider が `Props` を返せば、`preStart` で作る（`:456-467`） | `Props` が指定しなければ「既定」（3.1 節） | 再起動する（core daemon の既定の方針）。購読し直し、いまの状態をイベントとして受け取る（`sbr/SplitBrainResolver.scala:122-133`） | core daemon と同じだけ生きる |
| `ClusterHeartbeatSender`<br>`.../daemon/heartbeatSender` | core daemon。初期化したときに作る（`ClusterDaemon.scala:592-593`） | 「クラスタ」。コードで指定する | 再起動する | 自分のノードが外れると、自分で止まる（`ClusterHeartbeat.scala:203-206`） |
| `CrossDcHeartbeatSender`<br>`.../daemon/crossDcHeartbeatSender` | 同じ（`ClusterDaemon.scala:595-598`） | 「クラスタ」。コードで指定する | 再起動する | データセンターが 1 つなら何もしない。自分のノードが外れると止まる（`CrossDcClusterHeartbeat.scala:167-169`）。9.8 節の 3 を参照 |
| `FirstSeedNodeProcess`<br>`.../daemon/firstSeedNodeProcess-N` | core daemon。このノードが最初の seed のときに作る（`ClusterDaemon.scala:743-767`） | 「クラスタ」。コードで指定する | 再起動する | ほかの seed に尋ねる。期限が来るか、全員がメンバーでないと答えれば、自分に join する（`SeedNodeProcess.scala:198-268`）。その後に止まる |
| `JoinSeedNodeProcess`<br>`.../daemon/joinSeedNodeProcess-N` | core daemon。ほかのノードで作る（同じ行） | 「クラスタ」。コードで指定する | 再起動する | seed が答えるまで繰り返す（`SeedNodeProcess.scala:289-337`）。その後に止まる |
| `ClusterHeartbeatReceiver`<br>`/system/cluster/heartbeatReceiver` | `ClusterDaemon`（`ClusterDaemon.scala:259-261`） | 「クラスタ」 | 再起動する（`ClusterDaemon` の既定の方針） | ハートビートに答える（`ClusterHeartbeat.scala:42-71`）。持つのは拡張だけなので、再起動で失うものは無い |
| `OnMemberStatusChangedListener`<br>`/system/cluster/$x` | `ClusterDaemon`。コールバックごとに 1 つ（`ClusterDaemon.scala:269-272`） | 「既定」 | コールバックの失敗は受け止めてログに書き、actor は止まる（`:1801-1808`） | コールバックを 1 回だけ呼ぶ。「外れたとき」のものは、`postStop` でも呼ぶ（`:1782-1786`） |
| `CoordinatedShutdownLeave`<br>`/system/cluster/$x` | `ClusterDaemon`。`cluster-leave` の段階で作る（`:273-276`） | 「クラスタ」。コードで指定する | 再起動する。その段階は、時間の上限で終わる | leave し、ノードが `Leaving`、`Exiting`、`Down` になるか外れるのを待ち（まだ join していなければ待たず）、答えて止まる（`CoordinatedShutdownLeave.scala:36-79`） |
| read view の聞き手<br>`/system/clusterEventBusListener` | システムの guardian（`ClusterReadView.scala:69-162`） | 「クラスタ」。上限なし（`ClusterReadView.scala:71`） | 再起動する。購読し直し、いまの状態を受け取る | イベントごとに、写しを置き換える |
| `ClusterRemoteWatcher`<br>`/system/remote-watcher` | システムの guardian。provider が始める（`ClusterActorRefProvider.scala:68-74`） | 「内部用」に固定（`ClusterRemoteWatcher.scala:51`）。上限なし（`remote/.../RemoteWatcher.scala:110`） | 再起動する。Pekko と同じく、持っていた監視は失われる | メンバーになったノードを引き受ける（`ClusterRemoteWatcher.scala:70-222`） |

- **既定の方針**では、子は `Exception` の後に再起動し、初期化の失敗、`ActorKilledException`、`DeathPactException` の後に止まる（`actor/.../actor/FaultHandling.scala:218-223`）。
- **パスはプロトコルの一部である。** ノードは、相手の actor をパスで見つける。ハートビートの受け手（`ClusterHeartbeat.scala:69-70`）と、core daemon（`ClusterDaemon.scala:423-424`、`SeedNodeProcess.scala:81`）である。fraktor も同じパスを使う。
- **M1 に入れないもの：** クラスタ対応の pool と group の actor（`routing/ClusterRouterConfig.scala:404-551`）。

### 9.4 M1：タイマーと期限

「クラスタ」は、拡張のスケジューラーである。初期設定では、システムのスケジューラーと同じである（3.1 節）。この節と次の節では、行だけの番号は、その前に最後に挙げたファイルのものである。

| タイマー | 持ち主 | 間隔（設定） | 最初に動くとき | スケジューラー |
|---|---|---|---|---|
| `GossipTick` (`ClusterDaemon.scala:429-430`) | core daemon | 1 s (`gossip-interval`) | `periodic-tasks-initial-delay`（1 s）と間隔の、長い方 | クラスタ、固定の遅れ |
| `GossipSpeedupTick` (`:1316-1322`) | core daemon | 1 回ずつ、1 周に 2 つ | `gossip-interval` の 1/3 と 2/3 の後。`Down` のメンバーがいるか、ゴシップを見たノードが半分より少ないとき | クラスタ、1 回 |
| `ReapUnreachableTick` (`:433-437`) | core daemon | 1 s (`unreachable-nodes-reaper-interval`) | `GossipTick` と同じ | クラスタ、固定の遅れ |
| `LeaderActionsTick` (`:440-444`) | core daemon | 1 s (`leader-actions-interval`) | `GossipTick` と同じ | クラスタ、固定の遅れ |
| `PublishStatsTick` (`:447-451`) | core daemon | `off` (`publish-stats-interval`) | `GossipTick` と同じ | クラスタ、固定の遅れ。`off` と `0s` では無い |
| `HeartbeatTick` (`ClusterHeartbeat.scala:141-146`) | ハートビートの送り手 | 1 s (`failure-detector.heartbeat-interval`) | `GossipTick` と同じ。間隔はこの設定 | クラスタ、固定の遅れ |
| `ExpectedFirstHeartbeat` (`:227`) | ハートビートの送り手 | 新しい相手ごとに 1 回 | `failure-detector.expected-response-after`（1 s）の後 | クラスタ、1 回 |
| データセンターの間の `HeartbeatTick` と、最初のハートビート（`CrossDcClusterHeartbeat.scala:87-91`、`:184-187`） | データセンターの間の送り手 | 3 s, 1 s (`multi-data-center.failure-detector.*`) | 上の 2 行と同じ | クラスタ。9.8 節の 3 |
| 最初の seed の再試行（`SeedNodeProcess.scala:216`） | `FirstSeedNodeProcess` | 1 s。コードの固定値。`seed-node-timeout`（5 s、`:210`）で終わる | 1 s | クラスタ、固定の遅れ |
| 受信の時間切れ（`:291`） | `JoinSeedNodeProcess` | 5 s (`seed-node-timeout`) | 同じ時間の後 | システム。actor の受信の時間切れ |
| ハートビートと見回り（`remote/.../RemoteWatcher.scala:142`、`:144`） | `ClusterRemoteWatcher` | 1 s (`pekko.remote.watch-failure-detector.heartbeat-interval`, `unreachable-nodes-reaper-interval`) | 間隔の後 | システム、固定の遅れ |
| 最初のハートビートの期待（`:314`） | `ClusterRemoteWatcher` | ノードごとに 1 回 | `expected-response-after`（1 s）の後 | システム、1 回 |
| `DelayedQuarantine` (`ClusterRemoteWatcher.scala:151-152`) | `ClusterRemoteWatcher` | 外れたノードごとに 1 回 | `quarantine-removed-node-after`（5 s）の後 | システム、1 回 |
| `Tick` (`sbr/SplitBrainResolver.scala:181-183`) | `SplitBrainResolver` | 1 s。コードの固定値 | 1 s | システム。actor のタイマー |
| `AcquireLease` (`:346`) | `SplitBrainResolver` | 1 回 | 判断の中の遅れの後（`acquire-lease-delay-for-minority` の 2 s、または無し） | システム。actor のタイマー |

次の期限には、専用のタイマーが無い。周期のメッセージが来たときに確かめる。

| 期限 | 設定 | どこで見るか |
|---|---|---|
| 1 回の join | `retry-unsuccessful-join-after` (10 s) | join の途中の、刻みのたび（`ClusterDaemon.scala:544`。決めるのは `:824-828`） |
| seed を通した join | `shutdown-after-unsuccessful-join-seed-nodes` (`off`) | メンバーになる前の、刻みのたび（`:518`、`:542`。決めるのは `:552-557`） |
| 収束しないときに `WeaklyUp` にするまで | `allow-weakly-up-members` (7 s) | `LeaderActionsTick` (`:1386`) |
| 自分のノードが `Down` | 4 回。コードの固定値（`:333`） | `LeaderActionsTick` (`:1427`) |
| 墓標の古さ | `prune-gossip-tombstones-after` (24 h) | 壁時計（`:1574`） |
| 受け取ったゴシップの古さ | `gossip-time-to-live` (2 s) | core daemon が読むとき（`Gossip.scala:338-346`） |
| ダウン判定の前に、変化が無い時間 | `split-brain-resolver.stable-after` (20 s) | resolver の `Tick`（`sbr/SplitBrainResolver.scala:192`、`:330`） |
| 安定しない時間の上限 | `split-brain-resolver.down-all-when-unstable` (15 s) | 同じ（`:316-327`） |
| リースを返すまで | `lease-majority.release-after` (40 s) | 同じ（`:360`、`:628`） |

### 9.5 M1：待ちと非同期の結果

| 待ち、または結果 | 上限 | 結果を扱う場所 |
|---|---|---|
| `Cluster` の構築が、core daemon ができるまで止まる（`Cluster.scala:217-230`） | `pekko.actor.creation-timeout` (20 s) | 呼んだスレッド。時間切れや失敗では、ログを書き、拡張を終わらせ、core daemon の代わりに dead letters を使う。例外は投げない |
| 協調した終了のときの leave（`ClusterDaemon.scala:238-239`） | `cluster-leave` の段階の上限（5 s） | `CoordinatedShutdown` |
| 終了の確認（`:400-415`） | `cluster-exiting`（10 s）と `cluster-exiting-done`（5 s）の上限 | `CoordinatedShutdown` |
| 後から渡すバージョン（`Cluster.scala:383-393`、`ClusterDaemon.scala:809-815`） | 無し。ノードは、それが決まってから join する | core daemon に、そのディスパッチャーで送る |
| リースの取得（`sbr/SplitBrainResolver.scala:377-389`） | `lease-operation-timeout` (5 s) | 「内部用」から resolver にメッセージで送る。resolver はそれまで、ほかのメッセージを取り置く。失敗は、取れなかったものとして扱う |
| リースの返却（`:639-647`） | `lease-operation-timeout` (5 s) | 同じ |

### 9.6 M1：設定

`cluster/src/main/resources/reference.conf` のすべてのキーと、`coordination` のうち M1 に要るもの。fraktor は名前と初期値を保ち、根だけを `pekko` から `fraktor` に変える。

- *対応*：Pekko のとおりに働く。
- *登録した名前で対応*：働くが、値はクラス名ではなく、登録した名前である（9.8 節の 5）。
- *後回し、使うと失敗*：初期値でない値は、設定の名前を示すエラーで、開始を失敗させる。黙って無視しない。
- *読んで検査するが、効果は無い*：正しくない値は失敗にし、正しい値は何も変えない。
- *対象外（JVM）*：JVM だけにあるものを制御する設定である。

**`pekko.cluster`（`cluster/src/main/resources/reference.conf`）**

| 設定 | 行 | 初期値 | M1 | 読む場所 | 説明 |
|---|---|---|---|---|---|
| `seed-nodes` | 18 | `[]` | 対応 | `ClusterSettings.scala:89-93` | 始めるときに join する相手 |
| `seed-node-timeout` | 25 | `5s` | 対応 | `ClusterSettings.scala:94` | 最初の seed は、自分に join するまでの時間。ほかは、試す間隔 |
| `retry-unsuccessful-join-after` | 29 | `10s` | 対応 | `ClusterSettings.scala:95-101` | 1 回の join の期限。`off` もある |
| `shutdown-after-unsuccessful-join-seed-nodes` | 38 | `off` | 対応 | `ClusterSettings.scala:102-108` | これより長くかかると `CoordinatedShutdown` を始める |
| `down-removal-margin` | 51 | `off` | 対応 | `ClusterSettings.scala:132-138` | シングルトンとシャーディングが待つ余裕（M2） |
| `downing-provider-class` | 58 | `""` | 登録した名前で対応 | `ClusterSettings.scala:140-144` | 空なら `NoDowning` |
| `quarantine-removed-node-after` | 63 | `5s` | 対応 | `ClusterSettings.scala:146-148` | 穏やかに抜けたノードを隔離するまでの時間 |
| `allow-weakly-up-members` | 70 | `7s` | 対応 | `ClusterSettings.scala:150-159` | 収束しないときに `WeaklyUp` にするまでの時間。`on` と `off` もある |
| `roles` | 79 | `[]` | 対応 | `ClusterSettings.scala:163-169` | `dc-` で始まる role は失敗にする |
| `run-coordinated-shutdown-when-down` | 84 | `on` | 対応 | `ClusterSettings.scala:187` | 拡張が止まるときに `CoordinatedShutdown` を走らせる |
| `role.<name>.min-nr-of-members` | 94 | — | 対応 | `ClusterSettings.scala:177-186` | リーダーが `Joining` を `Up` にするのに要る、この role のメンバーの数 |
| `app-version` | 112 | `"0.0.0"` | 対応 | `ClusterSettings.scala:171-172` | `Member` の一部 |
| `min-nr-of-members` | 118 | `1` | 対応 | `ClusterSettings.scala:174-176` | リーダーが `Joining` を `Up` にするのに要るメンバーの数 |
| `log-info` | 122 | `on` | 対応 | `ClusterSettings.scala:52` | クラスタのイベントのログ |
| `log-info-verbose` | 127 | `off` | 対応 | `ClusterSettings.scala:51` | 個々の domain event もログに出す |
| `jmx.enabled` | 130 | `on` | 対象外（JVM） | `ClusterSettings.scala:188` | 9.7 節と、9.8 節の 4 |
| `jmx.multi-mbeans-in-same-jvm` | 135 | `off` | 対象外（JVM） | `ClusterSettings.scala:189` | 同じ |
| `periodic-tasks-initial-delay` | 139 | `1s` | 対応 | `ClusterSettings.scala:109` | 周期の仕事の、最初の遅れの下限 |
| `gossip-interval` | 142 | `1s` | 対応 | `ClusterSettings.scala:110` | ゴシップの周期 |
| `gossip-time-to-live` | 145 | `2s` | 対応 | `ClusterSettings.scala:111-113` | これより長く待ったゴシップは復元しない（`Gossip.scala:338-346`） |
| `leader-actions-interval` | 148 | `1s` | 対応 | `ClusterSettings.scala:114` | リーダーの仕事の周期 |
| `unreachable-nodes-reaper-interval` | 152 | `1s` | 対応 | `ClusterSettings.scala:115` | 障害検知を見る周期 |
| `publish-stats-interval` | 157 | `off` | 対応 | `ClusterSettings.scala:116-122` | `0s` は、変わるたびに出す（`ClusterDaemon.scala:1750`） |
| `use-dispatcher` | 161 | `"pekko.actor.internal-dispatcher"` | 対応 | `ClusterSettings.scala:190` | クラスタの actor のディスパッチャー（9.3 節） |
| `gossip-different-view-probability` | 166 | `0.8` | 対応 | `ClusterSettings.scala:191` | 違う見方を持つノードを優先する確率 |
| `reduce-gossip-different-view-probability` | 170 | `400` | 対応 | `ClusterSettings.scala:192` | この数から、上の確率を下げる（`MembershipState.scala:371-390`） |
| `prune-gossip-tombstones-after` | 175 | `24h` | 対応 | `ClusterSettings.scala:127-130` | 壁時計と比べる（`ClusterDaemon.scala:1574`） |
| `failure-detector.implementation-class` | 189 | `"org.apache.pekko.remote.PhiAccrualFailureDetector"` | 登録した名前で対応 | `ClusterSettings.scala:54` | 1 つのデータセンターの障害検知 |
| `failure-detector.heartbeat-interval` | 192 | `1 s` | 対応 | `ClusterSettings.scala:55-57` | ハートビートの周期 |
| `failure-detector.threshold` | 199 | `8.0` | 対応 | `Cluster.scala:129-134` | 検知器に渡す |
| `failure-detector.max-sample-size` | 203 | `1000` | 対応 | `Cluster.scala:129-134` | 同じ |
| `failure-detector.min-std-deviation` | 209 | `100 ms` | 対応 | `Cluster.scala:129-134` | 同じ |
| `failure-detector.acceptable-heartbeat-pause` | 216 | `3 s` | 対応 | `Cluster.scala:129-134` | 同じ |
| `failure-detector.monitored-by-nr-of-members` | 220 | `9` | 対応 | `ClusterSettings.scala:61-63` | 1 つのノードを見張るノードの数 |
| `failure-detector.expected-response-after` | 225 | `1 s` | 対応 | `ClusterSettings.scala:58-60` | 最初の返事を待つ時間 |
| `multi-data-center.self-data-center` | 239 | `"default"` | 先送り。使うと失敗 | `ClusterSettings.scala:161` | ほかの値なら開始に失敗する。`dc-default` の role は必ず付く |
| `multi-data-center.cross-data-center-connections` | 245 | `5` | 読んで確かめる。効果は無い | `ClusterSettings.scala:77-79` | データセンターが 1 つなら、Pekko と同じく効果が無い |
| `multi-data-center.cross-data-center-gossip-probability` | 251 | `0.2` | 読んで確かめる。効果は無い | `ClusterSettings.scala:81-83` | 同じ |
| `multi-data-center.failure-detector.implementation-class` | 258 | `"org.apache.pekko.remote.DeadlineFailureDetector"` | 読んで確かめる。効果は無い | `Cluster.scala:136-144` | Pekko は最初のハートビートで検知器を作る。データセンターが 1 つなら、それは来ない |
| `multi-data-center.failure-detector.acceptable-heartbeat-pause` | 265 | `10 s` | 読んで確かめる。効果は無い | `Cluster.scala:136-144` | データセンターが 1 つなら効果が無い |
| `multi-data-center.failure-detector.heartbeat-interval` | 268 | `3 s` | 読んで確かめる。効果は無い | `ClusterSettings.scala:67-69` | 同じ |
| `multi-data-center.failure-detector.expected-response-after` | 273 | `1 s` | 読んで確かめる。効果は無い | `ClusterSettings.scala:70-72` | 同じ |
| `scheduler.tick-duration` | 282 | `33ms` | 対応 | `ClusterSettings.scala:193` | 専用のスケジューラーを始めるかを決める（9.4 節） |
| `scheduler.ticks-per-wheel` | 283 | `512` | 読んで確かめる。効果は無い | `ClusterSettings.scala:194` | Pekko は読むだけで使わない。専用のスケジューラーに渡すのは刻みだけである（`Cluster.scala:176-178`） |
| `debug.verbose-heartbeat-logging` | 289 | `off` | 対応 | `ClusterSettings.scala:226` | ログ |
| `debug.verbose-gossip-logging` | 292 | `off` | 対応 | `ClusterSettings.scala:227` | ログ |
| `configuration-compatibility-check.enforce-on-join` | 305 | `on` | 対応 | `ClusterSettings.scala:196` | `off` なら、違いがあっても join する |
| `configuration-compatibility-check.checkers.pekko-cluster` | 312 | `"org.apache.pekko.cluster.JoinConfigCompatCheckCluster"` | 登録した名前で対応 | `ClusterSettings.scala:197-209` | 空の値は、この検査を外す |
| `configuration-compatibility-check.sensitive-config-paths.pekko` | 323 | 10 個のパス | 対応 | `ClusterSettings.scala:211-223` | 決して送らないキー。`pekko.` の下のパスは `fraktor.` にする。JVM のシステムプロパティの `user.*` と `*ProxyHosts` も残す。害が無く、利用者が同じ名前のキーを持つこともある |

**`pekko.cluster.split-brain-resolver`（同じファイル）**

| 設定 | 行 | 初期値 | M1 | 読む場所 | 説明 |
|---|---|---|---|---|---|
| `active-strategy` | 398 | `keep-majority` | 対応 | `sbr/SplitBrainResolverSettings.scala:55-61` | 5 つの戦略のすべて。知らない名前は失敗 |
| `stable-after` | 409 | `20s` | 対応 | `sbr/SplitBrainResolverSettings.scala:50-53` | 変化が無いまま、判定まで待つ時間 |
| `down-all-when-unstable` | 424 | `on` | 対応 | `sbr/SplitBrainResolverSettings.scala:63-76` | `on` は `stable-after` の 3/4 で、4 秒以上 |
| `static-quorum.quorum-size` | 444 | `undefined` | 対応 | `sbr/SplitBrainResolverSettings.scala:82-88` | この戦略では必須で、1 以上 |
| `static-quorum.role` | 447 | `""` | 対応 | `sbr/SplitBrainResolverSettings.scala:87` | 数えるメンバー |
| `keep-majority.role` | 459 | `""` | 対応 | `sbr/SplitBrainResolverSettings.scala:80` | 同じ |
| `keep-oldest.down-if-alone` | 476 | `on` | 対応 | `sbr/SplitBrainResolverSettings.scala:92` | ひとりになった最年長のノードをダウンにする |
| `keep-oldest.role` | 480 | `""` | 対応 | `sbr/SplitBrainResolverSettings.scala:93` | 数えるメンバー |
| `lease-majority.lease-implementation` | 490 | `""` | 対応 | `sbr/SplitBrainResolverSettings.scala:99-102` | この戦略では必須。クラスではなく、リースの節のパス |
| `lease-majority.lease-name` | 494 | `""` | 対応 | `sbr/SplitBrainResolverSettings.scala:107-110` | 既定は `<system>-pekko-sbr`（`:147`）。fraktor では `<system>-fraktor-sbr` |
| `lease-majority.acquire-lease-delay-for-minority` | 498 | `2s` | 対応 | `sbr/SplitBrainResolverSettings.scala:104-105` | 少ない側の遅れ |
| `lease-majority.release-after` | 501 | `40s` | 対応 | `sbr/SplitBrainResolverSettings.scala:112-113` | リースを返すまでの時間 |
| `lease-majority.role` | 504 | `""` | 対応 | `sbr/SplitBrainResolverSettings.scala:115` | 数えるメンバー |

**`pekko.actor`（同じファイル）**

| 設定 | 行 | 初期値 | M1 | 読む場所 | 説明 |
|---|---|---|---|---|---|
| `deployment.default.cluster.enabled` | 339 | `off` | 先送り。使うと失敗 | `ClusterActorRefProvider.scala:98-137` | クラスタ対応のルーター。`on` なら開始に失敗する |
| `deployment.default.cluster.max-nr-of-instances-per-node` | 348 | `1` | 先送り。使うと失敗 | `routing/ClusterRouterConfig.scala:176,271` | ルーターと一緒に入れる |
| `deployment.default.cluster.max-total-nr-of-instances` | 356 | `10000` | 先送り。使うと失敗 | `ClusterActorRefProvider.scala:105` | 同じ |
| `deployment.default.cluster.allow-local-routees` | 361 | `on` | 先送り。使うと失敗 | `routing/ClusterRouterConfig.scala:62,177` | 同じ |
| `deployment.default.cluster.use-roles` | 364 | `[]` | 先送り。使うと失敗 | `routing/ClusterRouterConfig.scala:63,178` | 同じ |
| `deployment.default.cluster.use-role` | 368 | `""` | 先送り。使うと失敗 | `routing/ClusterRouterConfig.scala:64,179` | 同じ。Pekko では非推奨 |
| `serializers.pekko-cluster` | 374 | `"org.apache.pekko.cluster.protobuf.ClusterMessageSerializer"` | 登録した名前で対応 | `protobuf/ClusterMessageSerializer.scala` | プログラムがシリアライザを登録する |
| `serialization-bindings."org.apache.pekko.cluster.ClusterMessage"` | 378 | `pekko-cluster` | 対象外（JVM） | `ClusterDaemon.scala:44` | JVM の型での対応付けである。Rust では、メッセージの型をシリアライザと一緒に登録する |
| `serialization-bindings."org.apache.pekko.cluster.routing.ClusterRouterPool"` | 379 | `pekko-cluster` | 先送り。使うと失敗 | `protobuf/ClusterMessageSerializer.scala:107,125` | ルーターと一緒に入れる |
| `serialization-identifiers."org.apache.pekko.cluster.protobuf.ClusterMessageSerializer"` | 383 | `5` | 対応 | `protobuf/ClusterMessageSerializer.scala` | 別の値にする。40 より大きい値（D4） |

**`pekko.coordination.lease`（`coordination/src/main/resources/reference.conf`。C1 と `lease-majority` に要る）**

| 設定 | 行 | 初期値 | M1 | 読む場所 | 説明 |
|---|---|---|---|---|---|
| `lease-class` | 9 | `""` | 登録した名前で対応 | `coordination/.../scaladsl/LeaseProvider.scala:104-117` | 登録したリースの名前 |
| `heartbeat-timeout` | 13 | `120s` | 対応 | `coordination/.../TimeoutSettings.scala:23` | リースに渡す |
| `heartbeat-interval` | 16 | `12s` | 対応 | `coordination/.../TimeoutSettings.scala:24-29` | `heartbeat-timeout` の半分より短いこと。空の文字列なら 10 分の 1 で、5 秒以上 |
| `lease-operation-timeout` | 20 | `5s` | 対応 | `coordination/.../TimeoutSettings.scala:30` | 同じ |

M1 は、ほかのモジュールの設定も読む。

- `pekko.actor.creation-timeout`：構築での待ちの上限（9.5 節）。
- `pekko.remote.watch-failure-detector.*`：遠隔の監視者（9.4 節）。
- remote の層が受け入れるプロトコルの名前。join するノードの検査に使う（`ClusterDaemon.scala:381-387`）。
- `pekko.cluster.auto-down-unreachable-after`：もう無い。残っていると Pekko は警告し（`Cluster.scala:152-159`）、fraktor も警告する。
- `pekko.management.cluster.bootstrap`：ログの文を選ぶためだけに読む（`ClusterDaemon.scala:487-488`）。

Akka からの移行のためのキー（`ConfigUtil.scala:64-81`）は入れない（D4）。join のときの照合は、`pekko.cluster.downing-provider-class` と `pekko.cluster.split-brain-resolver.active-strategy` を必須にする（`JoinConfigCompatCheckCluster.scala:27-28`、`:38`）。fraktor は、自分のキーを比べる。

### 9.7 M1：JVM と Scala の仕組み

| Pekko の仕組み | JVM か Scala だけのものである理由 | fraktor での相当物 |
|---|---|---|
| `DynamicAccess`：ダウン判定の provider（`DowningProvider.scala:32-40`）、join の検査（`JoinConfigCompatChecker.scala:150-157`）、スケジューラー（`Cluster.scala:183-187`）、障害検知（`:129-144`）、リース（`coordination/.../scaladsl/LeaseProvider.scala:104-117`） | リフレクション | システムの setup に、名前を付けて登録する factory。設定がその名前を指す。知らない名前は、Pekko がクラスの読み込みに失敗する所で失敗にする（3.2 節、9.8 節の 5） |
| `Props(classOf[...], args)`（`ClusterDaemon.scala:270`、`sbr/SplitBrainResolver.scala:50-51`） | コンストラクタのリフレクション | actor を作るクロージャを持つ `Props` |
| `Class` による購読。子のクラスも含む（`Cluster.scala:290-297`、`ClusterEvent.scala:717-735`） | 実行時のクラスのオブジェクトと継承 | event stream の `EventClass`（`crates/actor/kernel/src/kernel/event/event_class.rs:51`）。各イベントが、自分の属するクラスを挙げる |
| JMX の MBean（`ClusterJmx.scala:29-143`、`:148-262`） | JMX は JVM の管理の口である | MBean は作らない。その属性と操作の一覧は下に置く |
| `Serializable`、`@SerialVersionUID`、`@transient` | Java の直列化。クラスタのメッセージは protobuf のシリアライザを使うので（`cluster/src/main/resources/reference.conf:373-380`）、これらは印でしかない | 無し。シリアライザの無いメッセージは失敗する。Java の直列化を切った Pekko と同じである |
| 遅延の値と、バイト列を持つクロージャを使う `GossipEnvelope`（`Gossip.scala:325-347`） | 変わらないメッセージの中に、変わる状態が隠れている | enum：復元したゴシップか、期限の付いたバイト列。復元するのは core daemon である。同じ actor の上で、同じ古さの検査の後に行う点は、Pekko と同じである |
| `ThreadLocalRandom`（`MembershipState.scala:408-419`） | Java のクラスライブラリ | `ExecutionHost::random_u64` (`crates/actor/port/src/execution_host.rs:134`) |
| `System.nanoTime`, `System.currentTimeMillis`, `Deadline` | Java のクラスライブラリ | `Clock::monotonic` (`crates/actor/port/src/clock.rs:33`), `ExecutionHost::wall_clock_millis` (`crates/actor/port/src/execution_host.rs:139`) |
| SHA-1 の `MessageDigest`（`Gossip.scala:299-302`）、`GZIPOutputStream`（`protobuf/ClusterMessageSerializer.scala:129-138`） | Java のクラスライブラリ。Rust の標準ライブラリには、どちらも無い | 9.8 節の 1 と 2 |
| `Cluster` の構築での、`managedBlock` を伴う `Await`（`Cluster.scala:217-230`） | `ForkJoinPool` | 9.8 節の 6 |
| `Runnable` のコールバック（`ClusterDaemon.scala:1768-1813`） | `NonFatal` が受け止める例外 | 箱に入れた `FnOnce`。panic は `ExecutionHost::catch` で受け止めてログに書く。Pekko と同じく、actor の上で、ロックを持たずに走る |
| `MonitorableThreadFactory` を使う専用のスケジューラー（`Cluster.scala:168-205`） | JVM のスレッドの factory | fraktor の `ThreadFactory` の port。スレッドには同じ名前を付ける。4 節の作業が要る |

MBean が出しているもの：

| MBean の属性か操作 | fraktor が出す場所 |
|---|---|
| `getMemberStatus`, `getMembers`, `getUnreachable`, `getLeader` | M1 から `Cluster::state` と `Cluster::self_member`。`fraktor-cluster-management-http` ができれば HTTP でも出す |
| `getClusterStatus`（JSON） | `fraktor-cluster-management-http` の HTTP のエンドポイントだけ。kernel に JSON は入れない |
| `isSingleton`, `isAvailable` | Pekko では、read view の内部のものである。fraktor では、どちらも `Cluster::state` から分かる。公開の API は足さない |
| `join`, `leave`, `down` | M1 から、`Cluster` の同じ名前のメソッド。HTTP は上と同じ |

### 9.8 M1：project owner が決めること（承認済み）

次のものは、Pekko とまったく同じには作れないか、一時的に違う。**project owner は 2026-12-27 に、7 項目すべてを、最後の列のとおりに承認した**（10 節の Q4）。3 列目は理由である。

| # | Pekko の動き | 同じにできない理由 | 決定 |
|---|---|---|---|
| 1 | ゴシップの「見た」の要約は SHA-1 である（`Gossip.scala:299-302`） | kernel に SHA-1 が無く、標準ライブラリにも無い。D4 が自由にしたのは値で、代わりの方法は決めていない | `fraktor-cluster-kernel-domain` に書く 128 ビットのハッシュ。要約はゴシップの全文を省くためだけのもので、衝突しても、`seen` が次に変わるまで収束が遅れるだけである |
| 2 | `Welcome` とゴシップを gzip で圧縮する（`protobuf/ClusterMessageSerializer.scala:100`、`:129-138`） | kernel に gzip が無い。`fraktor-stream-adaptor-deflate` にはあるが、adaptor なので kernel は依存できない | M1 では圧縮せずに送る。形式は自由である（D4）。C10 で大きさを測り、要るなら port の後ろに圧縮を足す |
| 3 | 複数のデータセンター。データセンターの間の送り手は、いつも始まる（`ClusterDaemon.scala:595-598`） | 作ることはできる。シャーディングに早く届くように、M1 から外す | `default` 以外の `self-data-center` は、始めるときに失敗にする。この actor は始めない。Issue を付けた一時的な差分にする |
| 4 | `jmx.enabled` の初期値は `on` である（`cluster/src/main/resources/reference.conf:130`） | JMX が無い（3.2 節） | 2 つのキーを、fraktor の `reference.conf` に入れない。`off` は受け入れ、`on` は、HTTP のエンドポイントを案内して失敗にする |
| 5 | M1 の設定には、値がクラス名のものがある（9.6 節の「登録した名前で対応」） | リフレクション（3.2 節） | 初期値は、登録した短い名前にする。たとえば `phi-accrual`。Pekko のクラス名は、知らない名前として失敗にし、読み替えない |
| 6 | `Cluster` の構築は、最大 20 s 止まり、プールにも知らせる（`Cluster.scala:217-230`） | `blocking()` は `fraktor-actor-adaptor-std` にあり（`crates/actor/adaptor-std/src/thread_pool/managed_blocking.rs:41`）、kernel からは使えない。kernel が得る合図には期限が無く、プールにも知らせない（`crates/actor/adaptor-std/src/condvar/completion_signal.rs:35-38`）。Embassy や Wasm のように文脈が 1 つのホストは、そもそも止まって待てない | C5 より前に、既存の port の合図に期限のある待ちを足し、std の adaptor がそれを `blocking()` の中で行う。そのような合図が無いホストでは、`Cluster` がエラーを返す。M1 が対応するのは、std と Tokio のホストである |
| 7 | クラスタ対応のルーター（`ClusterActorRefProvider.scala:95-156`、`routing/ClusterRouterConfig.scala:404-551`） | #2501 と #455 が要る。シャーディングは使わない | 配置の設定の `cluster.enabled = on` は失敗にする。Issue を付けた一時的な差分にする |

M1 について、ほかに違うと分かっているものは無い。拡張のスケジューラー（4 節）は、この一覧に入れない。Pekko のとおりに作れるもので、まだ無いだけである。

## 10. 決定

D1、D2、D4、D6、D7、D8 は決まっている。D3 と D5 は、この作業には当てはまらない。オーナーは、設計の全体を 2026-12-23 に、D7 と D8 を 2026-12-24 に、Q1〜Q4 を 2026-12-27 に承認した。

### D1. 仮想アクターとシャーディングの関係（決定）

**決定**：最初は Cluster Sharding だけにする。仮想アクターはこの作業に入れない。

- **理由。** 似た API が 2 つあると、利用者は最初から難しい選択を迫られる。coordinator を使わない仮想アクターには、独自の引き継ぎの手順も要る。
- **改めて考えるとき。** Cluster Sharding では足りない、実際の用途が出たとき。
- **この設計への条件。** 後で仮想アクターをシャーディングの上に載せられるようにしておく。`fraktor-cluster-sharding-typed` が `EntityTypeKey`、`EntityRef`、`init` を Pekko の定義どおりに移植し、公開のままにしていて、後の crate が依存できることで確かめる。そのための port、crate、型を、いま足すことはしない。

比べた選択肢は[付録](#付録仮想アクター先送り)にまとめた。

### D2. 分散データ（決定）

**決定**：Pekko に従う。

- `distributed-data` は、独立した crate のまとまりにする。シャーディングと cluster typed より先に作り、次のマイルストーンに要る CRDT から始める。M2 で `LWWRegister`、M3 で `ORSet`、`ORMap`、`ORMultiMap`、エンティティの記憶（Q2）で `GSet` である。
- シャーディングは、Pekko と同じく、既定で `state-store-mode = ddata` を使う（`cluster-sharding/src/main/resources/reference.conf:267`）。
- `StateStorePort` は置かない。

**理由。** Pekko のコードに答えがあるところでは、fraktor はそれに従う。Pekko のシャーディングと cluster typed のモジュールは、どちらも `distributed-data` に依存する（2 節）。

**選ばなかった案。** 分散データをすべて段階 1 に入れると、それを必要としないメンバー管理が遅れる。先に `StateStorePort` を置くと Pekko と違ってしまう。それに、`ClusterReceptionist` にはいずれにせよ `ORMultiMap` が要る。

### D3. grain の実行の契約（対象外）

この作業には当てはまらない。grain は仮想アクターのことで、仮想アクターは先送りしている（D1）。どのマイルストーンも止めない。

### D4. Pekko のノードと一緒の 1 つのクラスタ（決定）

**決定**：対応しない。fraktor のクラスタには fraktor のノードだけが入る。JVM 上の Pekko のノードがそこに入ることにも、fraktor のノードが Pekko のクラスタに入ることにも対応しない。

これで自由になるのは、クラスタのメッセージの形式だけである。

| もう要らないもの | Pekko v2.0.0 のままにするもの |
|---|---|
| クラスタのモジュールのメッセージの、Pekko と同じバイト列、serializer の id、manifest。下に述べるとおり、違うものでなければならない | どのメッセージがあり、いつ送られ、何を起こすか |
| ゴシップの digest（`Gossip.scala:299-302`）のような、Pekko と同じ値のハッシュ。fraktor のすべてのノードでは、やはり等しくなければならない | 利用者に見えるハッシュ。エンティティのシャード（`ShardRegion.scala:172`）と、Kafka に合わせた Murmur2 の extractor（`Murmur2MessageExtractor.scala:25`） |
| 移行中に Akka のノードを入れること（`ClusterDaemon.scala:653-673`） | host、port、符号付きの `uid` によるメンバーの順序（6.1 節）、リーダーの選び方、年齢の順序、状態の遷移、ゴシップ、ダウン判定、シングルトン、分散データ、シャーディング、引き渡し |
| 1 つのクラスタに本物の Pekko のノードを入れる試験 | 移植した Pekko の Spec と、protocol、システム名、設定についての参加の検査 |

remote の層は変わらない。Pekko とワイヤ互換のままなので（[remote-port-plan.md](remote-port-plan.md) の判断点 2 の案 2A）、fraktor のシステムと Pekko のシステムは、これまでどおりふつうのメッセージをやり取りできる。

**メッセージの形式。** クラスタのメッセージには、Pekko のノードが読めない形式を使う。Pekko のクラスタのモジュールが登録している serializer の id と manifest は使い回さない。fraktor のシステムが protocol 名に `pekko` を使い、システム名も同じだと、Pekko と同じ形式では、2 種類のノードが互いのメッセージで動いてしまうからである。

- Pekko のノードが、fraktor のクラスタのメンバーになりうる。直接の `Join` が確かめるのは、相手のノードの protocol とシステム名だけである（`ClusterDaemon.scala:863-872`）。そのメンバーは、ダウン判定でも、最古のノードを選ぶときにも、数に入ってしまう。
- fraktor のノードが、Pekko の seed node のクラスタの拡張を止めうる。Pekko は、受け取った `InitJoin` から、有無を確かめずに `pekko.cluster.downing-provider-class` を読む（`JoinConfigCompatCheckCluster.scala:40-41`）。core daemon で例外が起きると、拡張が止まる（`ClusterDaemon.scala:308-316`）。fraktor がこのキーを送らないと、これが起きる。fraktor の側の検査では防げない。コードを読んだ結果で、実行はしていない。

古い id と manifest の下で新しいバイト列を使うだけでは足りない。Pekko がメッセージを捨てるのは、読み取りに失敗したときだけだからである。避ける id は、5（`cluster`）、9、14、15（`cluster-tools`）、11、12（`distributed-data`）、13（`cluster-sharding`）、28、36（`cluster-typed`）、25（`cluster-sharding-typed`）、10（`cluster-metrics`）である。各モジュールの `reference.conf` の `serialization-identifiers` による。Pekko はさらに、0〜40 の id をすべて自分用に予約している（`actor/.../serialization/Serializer.scala:60`）。

残りは段階 1 の設計で決める。メッセージの符号化の方法と、id の値である。id は 0〜40 の範囲の外から選ぶ。ローリングアップデート（6.4 節）では 1 つのクラスタで 2 つのリリースが動くので、形式は fraktor のリリースの間でも互換でなければならない。

**Pekko のノードが誤って入ろうとしたら何が起きるか。** コードを読んだ結果である。実行はしていない。

- **既定の protocol 名では、join は届かない。** fraktor は `fraktor` を使う。Pekko の設定で使えるのは `pekko` と `akka` だけである（`RemoteSettings.scala:206-229`）。
  - Pekko から fraktor へ。seed node が `fraktor://` だと、Pekko はこの protocol の参照を作れないので、何も送られない（`RemoteActorRefProvider.scala:524-541`、`:733-744`）。seed node が `pekko://` だと、fraktor の remote の kernel のハンドシェイクがその名前を断る（`crates/remote/kernel/src/kernel/association/association_registry.rs:216-222`）。Pekko のノードは、入れなかったことをログに出して、また試す（`SeedNodeProcess.scala:317-326`）。
  - fraktor から Pekko へ。アドレスが `pekko://` だと、`Cluster.join` が、何も送らないうちに protocol を断る（`ClusterDaemon.scala:775-780`、これから移植する）。seed node には、この検査より前に接触する。そのとき Pekko のノードは、自分のアドレスだけを比べるのでハンドシェイクを受け入れるが（`Handshake.scala:282-289`）、fraktor の remote の kernel は、`pekko` のアドレスからの答えを断る（`association_registry.rs:243-253`）。アドレスが `fraktor://` だと、Pekko のノードは警告を出してハンドシェイクを捨てる（`Handshake.scala:289-301`）。
- **fraktor のシステムを `pekko` の protocol に設定すると、メッセージの形式が両者を分ける。** remote の層は Pekko との互換のためにこの設定を許しており、そのときハンドシェイクは成功する。Pekko のクラスタは、remote の層が受け入れる名前と protocol を比べるので（`ClusterDaemon.scala:381-387`、`:863-867`）、この検査は join を断らない。しかし、どちらの側も相手のクラスタのメッセージを読めない。Pekko はエラーをログに出して捨て（`remote/artery/Codecs.scala:694-705`）、fraktor も同じようにし、入ろうとするノードは試し続ける。

**追加の検査は無い。** Pekko に無い検査を、fraktor がこのために足すことはしない。メッセージの形式があるので、要らない。

### D5. 1 つの grain の二重の起動をどこまで強く防ぐか（対象外）

この作業には当てはまらない。grain は仮想アクターのことで、仮想アクターは先送りしている（D1）。どのマイルストーンも止めない。シャーディングが保証することは 7 節に書いた。

### D6. Apache Pekko Management の参照（決定）

**決定**：Apache Pekko Management v2.0.0 の文書、ソースコード、試験を、クラスタの管理の crate に限って、参考資料として認める。オーナーが 2026-12-23 に承認した。

- **crate。** `fraktor-cluster-management-*` と `fraktor-discovery-adaptor-kubernetes`。
- **ライセンス。** Apache-2.0。この版の `LICENSE` と `NOTICE` のファイルに、GPL 系のコードは無い。
- **含まないもの。** ほかの crate と、Pekko Management が依存するほかのプロジェクト。Pekko HTTP については、別に決めた（D7）。リースを使うダウン判定の戦略のための Kubernetes の `Lease` には、別の承認が要る。`Lease` は `fraktor-coordination` のものだからである。
- **決まりの場所。** [移植と設計](../guides/porting-and-design.ja.md#9-gpl-系のコードと依存を入れない)の 9 節。#2522 が 2026-12-23 にマージされ、いま効いている。Pekko Management から翻案したコードを最初に足す変更で、そのプロジェクトの `NOTICE` をこのリポジトリの `NOTICE` に加えることも、そこで決めている。

Proto.Actor についての同じ問いは、仮想アクターとともに先送りしている（D1）。

### D7. Pekko HTTP（決定）

**決定**：Apache Pekko HTTP v2.0.1 のソースコードを読み、fraktor の stream の上に移植してよい。オーナーが 2026-12-24 に承認した。

- **場所。** #2694 の crate。管理の crate はそれを使い、自分では Pekko HTTP を移植しない。
- **ライセンス。** Apache-2.0。
- **含まないもの。** Pekko Management と Pekko HTTP が依存する、ほかのプロジェクト。
- **決まりの場所。** #2694 が、移植の手引きの 9 節に足す。まだ入っていない。

### D8. LMDB（決定）

**決定**：LMDB を依存に入れてよい。Pekko で、分散データの既定の永続の保存先になっているものである（`distributed-data/src/main/resources/reference.conf:115`）。ライセンスは OpenLDAP Public License 2.8 である。オーナーが 2026-12-24 に、次の条件で承認した。

- 直接依存するのは、データをディスクに保存する crate だけにする。これは独立した crate にし、分散データのバンドルがそれをつなぐ（2 節）。
- ライセンスの文を同梱する。
- `deny.toml` への追加は、その crate を実装する pull request で行う。Rust の包みの crate は、自分のライセンスだけを名乗り、中にある LMDB のコードのライセンスを名乗らないことがある。そのため、`cargo deny` は OpenLDAP のライセンスを自分では見つけないかもしれない。

時期は Q2 に従う。永続の保存先は、エンティティの記憶と一緒に、M3 のすぐ後に作る。

### Q1. 実装の開始（決定）

**決定**：remote の層を必要としない部分を、いま始める。オーナーが 2026-12-27 に承認した。

- **いま始めるもの（レーン A）。** C0〜C3、S2、S4。`fraktor-coordination`、`fraktor-cluster-kernel-domain`、`fraktor-distributed-data-kernel-domain`、`fraktor-cluster-sharding-kernel-domain` である。
- **待つもの（レーン B）。** C4 以降の、kernel のスライスすべて。#2804 と、9.3〜9.7 節についてのオーナーの改めての承認を待つ。9.8 節の項目は承認済みである（Q4）。
- **理由。** 始める部分は純粋な判断で、証明が最も要る所である。remote の層が変わっても、ほとんど影響を受けない。

### Q2. エンティティの記憶（決定）

**決定**：`remember-entities` と LMDB の永続の保存先は、M3 のすぐ後のマイルストーンにする。オーナーが 2026-12-27 に承認した。

- **それまでは、** `remember-entities = on` は、設定の名前を示すエラーで、開始を失敗させる。この設定を足すスライス（S7）が、これを一時的な差分として、開いた Issue とともに `docs/pekko-differences/` に記録する。
- **既定の動きは変わらない。** Pekko の初期値は `off` である（`cluster-sharding/src/main/resources/reference.conf:26`）。そのとき、シャーディングの `Replicator` に永続のキーは無い（`ClusterSharding.scala:739-748`）。
- **D2 と D8 はそのままである。** ここで決めたのは時期だけである。

### Q3. クラスタの kernel での config の構文解析器（決定）

**決定**：`fraktor-cluster-kernel` は `fraktor-config-kernel` に依存してよい。どの kernel も config の crate に依存しないという規則への、#3101 に続く 2 つ目の例外である。オーナーが 2026-12-27 に承認した。

- **範囲。** この 1 本の依存だけで、種類は normal である。dev や build の依存、ほかの config の crate、ほかの kernel、すべての domain と port の crate は、これまでどおり拒む（[config-hocon-architecture.ja.md](config-hocon-architecture.ja.md) の 2.2 節）。
- **理由。** ノードは join のときに、照合する部分の `Config` を送り合う（`protobuf/ClusterMessageSerializer.scala:267-281`）。利用者が書く検査は、2 つの `Config` を受け取る（`JoinConfigCompatChecker.scala:40`）。値は、構文解析器が読んだとおりに比べる（`:84`）。

### Q4. M1 での Pekko との違い（決定）

**決定**：9.8 節の 7 項目を、そこでの推奨のとおりにすべて承認する。オーナーが 2026-12-27 に承認した。

- **記録。** 項目を作るスライスが、`docs/pekko-differences/` に記録を足す。契約に違いが現れるときは、`CAUTION` の注記も足す。3 と 7 は一時的な差分で、開いた Issue が要る。
- **5 が最初である。** `fraktor-coordination`（C1）は、リースの実装を登録した名前で見つけ、型の付いた設定を受け取る。記録は [884-lease-registered-name.yaml](../pekko-differences/884-lease-registered-name.yaml) にある。

## 11. 範囲の外

- クラスタのモジュールの製品のコード。
- 仮想アクターと、D3、D5（D1 を参照）。
- 4 節のつなぎ目。そこに挙げた Issue で追う。
- `cluster-metrics`。
- Apache Pekko のノードが入るクラスタ（D4）。
- 2 節で予定していない、Pekko Management のモジュール。
- `fraktor-edge`（#2062）。

## 付録：仮想アクター（先送り）

後で決めるときのために、比較を残しておく。ここにあるものは、何も予定していない。

| | 形 A：クラスタの上に直接 | 形 B：シャーディングにかぶせる窓口 | 形 C：独自の crate、最初は下にシャーディング |
|---|---|---|---|
| 新しい引き継ぎの手順 | 要る | 要らない | 最初は要らない |
| 1 つの識別子の二重の起動 | ノードの出入りの間と、分断の間に起こりうる | シャーディングと同じ（7 節） | 最初はシャーディングと同じ |
| coordinator | 無い。そのため、何もそれを待たない | シャーディングと同じ | 最初はシャーディングと同じ |
| 呼び手に見えるもの | 識別子だけ | シャーディングの設定が漏れることがある | 識別子だけ |

- **手元の見方をハッシュするだけでは足りない理由。** D が入る途中で、B にはもう `Up` に見え、C にはまだ見えないことがある。すると、B は D に、C は古い持ち主に送り、同じ識別子が両方で動く。
- **向き不向き。** シャーディングは、注文や在庫のように、二重に動いてはならない仕事に向く。coordinator の無い配置は、セッションやキャッシュのように、まれな重複を許せる仕事に向く。版の付いた書き込みは、保存した状態を守るが、支払いのような、保存先の外への作用は守らない。
- **クラスタの大きさは基準にならない。** シャーディングは、すべてのメッセージを coordinator に通すわけではない。
- **小さな場合。** 状態を持つ actor がわずかなら、Pekko はクラスタシングルトンを勧めている（`cluster-sharding.md:33-35`）。
