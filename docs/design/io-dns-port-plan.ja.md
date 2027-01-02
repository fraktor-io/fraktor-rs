# DNS の Pekko v2.0.0 互換実装計画

[English](./io-dns-port-plan.md) | 日本語

[Issue #1758][issue-dns] の対象は、`IO(Dns)` から A・AAAA・SRV を解決し、結果をキャッシュする経路である。Pekko の非同期リゾルバを既存の DNS 設定・ワイヤ形式に接続する。キャッシュと解決順序の判定は `no_std` のドメインに置き、アクターとソケットの実行経路は後続の Wave でつなぐ。

着手の時期と段の順は設計裁定（オーナー承認、2026-12-11）に従う。classic の `IO(Tcp)`・`IO(Udp)` は Pekko v2.0.0 でも非推奨ではない正式 API のため `do_not_port` にせず、台帳では `unported` のまま保持し、**`stream`・`remote`・`Serialization`（#1759）の後段**で計画管理する。本計画でも、TCP（[#1756][issue-tcp]）を使う Wave 3、UDP（[#1757][issue-udp]）を使う Wave 4、および両アダプターを統合して公開する Wave 6 は `stream`・`remote`・`Serialization`（#1759）の後段で #1756・#1757 に続いて進める。Wave 1 のキャッシュ、Wave 2 のリゾルバ、Wave 5 の既定 ID 生成器は IO 実装に依存しないため先行して個別検証できるが、#1758 全体の完了は #1756・#1757 の後段となる。各 PR の受け入れ条件は[段階 PR](#段階-pr)に記す。

原典は Apache Pekko v2.0.0（`9fbd2283b1cf701c90a1223bf621942c191db61f`）。原典の Scala パスは [本体 `org/apache/pekko/io`][pekko-io] と [actor-tests の同ディレクトリ][pekko-specs] を起点に、fraktor のパスはリポジトリルートを起点に示す。現行コードの確認時点は `141bb06048e6570f5e6be733734b5283e1313f60`。

## 既存の DNS 基盤

| 配置と現行コード | そのまま使う責務 | 後続で実装する部分 |
|---|---|---|
| `crates/actor/port/src/dns/host_dns_configuration.rs:43–54`、`resolv_conf/parser.rs:38–104`、`nameserver_address_parser.rs:66–73` | `HostDnsConfiguration` の `name_servers`・`resolv_conf`、`ResolvConf`、数値アドレスとポートの解析 | #1756・#1757 の TCP・UDP の port を利用する。DNS 用のソケット port の追加は 0 件。 |
| `crates/actor/port/src/time.rs:31–34`、`id/id_generator.rs:32–35`、`id/id_generator_policy.rs:31–45` | `Clock::monotonic`、`IdGenerator::next_id`、3 種の ID ポリシー | 署名付き `i16` とワイヤ上の `u16` は同じ 16 ビットとして境界で変換する。ID の予約と解放はリゾルバが担当する。 |
| `crates/actor/kernel/src/kernel/io/dns/dns_settings_values.rs:51–104`、`dns_settings_config.rs:49–77`、`cache_policy.rs:19–33`、`ttl.rs:27–53` | フィールドなしの `DnsSettings` はアドレス解析のまま使う。`DnsSettingsValues` は型付き設定とホスト情報を解決し、`CachePolicy`・`Ttl` は設定値として使う。 | 拡張のディスパッチャー、プロバイダー選択、cleanup 間隔、デプロイ設定を `DnsExt` 側の設定に持つ。TTL の順序と期限判定をドメインに置く。 |
| `crates/actor/kernel/src/kernel/io/dns/message.rs:31–99`、`message_flags.rs:40–89`、`question.rs:30–65`、`domain_name.rs:46–123`、`resource_record.rs:32–105` | `Message::parse`、TC フラグ、名前圧縮の読取り、`RecordType`・`RecordClass` とその数値コード、TTL、RDATA のバイト列 | 問い合わせの書込み、質問の照合、応答コードの判定、A・AAAA・CNAME・SRV の RDATA の型付けが要る。既存の raw `Message`・`ResourceRecord` の公開メソッドと試験を維持する。 |
| `crates/actor/adaptor-std/src/dns/system_host_dns_configuration.rs:79–159`、`id/random_id_generator.rs:63–98`、`time.rs:30–51`、`scheduler.rs:41–61` | `/etc/resolv.conf` と Windows IP Helper、`SystemClock`、`RevolverSchedulerDriver`、`ThreadLocalRandom` と `SecureRandom` | `EnhancedDoubleHashRandom` は Wave 5 で実装済み。Pekko の `async-dns` の既定はこのポリシー。 [原典 `reference.conf:1276–1282`][config-id] |
| `crates/actor/adaptor-tokio/src/time.rs:39–57`、`scheduler.rs:46–96`、`Cargo.toml:12–14` | `TokioClock` と `TokioTickDriver`。TCP・UDP ソケットは #1756・#1757 の adaptor を利用する。 | 合成時に std のホスト設定・ID 生成器と組み合わせる。DNS 固有実装は 0 件。 |

## 配置と公開契約

依存は `kernel → kernel-domain`、`kernel → port`、`adaptor-std → port`、`adaptor-tokio → port`。合成は `fraktor-actor` の既存の実行環境構築側で行い、カーネルには接続済みの port と型付き設定を渡す。`kernel-domain` は他の crate に依存せず、`port` と `kernel` とともに `no_std` を保つ。kernel の共有参照は `kernel::sync::{Arc, Weak}` を使う。根拠は `crates/actor/kernel/Cargo.toml:28–30`、`crates/actor/domain/src/lib.rs:17–26`、両 adaptor の `Cargo.toml:12–15` と [構造規約](../guides/coding-rules.ja.md)。

| クレート | 予定する配置 | 原典と責務 |
|---|---|---|
| `fraktor-actor-port` | `src/dns/`、`src/time.rs`、`src/id/`、#1756・#1757 の IO port | 既存のホスト設定・単調時計・ID 供給と、ソケット実装が満たす TCP・UDP の契約。 |
| `fraktor-actor-domain` | `src/dns/cache.rs`、`resolution.rs`、`exchange.rs`、`request_ids.rs`、`tcp_frame.rs` と各責務の子モジュール | `SimpleDnsCache.Cache`・期限判定、`CachePolicyIsOrdered`、候補名とフェイルオーバ、応答・TC の採否、ID の予約状態、TCP フレーム境界。型と遷移は後述。 |
| `fraktor-actor-kernel` | `src/kernel/io/dns.rs` の `Dns`、`dns/protocol.rs` と `protocol/`、`dns/records.rs` と `records/`、`dns/extension.rs` と `extension/` | `Dns`・`DnsExt`・拡張の `Settings`、`DnsProtocol.Resolve`・`Resolved`・`RequestType`、`IpVersionSelector`、レコードの型付けとアドレス選択。 [原典 `Dns.scala:36–179`][dns-api] [原典 `dns/DnsProtocol.scala:39–126`][dns-protocol] |
| `fraktor-actor-kernel` | `src/kernel/io/dns/cache/` の `SimpleDnsCache` と `PeriodicCacheCleanup`、`dns/provider/` の `DnsProvider` と `AsyncDnsProvider`、`dns/dispatch/` の `SimpleDnsDispatch`・`AsyncDnsDispatch` | `SimpleDnsManager` と `AsyncDnsManager` のルーティング・定期掃除・`GetCache`。型付き provider が cache と `Props` を組み立てる。 [原典 `SimpleDnsManager.scala:25–63`][simple-manager] [原典 `DnsProvider.scala:26–45`][provider] [原典 `dns/internal/AsyncDnsProvider.scala:27–30`][async-provider] [原典 `dns/internal/AsyncDnsManager.scala:39–109`][async-manager] |
| `fraktor-actor-kernel` | `src/kernel/io/dns/resolver/` の `AsyncDnsResolver`・`DnsResolutionActor`・`ResolutionAnswer`・`RequestIdInjector`・`TcpDnsClient`、`dns/client/` の `DnsClient` と非公開の質問・応答メッセージ | 同じキーの待ち手の集約、問い合わせごとの進行、UDP バインド・TCP フォールバック、停止・再起動時の後始末。 [原典 `dns/internal/AsyncDnsResolver.scala:90–150,183–458`][resolver] [原典 `dns/internal/DnsClient.scala:35–55,61–260`][udp-client] [原典 `dns/internal/TcpDnsClient.scala:29–117`][tcp-client] |
| `fraktor-actor-adaptor-std` | `src/dns/` と `src/id/random_id_generator.rs`、`src/id/enhanced_double_hash_generator.rs` | OS 設定と OS 由来の乱数・シード、std の IO を束ねる。既定の ID 生成だけを追加し、既存の 2 ポリシーと `IdGenerator` の契約を保つ。 [原典 `dns/IdGenerator.scala:55–93`][id-generator] |
| `fraktor-actor-adaptor-tokio` | 既存の `src/time.rs`・`src/scheduler.rs`、#1756・#1757 の IO モジュール | Tokio の時刻・待機・ソケットを供給する。合成側が std の DNS 設定と ID 生成器を渡す。 |

新しい型は 1 型 1 ファイル、再エクスポート追加は 0 件とする。公開型は役割のある子を持つモジュールで直接定義する。例として `protocol.rs` に `Resolve` を定義し、`protocol/resolved.rs` に `Resolved` とアドレス選択の子モジュール、`protocol/request_type.rs` に `RequestType` と質問種別の列挙を行う子モジュールを置く。内部型の末端モジュールは可視性なしの `mod` で宣言し、必要な利用箇所を親またはその子に置く。`Manager` に対応する型名は `ambiguous-suffix` に合わせて `Dispatch` とする。実装時に `syn checker` と `scripts/pub_api_diff.py` で、既存の DNS 型のパスと API を確認する。 [モジュール規約](../../tools/syn-check/notes/module-wiring.md)

### 拡張の起動と応答

- `Dns` は `ExtensionId` を実装し、`register_extension` で ActorSystem ごとに `DnsExt` を一つ作る。`IO` 共通基盤から取得できるマネージャーはローカルのシステムアクター `IO-DNS` とする。`DnsExt` がキャッシュを一つ作り、マネージャーとルート先が同じ参照を持つ。ホスト設定は合成時に `DnsSettingsValues` へ解決済みにし、`HostDnsConfiguration` 自体を actor の Props に持ち込まない。内部の `load_async_dns(name)` は拡張ごとに同名を一つに保ち、既存マネージャーと独立した設定・キャッシュを使う。名前の予約と生成は ActorSystem 登録時の可変参照で直列化する。 [原典 `Dns.scala:80–165`][dns-api] [原典 `IO.scala:24–36`][io-apply] [fraktor `actor_system_extensions.rs:66–116`](../../crates/actor/kernel/src/kernel/actor/actor_system/extensions.rs#L66-L116)
- `cached(&Resolve)` は即時に `Option<Resolved>`、`resolve` はヒットならその値を返し、ミスなら送信者付きで `Resolve` を配送して `None` を返す。アクターに直接送った場合は、ヒットも送信者への返信になる。成功の `Resolved` は解決名・answer・additional を持つ。回復可能な失敗は型付きのエラーを既存の actor `Status` の失敗に載せる。`Resolve` の既定は IPv4・IPv6 の両方。アドレス選択は先頭の IPv4 を優先し、反対の優先順を型付き設定で選べる。該当アドレスが無ければ `address` は型付きエラーを返す。 [原典 `Dns.scala:36–67,173–183`][dns-api] [原典 `dns/DnsProtocol.scala:41–71,88–126`][dns-protocol]
- `SimpleDnsDispatch` は provider の Props を `FromConfig` で起動し、送信者を保って `Resolve` を転送する。`AsyncDnsDispatch` は `GetCache` に拡張と同じキャッシュ参照を返す。掃除できるキャッシュには `TimerScheduler::start_timer_with_fixed_delay` を使い、初回も設定間隔後に実行する。停止・再起動ではタイマーの世代を失効させる。`FromConfig` の起動にはデプロイ設定が必要なので、`IO-DNS/async-dns` の既定に round-robin の 1 ルート先と非有界メールボックスを登録する。ディスパッチャーは #1511 の `INTERNAL_DISPATCHER_ID`。 [原典 `reference.conf:350–367`][config-router] [原典 `SimpleDnsManager.scala:32–63`][simple-manager] [原典 `dns/internal/AsyncDnsManager.scala:75–109`][async-manager] [fraktor `from_config.rs:23–32`](../../crates/actor/kernel/src/kernel/routing/router_config/from_config.rs#L23-L32) [fraktor `dispatchers.rs:38`](../../crates/actor/kernel/src/kernel/dispatch/dispatchers.rs#L38)

### 既定値と Pekko 互換（エスカレーション論点）

Pekko の resolver 既定は `inet-address` である（`reference.conf:1202`）。「resolver の既定 `inet-address` を未対応エラーにする案」は採らない（Pekko の既定と結果が変わるため）。既定のまま `IO(Dns)` を呼んだときに名前解決が成立する互換経路（`InetAddressDnsProvider`・`InetAddressDnsResolver` 相当）を前提とし、`SimpleDnsDispatch` は転送・掃除の契約として実装して制御した provider で検証する。`no_std` 環境などホストの同期名前解決を持たない構成で `inet-address` の互換を保てない点が残る場合は、選択肢ではなく「エスカレーション論点」として扱う（根拠：`reference.conf:1192–1225`・`InetAddressDnsResolver.scala:110–122`）。 [原典 `reference.conf:1192–1225`][config-provider] [原典 `InetAddressDnsResolver.scala:110–122`][inet-resolver] [移植規約 §2](../guides/porting-and-design.ja.md)

`async-dns` 内の既定は positive TTL `forever`（answer の最小 TTL を上限なしで使う）、negative TTL `never`、`nameservers`・`search-domains`・`ndots` は `default`、問い合わせのタイムアウトは `5s`、cleanup は `120s`、ID は `enhanced-double-hash-random`。ホストからネームサーバを読めなければ `DnsSettingsValues::new` の既存エラーを返す。組込みと決定論的試験では数値アドレスとテスト用の時計・ID 生成器を注入する。 [原典 `reference.conf:1224–1282`][config-async] [原典 `dns/DnsSettings.scala:61–85,109–166`][dns-settings]

## 純粋判定とアクターの状態

カーネルは時刻・受信バイト列・ID の候補を値にしてドメインへ渡し、判定結果からソケット操作・タイマー・返信を実行する。`kernel-domain` の値に `ActorRef`、ポートの trait object、ロックは入らない。既存の公開 `CachePolicy`・`Ttl` や IO メッセージの型には依存せず、判定に必要な値だけ受け取る。

### キャッシュ

- キーは元の名前と `RequestType` の組。`Resolved.name` は問い合わせに成功した候補名を持てる。answer が空でなければ `min(positive policy, answer の全 TTL)` を採用する。順序は `Never < Ttl(短い順) < Forever`。ワイヤの TTL 0 は `Never` に対応させる。additional の TTL は比較に入らない。空の成功は negative policy が `Never` 以外なら格納する。タイムアウトや全サーバ失敗で返すエラーについて、キャッシュへの書込みは 0 件。 [原典 `dns/internal/package.scala:35–47`][cache-order] [原典 `dns/internal/AsyncDnsResolver.scala:135–150`][resolver-cache] [原典 `dns/CachePolicy.scala:45–70`][cache-policy]
- `CacheLifetime` は `Never`・有限・無期限の順序、期限の算出と生存判定を持つ。時計はキャッシュ構築時を基準にし、経過時刻と有限 TTL をそれぞれミリ秒に切り捨てる。有限期限は広い整数で加算し、`now < deadline` のときだけヒットする。有限 TTL の 1ms 未満は現在時刻に失効する。`Never` で同じキーを上書きすると、前の値へのヒットも消える。 [原典 `SimpleDnsCache.scala:45–55,90–105,122–123`][cache]
- カーネルが値と期限の索引を一緒に更新する。索引は原典と同じく期限だけの昇順とし、期限ごとに最初のキーを持つ。上書きしても古い索引項目は残る。`CacheDeadline` の期限判定を使って掃除対象を先頭から取り出し、削除前に現在の期限を照合する。同じ期限を持つ 2 つ目のキーは掃除で見つからず、その値は上書きされるまで残る。その場合も `cached` は期限以後に `None` を返す。等しい期限と上書きは Quint モデルと負の対照で確認する。 [原典 `SimpleDnsCache.scala:86–140`][cache-sweep]
- `LockCell::with` はキャッシュ値と索引の操作だけを囲う。時計の呼出しはロックの外で行い、取り出した参照の解放もロック外とする。`get` はその操作で取得した時刻を使う。アクターの待ち手や任意の callback をキャッシュに保存する箇所は 0 件。 [fraktor `lock_cell.rs:118–147`](../../crates/actor/kernel/src/kernel/sync/lock_cell.rs#L118-L147)

### 候補名と問い合わせの進行

1. `AsyncDnsResolver` はキャッシュを確認し、数値 IP と `localhost` の短絡を処理する。数値 IP は問い合わせ 0 件で原典の `effectivelyForever`（`i32::MAX` 秒）のレコードを返す。IPv4 の形に合う不正な数値は失敗にする。`localhost` は両方指定・IPv4 のみ・IPv6 のみのキーを初期化する。原典は IPv6 のみの `localhost` にも `ARecord` を使うため、ローカル生成の A 値は両 IP ファミリーを表現できるようにする。ゾーン付き IPv6・IPv4 射影・先頭ゼロ・大小文字の境界は原典と比較して決める。 [原典 `dns/internal/AsyncDnsResolver.scala:57–76,98–119,161–175`][resolver-shortcut]
2. 同じキーが処理中なら待ち手のリストに追加する。ミスの最初の一件だけで `DnsResolutionActor` を作る。`SearchPlan` は `name.search-domain` を設定順で並べ、`dot_count >= ndots` なら元の名前を先頭、下回れば末尾に置く。各候補名を `Locale.ROOT` 相当で小文字化する。空の search リストは元の名前一件になる。候補の重複と入力の末尾ドットは原典の展開規則で扱う。明示設定の負の `ndots` は既存設定で拒否し、ホスト由来の値は既存の `DnsSettingsValues::ndots` から受け取って符号付きのまま比較する。 [原典 `dns/internal/AsyncDnsResolver.scala:120–132,349–369`][resolver-search] [fraktor `ndots_setting.rs:59–64`](../../crates/actor/kernel/src/kernel/io/dns/settings/ndots_setting.rs#L59-L64)
3. `ResolutionCursor` は現在のサーバ・候補を所有する。空の正常応答なら同じサーバの次候補を試し、候補が尽きた場合は空の成功を返す。失敗・タイムアウトなら次サーバの最初の候補から始め、サーバが尽きたら `ResolveFailed` を返す。空のクライアント一覧も同じ失敗になる。 [原典 `dns/internal/AsyncDnsResolver.scala:125–131,337–369,377–425`][resolver-failover]
4. 各試行で選択された A・AAAA を並行に送り、両方指定なら両方の成功を要求して A→AAAA の順で answer と additional を結合する。A が先に失敗した場合は AAAA の完了を待たずに次サーバへ進める。AAAA が先に失敗した場合は A の結果で結合が進むまで待つ。他方の ID の後処理は `RequestIdInjector` が続ける。SRV は一問を送り、返された additional も結果に含める。両方とも `false` の IP リクエストは問い合わせ 0 件。 [原典 `dns/internal/AsyncDnsResolver.scala:428–458`][resolver-family]
5. 結果は元のキー・解決の世代と照合する。成功時はキャッシュを更新し、待ち手を表から取り出してから、各リクエストに一回応答する。失敗時にも取り出すので同じキーで再試行できる。別世代の遅着応答は待ち手を消さない。 [原典 `dns/internal/AsyncDnsResolver.scala:135–150,371–375,423–425`][resolver-cache]

### トランザクション ID

`RequestIds` は一つのリゾルバ内の予約を管理する。`RequestIdInjector` が `IdGenerator` を呼び、空いている ID だけを予約してから質問を送る。生成失敗と、一回の割当てで 65,536 回候補を引いても空き ID を取れない場合は失敗になる。クライアントから `DuplicateId` が来た場合、元の ID は予約したまま別の ID で同じ質問を送り、新しい `resolve-timeout` を開始する。正常応答で予約を解放する。タイムアウト・送信失敗・予期しない返信では結果を通知した後に `DropRequest` を送り、対応する `Dropped` を受けてから解放する。確認が得られない ID はリゾルバの生存中は予約を続ける。 [原典 `dns/internal/AsyncDnsResolver.scala:224–305`][resolver-id]

予約と応答の相関にはローカルの世代・質問トークンも持たせる。古い drop 確認・タイマー・配送済みの応答は、新しい予約の解放条件を満たさない。世代はネットワークに載らないため、同じ送信元・ID・質問を持つパケット同士は、ワイヤ上では同じ候補になる。送受信の照合条件は以下の原典の分岐を使う。

### UDP・TCP とワイヤ形式

| 状態または入力 | カーネルで観測できる操作 | 根拠 |
|---|---|---|
| UDP クライアントの起動 | ネームサーバごとに `IO(Udp)` でローカルのポート 0 に bind。原典はプロトコルファミリー指定なしの `DatagramChannel.open()` に `0.0.0.0:0` を渡す（IPv6 ネームサーバ時に宛先ファミリーへ合わせるかは[エスカレーション論点](#オーナー判断が要る論点とエスカレーション論点)で扱い、この PR では決めない）。`Bound` まで質問を stash し、その後受信順に送る。終了時は unbind し、TCP の子も停止する。 | `dns/internal/DnsClient.scala:61–93,201–211` [原典][udp-client]、`Inet.scala:102` [原典][inet-datagram] |
| 質問・送信失敗・`DropRequest` | A・AAAA・SRV をそれぞれ class IN で作る。ID が使用中なら `DuplicateId` を返し、元の質問を保持する。送信失敗・drop は保存した質問と照合する。drop は一致または ID 不在なら `Dropped`、ID 一致かつ質問不一致なら既存要求を保持する。 | `dns/internal/DnsClient.scala:100–158,213–241` [原典][udp-client] |
| UDP 受信 | ネームサーバの IP とポートを確認する。`ExchangeDecision` は、現在の ID と TC の有無に基づき、破棄・応答候補・TCP フォールバックを返す。非 TC は質問リストの長さと内容を照合する。名前順にそろえ、比較時は末尾ドットを許容し、型・クラスも確認する。 | `dns/internal/DnsClient.scala:159–199,223–249` [原典][udp-client]、`dns/internal/Question.scala:32–40` [原典][question] |
| UDP の TC=1、元の質問あり | 遅延生成した `TcpDnsClient` に保存済みの問い合わせを渡す。TC が切った質問欄を照合条件に入れず、送信元と ID で選ぶ。UDP 側の保留は維持し、同じ問い合わせに来た最初の受理可能な応答・失敗・drop で確定する。TCP フォールバックの間も元の問い合わせのタイマーが進む。 | `dns/internal/DnsClient.scala:166–208,251–260` [原典][udp-client]、`dns/internal/AsyncDnsResolver.scala:273–278` [原典][resolver-id] |
| TCP の `Idle`・`Connecting` | 最初の問い合わせで同一 IP・ポートへ `Connect`。成功時に `watch`・`Register` を行い、stash を取り出す。接続中に届く問い合わせも同じ接続を待つ。 | `dns/internal/TcpDnsClient.scala:29–57` [原典][tcp-client] |
| TCP の `Ready` | 2 バイトのビッグエンディアン `u16` 長と問い合わせを `Write`。クライアントは分割されたヘッダー・本文を保持し、`FrameStep` が完全なフレーム一つ分を見つける。連結データの残りは自分自身へ送るので、原典と同じく、すでにメールボックスにある受信が先になる。TCP 応答の TC は警告扱いで、再帰的なフォールバックは 0 件。 | `dns/internal/TcpDnsClient.scala:59–110` [原典][tcp-client] |
| TCP の close・異常終了 | `PeerClosed` は監視を外し、次回は `Idle` から接続をやり直す。接続・書込みの拒否や、close 通知なしの `Terminated` はクライアント失敗。親は原典の失敗時バックオフ（最小 10ms、基準最大 20s、jitter 係数 0.1）で子を再起動する。classic の共通実装が使えなければ DNS の子に状態を持たせ、既存のタイマーと注入した乱数から間隔を計算する。 | `dns/internal/TcpDnsClient.scala:45–48,63–64,83–88` [原典][tcp-client]、`dns/internal/DnsClient.scala:251–260` [原典][udp-client] |

UDP・TCP ともに `SUCCESS` のときだけ answer と additional を返す。原典の定義済みの非成功 RCODE は空の成功として次候補の判定へ渡る。パース不能・未定義 RCODE は型付きのワイヤエラーとし、原典がアクターの失敗にする経路は監督とタイムアウトで扱う。遅延配送の前にその時点のトークンを確定し、返信で状態を更新する直前に照合する。期限切れと `Answer` のどちらが先に処理されても、同じ待ち手への完了は一度となる。TCP は現在の接続から読めたフレームを ID で照合する。接続終了後にキューから取り出した事象には接続世代を照合する。 [原典 `dns/internal/DnsClient.scala:159–208`][udp-client] [原典 `dns/internal/TcpDnsClient.scala:59–98`][tcp-client] [原典 `dns/internal/DnsMessage.scala:38–45,66–68,142–175`][wire]

エンコーダーは RD を立て、ID・フラグ・質問数・空のレコード区画・質問を出力する。名前の符号化は原典の `DomainName.write`、質問は `Question.write` に合わせる。回答デコーダーは既存のヘッダー・質問・レコード枠読み取りを共有し、RDATA の開始位置とメッセージ全体を使って CNAME・SRV の圧縮名を読む。raw RDATA のバイト列だけでは圧縮ポインターの参照先を復元できない。A・AAAA はアドレス、SRV の priority・weight・port は符号なし `u16`、未知の RR はコードと生バイトを保つ。公開済み raw パースから型付きパースの専用条件を分け、TC・既存の符号付きセクション数・TTL 0 の回帰を確認する。 [原典 `dns/internal/DnsMessage.scala:87–103,118–135`][wire-write] [原典 `dns/internal/DomainName.scala:39–79`][wire-name] [原典 `dns/DnsResourceRecords.scala:42–118,121–181`][wire-records]

## 検証計画

### Quint と MBT の 1 対 1 対応

Pekko 由来の action と不変条件は、v2.0.0 の実装・Spec の該当行から Rust 実装前に書く。Rust 固有の配送・破棄については、Quint のコメントと実装 PR の対応表に出どころを記す。各 `.qnt` のトレースを一つの `*_mbt_test.rs` で再生し、実際のキャッシュ・メールボックス・タイマー・IO actor を通す。偽 `Clock`・ID 列・Transport は入力と出力を制御する。各 step で返信、送信、期限、予約状態を抽象化して比較する。 [テストと検証 §3・§4.1](../guides/testing-and-verification.ja.md)

下表の `.qnt` は `crates/actor/bundle/specs/` に置く。MBT パスの接頭辞 `K` は `crates/actor/kernel/src/kernel/io/dns/`、`S` は `crates/actor/adaptor-std/src/id/`、`A` は `crates/actor/bundle/tests/`。試験の登録名とパスは実装 PR で `cargo test -- --list` の実際の出力と照合する。

| Quint と観測する action | Rust MBT と本番経路 | 有限モデルの初期上限 | 負の対照と最初の差 |
|---|---|---|---|
| `crates/actor/kernel/specs/interface/simple_dns_cache_contract.qnt`。`putAnswer`・`setClock`・`cleanup`。期限ちょうどのミス、上書きと等しい期限の掃除。 | `A/simple_dns_cache_mbt_test.rs`。`SimpleDnsCache::put`・`cached`・`cleanup` と手動時計。 | 3 キー、時刻 0〜4、3 ポリシー。 | `get` の境界を `<=` にすると期限時刻で `Some`。古い索引で削除すると `sweep` 後に新しい値が消える。 |
| `dns_resolution_contract.qnt`。`resolve`・`join`・`answer`・`timeout`・`retry_server`・`complete`。候補順、空成功と失敗の分岐、A・AAAA の合流。 | `crates/actor/bundle/tests/async_dns_resolver_mbt_test.rs`。`AsyncDnsResolver` と `DnsResolutionActor` の mailbox、クライアントの質問・タイマー・返信。 | 2 キー、各 2 待ち手、2 サーバ、追加候補 2 個、A・AAAA・SRV。 | 空成功を failover に変えると `answer` 後に次サーバへ送る。失敗時の表削除を外すと次の `resolve` で質問が 0 件。 |
| `dns_request_ids_contract.qnt`。`draw`・`reserve`・`duplicate`・`complete`・`request_drop`・`dropped`・`drop_timeout`。予約の一意性と世代照合。 | `crates/actor/bundle/tests/support/dns_request_ids_mbt_test.rs`。`RequestIdInjector`、実際の ask・timeout・drop メッセージと制御した ID 列。 | ID 3 個、同時質問 2 個、世代 3 個、試行時間 0〜4。 | `duplicate` で即解放すると次の `reserve` が衝突 ID を再使用。`drop_timeout` で解放すると未確認 ID を再使用。 |
| `crates/actor/kernel/specs/interface/tcp_dns_client_contract.qnt`。`query`・`connected`・`connectFails`・`receive`・`receiveDuringAnswer`・`receiveUnreadable`・`receiveUnreadableResumed`・`receiveLate`・`writeFails`・`writeFailsResumed`・`peerCloses`・`connectionTerminates`。接続状態・フレーム境界・再接続。 | `A/tcp_dns_client_mbt_test.rs`。親が監督する `TcpDnsClient` へ TCP のマネージャーと接続のイベントを送る。各ステップの後で `Connect`・`Register`・各 `Write` のバイト列・応答・失敗を比べる。 | 問い合わせの ID 3 個、待つ問い合わせ 2 個、4 片からなる応答 3 個、1〜8 片の受信。 | 4 片のうち 3 片で答えると完全フレーム前に返信。閉じた接続の片を残すと、再接続後の応答が早すぎる。応答を読む前に片を消すと、再開後の応答が失われる。 |
| `dns_client.qnt`。`bind`・`send`・`udp_received`・`fallback`・`tcp_answer`・`drop`・`send_failed`・`stop`。照合、遅延 TCP、完了の一意性。 | `K/client/dns_client_mbt_test.rs`。`DnsClient` と TCP の子、IO の bind・受信・送信失敗、保存した元の質問。 | 2 ID、2 質問、正しい・異なる送信元、TC の有無、2 クライアント世代。 | 送信元を照合しないと `udp_received` が誤った応答を受理。完了で表から外さないと次の `tcp_answer` で再返信。 |
| `dns_id_generator_contract.qnt`。`seed`・`draw`。EnhancedDoubleHash の固定幅の更新と結果。 | `crates/actor/adaptor-std/tests/dns_id_generator_mbt_test.rs`。walk の seed を持つ生成器が出るまで作り、実際の `RandomIdGenerator::next_id` の出力の下位 4 ビットを照合。 | 縮小した 4 ビットの更新で境界越えを探索。64 ビットの更新と 16 ビット出力は原典の固定ベクトルとも比較する。 | 更新順を逆にすると `draw` で参照列と異なる ID。 |
| `dns_extension.qnt`。`register`・`load_named`・`route`・`get_cache`・`cleanup_due`・`stop`・`restart`。共有キャッシュの同一性と終了。 | `A/dns_extension_mbt_test.rs`。ActorSystem の拡張登録、システムアクター、`AsyncDnsDispatch` と実際のタイマー。 | マネージャー名 2 個、同じ名前で登録要求 2 件、cleanup 世代 2 個。 | 再起動ごとにキャッシュを作ると `get_cache` の同一性が崩れる。停止前のタイマーを受理すると `cleanup_due` が古い世代を掃除。 |

検査した action が各 1 回以上実行されるトレースを保存する。Quint Verify と Rust MBT の双方で負の対照を退け、action と観測差を記録する。上限外の ID 全域、名前のバイト表現、実際の OS スケジューリングは固定値試験・プロパティ試験・ループバック試験で扱う。有限長のモデルの合格をネットワークの活性の証拠には使わない。各仕様の登録を `quint-verify/`、`mbt-replays/`、`ledger/mbt-targets/` に一件一ファイルで追加する。`mbt-replays/` の登録が `mode: fixture` の仕様は、`scripts/quint_fixtures/<fixture 名>.py` を追加して `FIXTURE`（`spec`・`out`・`runs`・`fields`、負の対照の `mutants`）を定義し、`python3 scripts/quint_run_fixtures.py <fixture 名>` で `*_traces.json` を生成してから、`python3 scripts/quint_run_fixtures.py --check <fixture 名>` で差分が無いことを確認する（モジュールが無い名前は `unknown fixture(s)` で exit 2 終了）。登録には生成した `fixture` と `generator: scripts/quint_run_fixtures.py` を書く。`mode: quint-connect` で直接再生する仕様は fixture モジュールを作らず、`quint_run_fixtures.py` の対象にしない。どちらの形式も `python3 scripts/check_mbt_gate.py --trace-rules` を通す（レジストリ全体の `python3 scripts/check_mbt_gate.py` は #2175 の移行までは既存違反で落ちるため、追加した登録に違反が無いことを出力で確認する）。あわせて `MBT replays are selected` の結果も確認する。 [1 対 1 の登録と負の対照](../guides/testing-and-verification.ja.md#3-quint-と-mbt)

### Rust 固有の三つの経路

| 観点 | 切り替える順序と期待結果 | 再生 |
|---|---|---|
| `in-flight` と遅延 callback | `pop`／受信後、返信前にタイムアウト・同じ ID の再使用・古い完了を発生させる。別世代の待ち手・予約を維持し、得られた返信数は各リクエストにつき最大 1。TCP フレームを受け取った後の遅い `Terminated` も接続世代で照合する。 | `dns_request_ids`・`dns_client`・`tcp_dns_client_contract` |
| キュー投入後の未実行 `Drop` | 実行前の port 操作、キューに入った timeout／cleanup、接続中のフレームを、cancel・stop・restart・panic unwind で捨てる順を再生する。ライフサイクル遷移で `CellLocalState::reset_incarnation` がセル所有状態をリセットし、DNS 側もタイマー、待ち手、保留表、フレームをその世代で片付ける。クライアントが稼働中なら未確認 ID は隔離し、クライアントごと終了した世代は外から参照できなくなる。 | `dns_request_ids`・`dns_client`・`dns_extension` |
| callback 再入 | 完了・取消・参照解放から DNS の照会や停止を同期的に呼ぶテスト用 port を注入する。呼出しの時点で保留表とキャッシュは更新済みで、同じロックへの再入と二重返信が起きない。登録に `Arc` を渡す箇所は `Weak::upgrade().is_none()` と `Drop` 再入もテストする。 | `dns_cache`・`dns_client`・`dns_extension` |

### Lean 4 の証明対象

下表の定理名は実装時の登録案。Quint Verify 済みの不変条件・事前事後条件から `Spec.lean` を書き、Charon と Aeneas が実際に使用する `fraktor-actor-domain/src/dns/` から抽出した定義を `Proofs.lean` で証明する。`Proofs.lean` の冒頭に `.qnt` と action を記す。入力の比較は整数・判別値・スライスの演算で表せる形にする。時計、アクターの生存、ロック、ソケット、Unicode のライブラリ実装、OS 乱数の性質は MBT と境界試験で扱う。 [Lean 4 ガイド §1–3](../guides/lean-aeneas.ja.md)

| 予定する定理 | Quint と実装上の対応 | 証明する事前・事後条件 |
|---|---|---|
| `cache_policy_order`、`positive_ttl_is_minimum` | `dns_cache.put`、`cache::CacheLifetime` の順序・採択 | 順序は全順序。正の結果で選ぶ TTL は policy と全 answer TTL 以下で、`Forever` は最小値に影響せず、`Never` とワイヤ TTL 0 は即時失効。 |
| `cache_hit_before_deadline`、`sweep_preserves_live_entry`、`sweep_removes_due_prefix` | `dns_cache.get/sweep`、期限の加算・生存判定・掃除一ステップ | 有限 TTL 加算が wrap せず、`now = deadline` でミス。昇順索引で先頭が未来なら残りも未来。同時刻のキーを個別に掃除でき、古い期限から新しい世代の値を削除しない。集合の整合は MBT で実データ構造を照合する。 |
| `search_candidates_total_and_ordered` | `dns_resolution.resolve`、`resolution::SearchPlan` の位置計算 | サフィックスは設定順で各 1 回、元の名前は所定の端に 1 回。空の search リストでも候補が一つあり、`ndots` の境界で順序が切り替わる。 |
| `empty_answer_advances_only_candidate`、`failed_attempt_advances_server`、`resolution_terminal_is_final` | `dns_resolution.answer/timeout/complete`、`ResolutionCursor` の遷移と A・AAAA の合流 | 空の成功は同じサーバ内を進むか空で終わる。失敗は次サーバの先頭へ進むか最終失敗。候補・サーバは範囲内で、終端からの追加送信は 0。両方指定の成功には両方の応答が要る。 |
| `reserved_id_is_unique`、`release_requires_matching_completion`、`draws_bounded` | `dns_request_ids.reserve/duplicate/complete/dropped`、`request_ids::RequestIds` の予約と回数計算 | 既存の予約を上書きせず、`DuplicateId`・未確認 drop で予約を空けない。同じ予約の正常完了または対応する `Dropped` だけが再利用可にする。割当て一回の draw は最大 65,536 回。 |
| `udp_fallback_requires_live_expected_id`、`udp_answer_matches_question` | `dns_client.udp_received/fallback`、`exchange::ExchangeDecision` | フォールバックは期待する送信元・現在の ID・TC の組に限り、保存済みの質問を選ぶ。非 TC の受理は質問照合を要し、完了済みのトークンを再完了させない。 |
| `after_refines`・`rest_is_shorter`・`round_trip` | `tcp_dns_client_contract.qnt` の `withPieces`、`tcp_frame` の `FrameStep::after` と `LengthPrefix` | 届いたすべてのバイト列について、2 バイトの長と本文だけを消費し、末尾を次に残す。不足時の消費は 0。`u16` のエンコード・デコードの範囲は 0〜65,535 で、それより大きい長さは上位ビットを失う。 |

証明を追加する Wave で対象定義と抽出依存を `tools/lean/targets/<Name>.json` に 1 ターゲット 1 ファイルで登録する（#2426）。`lean-verify.yml` は `tools/lean/targets/` を読み、抽出と証明を実行する。`tools/lean/lakefile.lean` と `.github/workflows/lean-verify.yml` は編集しない。生成物と `docs/design/quint-lean-coverage.md` を同期し、`tools/lean/scripts/build.sh lake build`、`cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- lean-targets`、`uv run python3 scripts/quint_lean_inventory.py --check docs/design/quint-lean-coverage.md --max-p 7` で検証する（未登録の `quint-verify` 仕様は `--strict-unregistered` 指定時のみエラーとなり、既定の `--check` は表内エントリの整合と `status P` の上限を検査する）。証明の合格条件は `sorry` 0、対象定理の未検証の仮定 0。抽出が難しい場合は本番が呼ぶ純粋な遷移を小さくし、分割の前後を同じ MBT で照合する。 [fraktor `lean-verify.yml:3–8,55–66`](../../.github/workflows/lean-verify.yml#L3-L66)

## 原典 Spec の棚卸し

`actor-tests` の `org/apache/pekko/io` に、移植待ち 6 Spec・55 ケースと、`green` の 6 Spec・32 ケースがある。`unported` の `cases.total` はいずれも `null`。下表の数は台帳の概数欄と独立に、v2.0.0 の Scala のテスト宣言を数えた結果。1 ケース内のループは内部の検査として残す。たとえば TCP の全長往復は 65,536 入力を持つ 1 ケースである。 [台帳 `nodes.yaml:1717–1794`](../../ledger/nodes.yaml#L1717-L1794) [台帳 `nodes.yaml:3214–3294`](../../ledger/nodes.yaml#L3214-L3294) [台帳 `nodes.yaml:6181–6206`](../../ledger/nodes.yaml#L6181-L6206) [台帳 `nodes.yaml:6577–6602`](../../ledger/nodes.yaml#L6577-L6602)

宣言行の再取得には、原典パスごとに以下を使う。

```sh
git -C "${PEKKO_CHECKOUT:-./pekko}" show "v2.0.0:$spec_path" |
	rg -n '"[^"\n]+" in (new Setup )?\{'
```

### 移植待ち 55 ケース

下表の Wave 1〜4 の Rust パスは `crates/actor/kernel/src/kernel/io/dns/`、Wave 6 は `crates/actor/bundle/tests/` からの相対。原典の `file:line` と一対一で対応するテスト名を実装 PR に記録する。

| 原典の Spec と宣言行 | 件数 | Rust 試験の予定名 | Wave |
|---|---:|---|---:|
| [`SimpleDnsCacheSpec.scala`][cache-spec] | 2 | `crates/actor/bundle/tests/simple_dns_cache_spec.rs` | 1 |
| [`dns/internal/AsyncDnsResolverSpec.scala`][resolver-spec] | 22 | `crates/actor/bundle/tests/async_dns_resolver_spec.rs` | 2 |
| [`dns/internal/TcpDnsClientSpec.scala`][tcp-spec] | 8 | `crates/actor/bundle/tests/tcp_dns_client_spec.rs` | 3 |
| [`dns/internal/DnsClientSpec.scala`][udp-spec] | 7 | `client/dns_client_test.rs` | 4 |
| [`dns/internal/AsyncDnsManagerSpec.scala`][manager-spec] | 2 | `async_dns_manager_spec.rs` | 6 |
| [`dns/AsyncDnsResolverIntegrationSpec.scala`][integration-spec] | 14 | `async_dns_resolver_integration_spec.rs` | 6 |

#### `SimpleDnsCacheSpec.scala` と `AsyncDnsManagerSpec.scala`

| 原典 | Rust で観測する振る舞い |
|---|---|
| `SimpleDnsCacheSpec.scala:32` | 0ms と 4,999ms でヒットし、5,000ms で掃除前でもミス。 |
| `SimpleDnsCacheSpec.scala:50` | 期限時刻に掃除すると、試験用時計を 0ms に戻してもミス。掃除前の巻き戻しではヒットして物理削除との違いが分かる。 |
| `AsyncDnsManagerSpec.scala:34` | `::1` を manager に送り、`effectivelyForever` の AAAA 一件と空の additional を受け取る。UDP 送信は 0 件。 |
| `AsyncDnsManagerSpec.scala:42` | `GetCache` が返したキャッシュと `DnsExt` のキャッシュは同一参照。 |

#### `AsyncDnsResolverSpec.scala`

| 原典 | Rust で観測する振る舞い |
|---|---|
| `AsyncDnsResolverSpec.scala:57` | 先頭サーバの空成功で完了し、次サーバへの送信は 0 件。 |
| `AsyncDnsResolverSpec.scala:68` | 先頭サーバの失敗で、別 ID を使って第 2 サーバへ進む。 |
| `AsyncDnsResolverSpec.scala:84` | 先頭サーバのタイムアウトで、別 ID を使って第 2 サーバへ進む。 |
| `AsyncDnsResolverSpec.scala:99` | クライアントの `DuplicateId` の後、同じサーバで異なる ID を使う。 |
| `AsyncDnsResolverSpec.scala:117` | 両ファミリー指定時は A と AAAA の照会があり、返信が A→AAAA の順。 |
| `AsyncDnsResolverSpec.scala:135` | 全サーバのタイムアウト後に `ResolveFailed`。 |
| `AsyncDnsResolverSpec.scala:142` | 全サーバが明示的に失敗した場合も `ResolveFailed`。 |
| `AsyncDnsResolverSpec.scala:159` | SRV 指定で SRV の質問一件を送信し、空成功を返す。 |
| `AsyncDnsResolverSpec.scala:170` | `127.0.0.1` は即時に A と `effectivelyForever`。送信 0 件。 |
| `AsyncDnsResolverSpec.scala:179` | IPv6 リテラルは即時に AAAA と `effectivelyForever`。入力名を保ち、逆引きも含めて送信 0 件。 |
| `AsyncDnsResolverSpec.scala:194` | SRV の answer と A の additional を返し、同じキーの二度目にも双方がある。 |
| `AsyncDnsResolverSpec.scala:211` | negative TTL 5 秒で空成功を再利用し、二度目の照会は 0 件。 |
| `AsyncDnsResolverSpec.scala:230` | レコードの TTL 内に正の応答を再利用する。 |
| `AsyncDnsResolverSpec.scala:249` | positive TTL `never` で続けて照会が発生する。 |
| `AsyncDnsResolverSpec.scala:275` | positive TTL 200ms を上限にし、有効中は再利用、期限到達後は再照会。 |
| `AsyncDnsResolverSpec.scala:306` | タイムアウト時に元の質問で `DropRequest` を送る。 |
| `AsyncDnsResolverSpec.scala:321` | 異なる 10 キーを同時に解決し、生成器が同じ候補を返しても保留 ID は全て異なる。 |
| `AsyncDnsResolverSpec.scala:350` | タイムアウトした質問の `Dropped` 確認後に同じ ID を再利用できる。 |
| `AsyncDnsResolverSpec.scala:377` | 生成器内の衝突とクライアント側だけが知る衝突の両方を飛ばし、元の待ち手と再試行側がそれぞれ完了。 |
| `AsyncDnsResolverSpec.scala:406` | `DuplicateId` による再試行は、旧試行の期限を過ぎても新しいタイムアウト内なら成功。 |
| `AsyncDnsResolverSpec.scala:428` | 同じキーの二人を一つの解決にまとめ、両者に返信。 |
| `AsyncDnsResolverSpec.scala:450` | 失敗を二人に返し、同じキーの次の試行を一件だけ送り、成功を二人に返す。 |

#### `DnsClientSpec.scala` と `TcpDnsClientSpec.scala`

| 原典 | Rust で観測する振る舞い |
|---|---|
| `DnsClientSpec.scala:38` | バインド直後と通常の UDP 成功後の TCP 接続数は 0。 |
| `DnsClientSpec.scala:64` | 質問欄のない TC 応答から、元の問い合わせを TCP に渡して返信する。 |
| `DnsClientSpec.scala:88` | 同じ ID の別要求へ `DuplicateId`。UDP 送信と最初の要求への返信は各一件。 |
| `DnsClientSpec.scala:122` | ID 不一致・質問不一致の UDP 応答を破棄し、正しい応答のみを返す。 |
| `DnsClientSpec.scala:163` | ID 不在なら `Dropped`、同じ ID で異なる名前・型なら保持、一致した場合に削除・確認。 |
| `DnsClientSpec.scala:211` | 異なる送信元からの応答で保留は消えず、正しい送信元で完了。 |
| `DnsClientSpec.scala:250` | ID・質問の異なる `CommandFailed` で保留は消えず、一致時に失敗を返して解放。 |
| `TcpDnsClientSpec.scala:32` | 0〜65,535 の各値が 2 バイトで往復する。 |
| `TcpDnsClientSpec.scala:40` | 0、1、255、256、65,535 を期待するビッグエンディアン列にする。 |
| `TcpDnsClientSpec.scala:48` | 上位ビットが立つ入力も 255、65,280、65,535、32,896 と読む。 |
| `TcpDnsClientSpec.scala:56` | 先頭 2 バイトで長さ 258 を読み、後続データを残す。 |
| `TcpDnsClientSpec.scala:68` | `PeerClosed` の次の問い合わせで `Connect` が再度出る。 |
| `TcpDnsClientSpec.scala:94` | 分割された応答は全体が着いたときに一件返る。 |
| `TcpDnsClientSpec.scala:115` | 分割と連結が混在した 2 応答を ID 42、43 の順に返す。 |
| `TcpDnsClientSpec.scala:141` | close のない接続消滅でクライアントが失敗する。 |

#### `AsyncDnsResolverIntegrationSpec.scala`

| 原典 | ループバックで観測する振る舞い |
|---|---|
| `AsyncDnsResolverIntegrationSpec.scala:75` | `a-single.foo.test` の A 一件、名前と `192.168.1.20`。 |
| `AsyncDnsResolverIntegrationSpec.scala:86` | `a-double.foo.test` の A 二件（`.21`、`.22`）。 |
| `AsyncDnsResolverIntegrationSpec.scala:95` | `aaaa-single.foo.test` の AAAA 一件（末尾 `:1`）。 |
| `AsyncDnsResolverIntegrationSpec.scala:103` | `aaaa-double.foo.test` の AAAA 二件（末尾 `:2`、`:3`）。 |
| `AsyncDnsResolverIntegrationSpec.scala:112` | `a-aaaa.foo.test` の A 二件（`.23`、`.24`）と AAAA 二件（末尾 `:4`、`:5`）。 |
| `AsyncDnsResolverIntegrationSpec.scala:126` | 外部ゾーンの CNAME `a-single.bar.example` と A `192.168.2.20`。 |
| `AsyncDnsResolverIntegrationSpec.scala:134` | 同じゾーンの CNAME `a-double.foo.test` と A 二件。 |
| `AsyncDnsResolverIntegrationSpec.scala:144` | SRV が `(10, 65534, 5060)` と `(65533, 40, 65535)`、それぞれのターゲットと TTL 86,400 秒を返す。 |
| `AsyncDnsResolverIntegrationSpec.scala:154` | 同じアドレスを二度解決し、両方で同じ A を得る。 |
| `AsyncDnsResolverIntegrationSpec.scala:161` | 存在しない名前から空の answer を得る。 |
| `AsyncDnsResolverIntegrationSpec.scala:166` | `many.foo.test` は UDP の TC から同じ宛先の TCP に進み、AAAA 48 件を得る。 |
| `AsyncDnsResolverIntegrationSpec.scala:173` | `a-single` は `ndots = 2` で `a-single.foo.test` を解決する。 |
| `AsyncDnsResolverIntegrationSpec.scala:185` | `a-single.foo` は候補を試して `a-single.foo.test` を解決する。 |
| `AsyncDnsResolverIntegrationSpec.scala:197` | `localhost` は `ndots > 0` でも `localhost` と `127.0.0.1` を返し、DNS 送信は 0 件。 |

### `green` の 32 ケース

Rust 側のパスは `crates/actor/bundle/tests/` からの相対。後続 PR で対象の既存テストを再実行する。

| 原典 | 台帳と Rust の現行テスト | 全ケースの宣言行と契約 |
|---|---|---|
| [`dns/DnsSettingsSpec.scala`][settings-spec] | [3241][ledger-settings]、`dns_settings_spec.rs` 10/10 | L42 ホストの既定サーバ、L49 単一サーバ、L56 サーバ一覧、L66 ホストの search、L78 単一 search、L89 search 一覧、L100 ホストの ndots、L113 ndots、L125 TTL、L142 ID policy。 |
| [`dns/internal/DomainNameSpec.scala`][name-spec] | [3268][ledger-settings]、`domain_name_spec.rs` 6/6 | L34 非圧縮名、L39 後方ポインター、L45 自己ポインター、L51 循環、L57 予約ラベル、L62 切り詰め名の失敗。 |
| [`dns/IdGeneratorSpec.scala`][id-spec] | [3997][ledger-id]、`id_generator_spec.rs` 2/2 | L26 thread-local random、L32 secure random。 |
| [`dns/internal/MessageSpec.scala`][message-spec] | [4879][ledger-message]、`message_spec.rs` 1/1 | L25 TC で途中まで読めた質問・レコード。 |
| [`dns/NameserverAddressParserSpec.scala`][ns-spec] | [4933][ledger-ns]、`nameserver_address_parser_spec.rs` 4/4 | L23 IPv4 明示ポート、L26 IPv6 明示ポート、L31 IPv4 既定ポート、L34 IPv6 既定ポート。 |
| [`dns/internal/ResolvConfParserSpec.scala`][conf-spec] | [5685][ledger-conf]、`resolv_conf_parser_spec.rs` 9/9 | L27 Kubernetes のファイル、L35 `#` コメント、L40 `;` コメント、L45 最後の search、L50 domain、L54 最後の domain、L60 ndots 以外の option、L64 タブと空白、L68 ndots の既定 1。 |

### JVM・試験環境に依存する箇所

- `InetAddressDnsResolverSpec.scala` は `2b5b3f8f43` で削除され、v2.0.0 のケース数は 0。台帳の `do_not_port` はこの削除が理由で、Scala 本体の `InetAddressDnsResolver`・`InetAddressDnsProvider` は原典に残る。`SimpleDnsDispatch` の汎用契約は Wave 6 で検証する。 [削除コミット][inet-spec-removal] [台帳 `nodes.yaml:4080–4106`](../../ledger/nodes.yaml#L4080-L4106)
- JVM の数値アドレス表示と例外ログは、ケースの目的を Rust で観測する。`AsyncDnsResolverSpec.scala:179` の表示形式は元の名前・数値アドレス・逆引きゼロ、`TcpDnsClientSpec.scala:141` の `EventFilter` は接続消滅後の失敗通知と監督経路で検証する。`DnsClientSpec.scala:36,129,218–219` の未解決アドレス・ホスト取得は、制御した数値アドレス二つで照合条件を検証する。TTL と ask の待機は手動時計とタイマーで進める。
- Docker の準備・許可は試験環境の条件として置き換え、統合 14 ケースを Rust の実ソケットで検証する。`DnsDiscoverySpec`・`DnsServiceDiscoverySpec` と Docs のコンパイル例は利用側のスイートとして既存の台帳で追跡する。 [原典 `DockerBindDnsService.scala:40–146`][bind-service] [台帳 `nodes.yaml:14684–14735`](../../ledger/nodes.yaml#L14684-L14735) [台帳 `nodes.yaml:16766–16821`](../../ledger/nodes.yaml#L16766-L16821) [除外基準](../guides/porting-and-design.ja.md#4-javascala-固有ケースの除外基準)

### オーナー判断が要る論点とエスカレーション論点

以下の論点はこの PR では決めず、着手または該当 Wave の前に判断を仰ぐ。

**オーナー判断が要る論点**

- **Docker 試験環境の代替と 6 Spec の `excluded` 判定**：Docker BIND サーバを Rust ループバック fixture に置き換えたうえで、JVM・環境固有で残るケースを `excluded` にするかどうかの判定（根拠：`DockerBindDnsService.scala:40–146`・`AsyncDnsResolverIntegrationSpec.scala:43–216`・`AsyncDnsResolverSpec.scala:179`・`TcpDnsClientSpec.scala:141`・`DnsClientSpec.scala:36,129,218–219`／推奨案：統合 14 ケースは全件 Rust ループバック fixture で再現して `excluded` は原則 0 件とし、やむを得ず残るケースのみ代替試験の `file:line` を添えてケース単位の承認を求める）。
- **Wave 6 起動試験におけるプロバイダー選択（`inet-address` 既定と `async-dns` の確認範囲）**：Pekko 既定 `inet-address` の互換提供範囲と `async-dns` 明示起動の試験構成（根拠：`reference.conf:1192–1225`・`Dns.scala:80–165`・`AsyncDnsManagerSpec.scala:24–48`・`AsyncDnsResolverIntegrationSpec.scala:43–216`／推奨案：既定 `inet-address` で互換を壊さない構成を前提とし、std での同期解決器提供と `no_std` 側の扱いについて判断を得たうえで Wave 6 起動試験へ組み込む）。

**エスカレーション論点（Pekko 互換を保てない点が残る箇所）**

- **`no_std` 環境での既定 `inet-address` リゾルバの扱い**：OS のブロッキング名前解決を持たない `no_std` 構成で `pekko.io.dns.resolver = "inet-address"` 既定互換をどう位置づけるか（根拠：`reference.conf:1192–1225`・`InetAddressDnsResolver.scala:110–122`）。
- **UDP クライアントの IPv6 ネームサーバ向け bind 先（この PR では決めない）**：原典はプロトコルファミリー指定なしの `DatagramChannel.open()`（`Inet.scala:102`）に `0.0.0.0:0`（`dns/internal/DnsClient.scala:76`）を bind する。この原典のソケットから IPv6 のネームサーバへ届くかどうか（届くなら宛先 IP ファミリーに合うワイルドカードへの置き換え、届かないなら原典に無い振る舞いの追加）を確かめたうえで Rust 側の bind 先を決める（根拠：`dns/internal/DnsClient.scala:76`・`Inet.scala:102`）。

### 統合試験サーバ

Rust の試験プロセス内で UDP と TCP を同じ `127.0.0.1` の一時ポートに bind する。TCP が確保したポートで UDP の bind に失敗したときは両方を取り直す。両ソケットが確保できてから `DnsExt` を起動し、明示的なネームサーバ設定を渡す。スタンドアロンの fixture は `foo.test` と `bar.example` の問い合わせ名・型ごとに応答を返し、質問の ID を応答に写す。期待するワイヤ列は本番のエンコーダーと共有しない。原典の BIND のゾーン値と件数を写し、NXDOMAIN・空 answer・SRV の additional・圧縮名を用意する。 [原典 `AsyncDnsResolverIntegrationSpec.scala:36–73`][integration-spec] [原典の `db.foo.test:11–79`][zone-foo] [原典の `db.bar.example:11–13`][zone-bar]

`many.foo.test` は UDP で TC を返し、TCP で 48 AAAA を返す。受信ログで同じ ID と質問を照合し、TCP が通常の UDP ケースで起きないことも確認する。TCP の分割・連結はクライアント Spec で決定論的に再生し、統合試験の OS による分割の違いを合否に使わない。終了時は試験サーバのタスクを止めて join する。ローカルと CI で同じ fixture を使い、外部 DNS・Docker・固定ポートへの依存は 0 件。

## 段階 PR

設計裁定（オーナー承認、2026-12-11）により、TCP（#1756）・UDP（#1757）に依存する Wave 3・4・6 は **`stream`・`remote`・`Serialization`（#1759）の後段** に位置づける（台帳は `unported` のまま維持）。各 Wave は、原典 Spec を移した試験の RED、クリーンルーム Quint の検証、Rust への同じトレースの再生、本番経路の GREEN の順に進める。更新した純粋判定は同じ Wave で証明まで登録する。各 PR で `bash scripts/check_pr.sh`、no_std の `cargo check -p fraktor-actor --no-default-features --target thumbv7em-none-eabihf`、依存方向・`syn checker` を確認する。試験の範囲と負の対照を PR 本文に残す。case 数とリンクは実装を検証できた PR で台帳へ反映する。

### Wave 1 · キャッシュと DNS プロトコル

- [x] main を起点に、kernel の `dns/dns_protocol*`・`dns/dns_resource_records*` の値型と `dns/simple_dns_cache.rs`、domain の `dns/cache*` を追加する。TTL の設定型・raw パーサーを利用する。
- [x] `SimpleDnsCache` の読取りと掃除を、複数キー・上書き・等しい期限・境界の手動時計で検証する。`SimpleDnsCacheSpec` の 2 ケース、`simple_dns_cache_contract.qnt` の MBT、キャッシュの Lean 定理を通す。
- [ ] 公開する値型と `cached` の試験で、生存する値を読んでも時計以外の port 呼出しは 0 件、上書きしたキーの期限切れの索引項目がすべて掃除で消えることを確認する。

### Wave 2 · リゾルバと ID 予約

- [x] Wave 1 の上に、kernel の `dns/resolver/`、domain の `dns/resolution*`・`dns/request_ids*` を追加する。DNS 質問の相手は `TestProbe` で置き換え、カーネルの実 mailbox、タイマー、待ち手表を駆動する。
- [x] `AsyncDnsResolverSpec` の 22 ケース、`dns_resolution_contract.qnt`・`dns_request_ids_contract.qnt` の MBT、候補・フェイルオーバ・ID の Lean 定理を通す。二人の同じキーからは一つの解決を開始し、失敗後は同じキーで再開できることを質問数で確認する。
- [x] 候補名の大文字・末尾ドット・重複 search、数値 IP の不正や zone、両ファミリーの完了順を原典の観測と照合する。互換に差が出る境界は再現結果を設計レビューに出す。

### Wave 3 · DNS ワイヤ形式と TCP クライアント

- [ ] Wave 1 と #1756 の IO 共通基盤・TCP 実装を前提とする。#1756 の `Connect`・`Connected`・`Register`、`Write`・`Received`、失敗と close の通知を利用できることを確認する。
- [x] kernel のワイヤ形式と `dns/resolver/tcp_dns_client.rs`、domain の `dns/tcp_frame*` を実装する。`TcpDnsClientSpec` の 8 ケース、`tcp_dns_client_contract.qnt` の MBT、フレーム長の Lean 定理を通す。既存 `MessageSpec` と `DomainNameSpec`、圧縮ポインターの CNAME・SRV fixture も通す。
- [ ] 受信分割をまたいで 2 フレームを送るループバック試験を行い、一接続で 2 応答が順序どおりに届くことを確認する。

### Wave 4 · UDP クライアントと TCP フォールバック

- [ ] Wave 2・3 と #1757 の UDP 実装を前提とする。#1757 は #1756 の IO 共通基盤を使う。`Bind`・`Bound`、`Send`・`Received`（送信元付き）、失敗通知と `Unbind` を利用できることを確認する。
- [ ] kernel の `dns/client/dns_client.rs` と関連メッセージ、domain の `dns/exchange*` を追加する。`DnsClientSpec` の 7 ケース、`dns_client.qnt` の MBT、UDP 照合・TC 判定の Lean 定理を通す。
- [ ] 実経路で通常の UDP と TC→TCP を一件ずつ送り、通常は TCP 接続 0、TC では同じ宛先への TCP 接続 1 と返信 1 を確認する。異なる送信元・古い世代・bind 前の stash・shutdown を負の対照に入れる。

### Wave 5 · 既定の ID 生成器

- [x] main から独立して、std adaptor の `src/id/` を実装する。`RandomIdGenerator` の既存の生成器に EnhancedDoubleHash の状態を追加する。符号付き 64 ビットの JVM 算術を wrap する演算で写し、既存の OS 乱数で初期化する。生成器の更新とシード取得の失敗を区別する。 [原典 `dns/IdGenerator.scala:69–93`][id-generator]
- [x] `dns_id_generator_contract.qnt` と MBT、固定 seed の原典列との照合、現行 `IdGeneratorSpec` の 2 ケースを通す。複数の呼出し元で共有しても一回の draw で状態更新は一回になることを確認する。リゾルバ側の予約を証明する Wave 2 と合わせ、乱数の安全性に関する主張は試験の合格範囲に含めない。

### Wave 6 · 拡張と std・Tokio の統合

- [ ] Wave 4・5、#1756・#1757 の両 adaptor、#1511 の既定ディスパッチャーを前提とする。kernel の `dns.rs`・`dns/extension*`・`dns/provider/`・`dns/dispatch/`、バンドルの合成、統合試験を追加する。
- [ ] [オーナー判断が要る論点とエスカレーション論点](#オーナー判断が要る論点とエスカレーション論点)で確定したプロバイダー選択を起動の試験に含める。公開の `IO(Dns)` から `Resolve`・`cached` と名前付き拡張を試し、`AsyncDnsManagerSpec` の 2 ケース、`AsyncDnsResolverIntegrationSpec` の 14 ケース、`dns_extension.qnt` の MBT を検証する。std の既定ビルドと `--features tokio` の実行で同じ DNS fixture を使う。
- [ ] キャッシュヒットで DNS 送信 0 件、同一名の拡張再取得で actor の増加 0、stop 後の timer・socket 残存 0 を確認する。55 ケースすべての対応と結果を台帳に記録し、32 ケースの既存スイートを再実行する。

[pekko-io]: https://github.com/apache/pekko/tree/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/
[pekko-specs]: https://github.com/apache/pekko/tree/9fbd2283b1cf701c90a1223bf621942c191db61f/actor-tests/src/test/scala/org/apache/pekko/io/
[config-router]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/resources/reference.conf#L350-L367
[config-provider]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/resources/reference.conf#L1192-L1225
[config-id]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/resources/reference.conf#L1276-L1282
[config-async]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/resources/reference.conf#L1224-L1282
[dns-api]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/Dns.scala#L36-L183
[dns-protocol]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/dns/DnsProtocol.scala#L39-L126
[io-apply]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/IO.scala#L24-L36
[inet-datagram]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/Inet.scala#L102
[simple-manager]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/SimpleDnsManager.scala#L25-L67
[async-manager]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsManager.scala#L39-L110
[provider]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/DnsProvider.scala#L26-L45
[async-provider]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsProvider.scala#L27-L30
[resolver]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala#L90-L458
[resolver-cache]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala#L135-L150
[resolver-shortcut]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala#L57-L175
[resolver-search]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala#L349-L369
[resolver-failover]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala#L337-L425
[resolver-family]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala#L428-L458
[resolver-id]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolver.scala#L224-L305
[udp-client]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/dns/internal/DnsClient.scala#L35-L260
[tcp-client]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/dns/internal/TcpDnsClient.scala#L29-L118
[cache]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/SimpleDnsCache.scala#L35-L140
[cache-sweep]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/SimpleDnsCache.scala#L86-L140
[cache-order]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/dns/internal/package.scala#L35-L47
[cache-policy]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/dns/CachePolicy.scala#L45-L70
[dns-settings]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/dns/DnsSettings.scala#L61-L166
[id-generator]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/dns/IdGenerator.scala#L55-L93
[question]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/dns/internal/Question.scala#L25-L40
[wire]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/dns/internal/DnsMessage.scala#L38-L175
[wire-write]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/dns/internal/DnsMessage.scala#L87-L135
[wire-name]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/dns/internal/DomainName.scala#L39-L79
[wire-records]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/dns/DnsResourceRecords.scala#L42-L181
[inet-resolver]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/io/InetAddressDnsResolver.scala#L110-L122
[inet-spec-removal]: https://github.com/apache/pekko/commit/2b5b3f8f43
[cache-spec]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor-tests/src/test/scala/org/apache/pekko/io/SimpleDnsCacheSpec.scala#L30-L77
[manager-spec]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor-tests/src/test/scala/org/apache/pekko/io/dns/internal/AsyncDnsManagerSpec.scala#L24-L48
[resolver-spec]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor-tests/src/test/scala/org/apache/pekko/io/dns/internal/AsyncDnsResolverSpec.scala#L56-L491
[udp-spec]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor-tests/src/test/scala/org/apache/pekko/io/dns/internal/DnsClientSpec.scala#L38-L294
[tcp-spec]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor-tests/src/test/scala/org/apache/pekko/io/dns/internal/TcpDnsClientSpec.scala#L29-L159
[integration-spec]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor-tests/src/test/scala/org/apache/pekko/io/dns/AsyncDnsResolverIntegrationSpec.scala#L43-L216
[settings-spec]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor-tests/src/test/scala/org/apache/pekko/io/dns/DnsSettingsSpec.scala#L42-L147
[name-spec]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor-tests/src/test/scala/org/apache/pekko/io/dns/internal/DomainNameSpec.scala#L34-L67
[id-spec]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor-tests/src/test/scala/org/apache/pekko/io/dns/IdGeneratorSpec.scala#L26-L38
[message-spec]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor-tests/src/test/scala/org/apache/pekko/io/dns/internal/MessageSpec.scala#L25-L39
[ns-spec]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor-tests/src/test/scala/org/apache/pekko/io/dns/NameserverAddressParserSpec.scala#L23-L37
[conf-spec]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor-tests/src/test/scala/org/apache/pekko/io/dns/internal/ResolvConfParserSpec.scala#L27-L72
[bind-service]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor-tests/src/test/scala/org/apache/pekko/io/dns/DockerBindDnsService.scala#L40-L146
[zone-foo]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor-tests/src/test/bind/etc/db.foo.test#L11-L79
[zone-bar]: https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor-tests/src/test/bind/etc/db.bar.example#L11-L13
[ledger-settings]: ../../ledger/nodes.yaml#L3241-L3294
[ledger-id]: ../../ledger/nodes.yaml#L3997-L4023
[ledger-message]: ../../ledger/nodes.yaml#L4879-L4905
[ledger-ns]: ../../ledger/nodes.yaml#L4933-L4959
[ledger-conf]: ../../ledger/nodes.yaml#L5685-L5711
[issue-dns]: https://github.com/fraktor-io/fraktor-rs/issues/1758
[issue-tcp]: https://github.com/fraktor-io/fraktor-rs/issues/1756
[issue-udp]: https://github.com/fraktor-io/fraktor-rs/issues/1757
