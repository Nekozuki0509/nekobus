# nekobus

サービス間通信と、`static` に置く状態・設定。

| crate | 内容 |
|---|---|
| `nekobus` | `Service` / `Ctx`。NATS とプロセス内通信を同じ書き方で使う |
| `nekobus-state` | `Var<T>`(メモリ上の状態)と `Shared<T>`(TOML の設定) |
| `nekobus-db` | モジュールごとの SurrealDB への接続と、テーブルの読み書き |

```toml
[dependencies]
nekobus = { git = "https://github.com/Nekozuki0509/nekobus" }
# NATS を使わないなら
# nekobus = { git = "https://github.com/Nekozuki0509/nekobus", default-features = false }
nekobus-state = { git = "https://github.com/Nekozuki0509/nekobus" }
```

## 通信

中身は MessagePack で送る。serde の型ならそのまま使え、`serde_json::Value` や `flatten` も送れる。項目を足すときは `#[serde(default)]` を付ける。

```rust,ignore
use nekobus::{Service, nats_url};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let mut service = Service::local("main"); // NATS を使うなら Service::nats("myproj", "main", &nats_url()).await?
    service.handle("double", |_ctx, x: u32| async move { Ok(x * 2) });
    service.spawn(|ctx| async move {
        let y: u32 = ctx.call("main", "double", &21u32).await?;
        println!("{y}");
        Ok(())
    });
    service.run().await
}
```

| 送る側 | 受ける側 | 宛先 | 相手が落ちていたら |
|---|---|---|---|
| `call` / `call_timeout` | `handle` | 1サービス | `CallError::Unreachable` |
| `send` | `handle_job` | 1サービス | 起動後に届く |
| `emit` | `on_event` | 全サービス | 届かない |
| `emit_durable` | `on_durable_event` | 全サービス | 起動後に届く |

- `call` の待ち時間は10秒。長い処理は `call_timeout` を使う。`Timeout` は「実行されたか分からない」。
- `nats_url()` は環境変数 `NEKOBUS_NATS_URL` を読む(既定 `nats://127.0.0.1:4222`)。
- `Service::nats` の1つ目の引数は、NATS 上の名前の先頭に付けるプロジェクト名。値が違うサービスには届かない。
- `ordered_jobs()` でジョブを届いた順に1件ずつ処理する。
- `Service::add` で部品(`Module`)を載せる。部品は `before_run` で、`run` の直前に登録を確定できる。
- プロセス内通信では何も保存しない。

### 型に宛先を結びつける

名前と応答の型を、送る型に一度だけ書いておく。打ち間違いや型の取り違えがコンパイルエラーになる。

```rust,ignore
use nekobus::{Event, Job, Rpc, ServiceName};

enum Name { Example }
impl ServiceName for Name {
    fn name(&self) -> &'static str {
        match self { Self::Example => "example" }
    }
}

#[derive(Serialize, Deserialize, Rpc)]
#[rpc(Name::Example -> u32)] // 返事がなければ `-> ..` を省く
struct Double(u32);

#[derive(Serialize, Deserialize, Job)]
#[job(Name::Example)]
struct Work { id: u64 }

#[derive(Serialize, Deserialize, Event)]
#[event(Name::Example)] // `#[event(Name::Example, durable)]` なら、落ちているサービスにも起動後に届く
struct Counted { count: u32 }

service.serve(|_ctx, Double(x)| async move { Ok(x * 2) });
let y = ctx.request(&Double(21)).await?; // u32
```

通信名は型名から決まる(`GetBalance` → `get_balance`、イベントは `example.counted` のようにサービス名が付く)。型名を変えると通信名も変わるので、送る側と受ける側を両方とも更新する。未処理のジョブが残る場合などは、`#[job(Name::Example, name = "work")]` のように固定する。trait を手で実装してもよい。

| trait | 送る側 | 受ける側 | 対応する文字列版 |
|---|---|---|---|
| `Rpc` | `request` | `serve` | `call` / `handle` |
| `Job` | `submit` | `serve_job` | `send` / `handle_job` |
| `Event` | `publish` | `subscribe` | `emit` / `on_event`(`DURABLE = true` なら `emit_durable` / `on_durable_event`) |

### エラーを返す

呼び出し元が原因で断ることは、返事の型に `Result` で書く。受ける側は `Answer<T, 断る理由>` を返す。`?` は、内部の問題にも断る理由にも使える。

```rust,ignore
#[derive(Serialize, Deserialize, Rpc)]
#[rpc(Name::Bank -> Result<Balance, Refusal>)]
struct Withdraw { user: u64, amount: u64 }

#[derive(Debug, Serialize, Deserialize, nekobus::Refusal)]
enum Refusal { NotFound, NotEnoughBalance { balance: u64 } }

// 受ける側。違う型の理由を返すとコンパイルエラーになる
async fn withdraw(_ctx: Ctx, req: Withdraw) -> Answer<Balance, Refusal> {
    let account = find(req.user).await?;             // 内部の問題(anyhow::Error)
    let account = account.ok_or_else(Refusal::not_found)?; // 断る
    if account.balance < req.amount {
        return Err(Refusal::not_enough_balance(account.balance));
    }
    // ..
}
service.serve(withdraw);

// 呼ぶ側
match ctx.request(&withdraw).await {
    Ok(Ok(balance)) => {}                // 成功
    Ok(Err(refusal)) => {}               // 断られた。型で分けられる
    Err(CallError::Internal(text)) => {} // 相手の中の問題(DB の失敗など)。text は人が読むためのもの
    Err(e) => {}                         // 相手が止まっている、時間切れ、通信の失敗
}
```

`#[derive(Refusal)]` は、理由ごとに小文字の関数(`Refusal::not_enough_balance(..)`)を作る。引数は書いた順で、文字列は `&str` のまま渡せる。`Refusal::NotEnoughBalance { .. }.into()` と書いてもよい。

断ることのない操作は、`anyhow::Result<T>` を返す。`anyhow` 以外のエラーを `Answer` の中で `?` するときは、`.context("..")?` を挟む。

`Internal` になるものは、受けた側のログと管理者への知らせにも出る。`Timeout` は、実行されたかどうか分からない。

### 自分の型から、見せる型に変換する

DB の行などの内部の型は他のモジュールに渡さず、見せる分だけの型に写す。

```rust,ignore
// 見せる型(common に置く)には、変換先にできる印を付ける
#[derive(Serialize, Deserialize, nekobus::Shared)]
pub struct Balance { pub user: u64, pub amount: u64, pub can_borrow: bool }
```

```rust,ignore
use nekobus::Share;

#[record]
#[derive(Debug, Clone, Default, Share)]
#[share(Balance, can_borrow = |a| a.can_borrow())] // 計算して入れる項目
pub struct Account {
    #[key]
    pub user: u64,       // 同じ名前なら何も書かない
    #[share(amount)]
    pub balance: u64,    // 名前が違う
    pub memo: String,    // Balance にないので渡さない
}

let shown: Balance = account.into();
```

見せる型の項目を埋められないと、コンパイルエラーになる。同じ名前でも渡したくない項目には `#[share(skip)]` を付ける。`Option` や `Vec` の中身の変換は、計算して入れる。変換先は1つだけで、2つ目からは `From` を手で書く。中身のない enum にも使える。

### 警告とエラーを管理者に知らせる

`tracing::warn!`、`tracing::error!`、パニック、`run` の終了理由は、stderr に出るほか、永続イベント `SERVICE_REPORT`(中身は `Report`)としても流れる。nekocord の `Host::report_to` を使うと、Discord に投稿される。

```rust,ignore
Service::nats("myproj", "bank", &nats_url()).await?
    .run_with(async |service| {
        // ここの失敗(DB に接続できないなど)も伝わる
        db::DB.connect("myproj", service.name()).await?;
        service.serve(..);
        Ok(())
    })
    .await

tracing::error!("残高が合いません");     // 警告とエラー
ctx.notify("月次の集計が終わりました").await?; // それ以外で伝えたいこと
```

- 同じ内容は10分に1回、全体では1分に10件まで。省いた件数は後で伝える。
- NATS につながらない間は届かない(stderr には出る)。
- stderr に出す範囲は `RUST_LOG` で変えられる。知らせる範囲は変わらない。
- `tracing` の subscriber を自分で設定すると、パニックと `notify` 以外は届かない。

## 状態・設定

```rust,ignore
static CONFIG: Shared<Config> = Shared::toml("config.toml");
static COUNT: Var<u32> = Var::new(0);

let name = CONFIG.get().name.clone();
CONFIG.update(|c| c.name = "x".into())?; // 保存してから反映
```

## DB

プロジェクト名を Namespace、モジュール名を、データベース名とそのデータベース専用のユーザー名にする。テーブルは構造体で定義する。

```toml
nekobus-db = { git = "https://github.com/Nekozuki0509/nekobus" }
```

```rust,ignore
use nekobus_db::{Database, Link, Table, record, value};

#[record(table = "account", index(guild, balance))] // table を省くと構造体の名前(snake_case)
#[derive(Debug, Clone, Default)]
pub struct Account {
    #[key]
    pub user: String,
    #[unique]
    pub name: Option<String>,
    #[index]
    pub balance: u64,
    #[default(0)]
    pub debt: u64,
    pub guild: Option<Link<Guild>>, // 他のテーブルへの参照
    pub history: Vec<Entry>,
}

#[value] // 列の中に入れる構造体。中身のない enum にも使える
#[derive(Debug, Clone, Default)]
pub struct Entry { pub reason: String, pub amount: i64 }

pub static DB: Database = Database::new().table::<Account>().table::<Guild>();
pub static ACCOUNTS: Table<Account> = Table::new(&DB);

DB.connect("myproj", "bank").await?; // 起動時に1回。テーブル、列、索引の定義も適用する
```

### 1行ずつ

```rust,ignore
ACCOUNTS.get(user).await?;                              // Option<Account>
ACCOUNTS.create(account).await?;                        // 主キーが同じ行があればエラー
ACCOUNTS.insert([a, b]).await?;                         // まとめて作る
ACCOUNTS.put(account).await?;                           // なければ作り、あれば上書き
ACCOUNTS.update(user, |a| a.balance += 10).await?;      // 読んで変えて書く。行がなければ None
ACCOUNTS.upsert(user, |a| a.balance += 10).await?;      // 行がなければ Default から作る
ACCOUNTS.delete(user).await?;                           // 消した行
```

`update` と `upsert` は、同時に書かれたら読み直してやり直すので、足し算が失われない。やり直すと渡した処理も再び呼ばれる。

### 検索、集計、まとめて変更

```rust,ignore
ACCOUNTS.filter(Account::BALANCE.gt(100).and(Account::NAME.is_some()))
    .order_desc(Account::BALANCE).limit(10).await?;     // Vec<Account>
ACCOUNTS.filter(Account::DEBT.gt(0))
    .set(Account::DEBT, Account::DEBT + 10).await?;     // 変えた後の行
ACCOUNTS.filter(Account::BALANCE.eq(0)).delete().await?; // 消した行
ACCOUNTS.all().select((Account::USER, Account::BALANCE)).await?; // Vec<(String, u64)>
ACCOUNTS.all().sum(Account::BALANCE).await?;            // count / avg / min / max / exists / first も
ACCOUNTS.all().group_by(Account::DEBT).select((count(), Account::BALANCE.sum())).await?;
ACCOUNTS.all().fetch(Account::GUILD).await?;            // 参照先も読む。`account.guild` の `value()` で取り出す
```

- 比較: `eq ne gt ge lt le one_of`、`Option`: `is_none is_some`、配列: `has len`、文字列: `contains starts_with ends_with lowercase`。`and`、`or`、`!` でつなぐ。
- 用意のない条件は `raw("string::len(name) > $n").bind("n", 5)`、文全体なら `DB.query("..")?`。

### トランザクション

```rust,ignore
DB.transaction(async |tx| {
    let accounts = ACCOUNTS.on(&tx);
    accounts.upsert(from, |a| a.balance -= 10).await?;
    accounts.upsert(to, |a| a.balance += 10).await?;
    anyhow::Ok(())
}).await?;
```

`Err` を返すと、理由によらず全部取り消す。断ることがあるなら、結果を `Answer<T, Refusal>` で受け、`Err(Refusal::NotFound.into())` か `?` で抜ける(`Ok(Err(..))` は書き込みが残るので、実行時にエラーになる)。
ぶつかると最初からやり直すので、中で送信などをしない。中では `ACCOUNTS` ではなく、`on(&tx)` したものを使う。

### 依頼する側が持つトランザクション

DB を持つ側は、使わせる操作を `serve_tx` で登録する。処理はトランザクションの中で動き、`Err` で全部取り消される。

```rust,ignore
use nekobus_db::{ServeTx as _, Tx};

service.serve_tx(&DB, withdraw);

async fn withdraw(tx: &Tx, req: Withdraw) -> Answer<Account, Refusal> {
    let accounts = ACCOUNTS.on(tx);
    let mut account = accounts.get(&req.id).await?.ok_or_else(|| Refusal::not_found(&req.id))?;
    if account.balance < req.amount {
        return Err(Refusal::not_enough_balance(account.balance));
    }
    account.balance -= req.amount;
    Ok(accounts.put(account).await?) // DB の型のまま返せる
}
```

返した型は、`#[rpc(..)]` に書いた型へ `serve_tx` が `From` で変換する(`#[derive(Share)]` が作るものでよい)。その場に書くなら `|tx: Tx, req: Withdraw| async move { .. }`。クロージャは `&Tx` では受けられず、最後の `.into()` は付けない。

頼む側は、1つなら `ctx.request`、まとめるなら `ctx.transaction` を使う。DB には触れない。

```rust,ignore
/// 起こり得る失敗を並べる。`?` で自動で振り分けられる
#[derive(Debug, nekobus::TxError)]
enum BuyError {
    Withdraw(withdraw::Refusal),
    Give(give_item::Refusal),
    Internal(anyhow::Error), // 内部の問題、通信の失敗
}

let result: Result<(), BuyError> = ctx.transaction([Name::Bank, Name::Shop], async |tx| {
    let account = tx.request(&GetAccount { id }).await?; // 読んだ結果で、次を決められる
    tx.request(&Withdraw { id, amount: price(&account) }).await?;
    tx.request(&GiveItem { id, item }).await?;
    Ok(())
}).await;

match result {
    Ok(()) => {}
    Err(BuyError::Withdraw(withdraw::Refusal::NotEnoughBalance { balance })) => {}
    Err(BuyError::Withdraw(withdraw::Refusal::NotFound)) => {}
    Err(BuyError::Give(give_item::Refusal::Full)) => {}
    Err(BuyError::Internal(e)) => return Err(e),
}
```

結果の型は3通りから選ぶ。

| 結果の型 | 使うとき |
|---|---|
| `Result<T, BuyError>` | 断る理由が2種類以上。書き忘れや分け忘れはコンパイルエラーになる |
| `Answer<T, withdraw::Refusal>` | 断る理由が1種類 |
| `anyhow::Result<T>` | 理由を分けない(最後を `anyhow::Ok(())` と書く) |

- サービスが1つなら `Name::Bank` だけを渡す。
- 1つでも失敗するか断られると、全部取り消される。
- 依頼が5秒途切れるか、頼む側が落ちると、取り消される。
- ぶつかると最初からやり直すので、中で送信などをしない。
- 複数のサービスを使う間は、そのサービスへの他の書き込みが待つ(読み取りは待たない)。`DB.query(..)` で書き込むと待たないので、使わない。
- 複数のサービスで、確定の途中に誰かが落ちても、起動した後に自動で続きを反映する。その間に状況が変わって断られた場合だけは、管理者に知らせるので手で直す。そのための記録を、各データベースの `nekobus_tx` テーブルに30日残す。

### 主キー、関係、変更の監視

- 主キーは `String`、`Uuid`、整数。複数の項目に `#[key]` を付けると組み合わせになり、`get((guild, user))` のように渡す。`#[key(auto)] pub id: String` は、空のまま `create` すると DB が決める。
- `#[from]` と `#[to]` を付けた `Link` があると、2つの行をつなぐテーブルになる。端の行を消すと、つながりも消える。
- `ACCOUNTS.live().await?` は、これから起きる変更(`Change::Created` など)のストリーム。

### 構造体を変えたとき

- 列を足す: `Option` にするか `#[default(..)]` を付ける。今ある行にも入る。
- 列を消す: DB のデータは残し、警告だけを出す。消す SQL は警告に書いてある。
- 型を変える: 今ある値が全部合えばそのまま変わる。合わなければ起動時にエラーになり、データは変えない。`#[convert("<int>$value", 0)]` で変換方法と、できないときの値を決める。
- 構造体で書けない定義は `Database::new().schema("DEFINE ..")`。

### 接続の設定

接続先は環境変数 `NEKOBUS_DB_URL`(既定 `ws://127.0.0.1:8000`)、`NEKOBUS_DB_PASSWORD`。設定ファイルから読むなら `nekobus_db::Config` を使う。

モジュールを足すときは、root で一度だけユーザーを作る(名前に `-` があるときは `` ` `` で囲む)。

```sql
DEFINE NAMESPACE IF NOT EXISTS myproj;
USE NS myproj;
DEFINE DATABASE IF NOT EXISTS werewolf;
USE DB werewolf;
DEFINE USER werewolf ON DATABASE PASSWORD '...' ROLES EDITOR;
```

`DB.client()?` は SDK のクライアント。SDK 用の型に `SurrealValue` を derive するときは `#[surreal(crate = "nekobus_db::surrealdb::types")]` を付ける。

## テスト

```sh
cargo test
nats-server -a 127.0.0.1 -js -sd ./nats-data &
NEKOBUS_TEST_NATS=nats://127.0.0.1:4222 cargo test
# DB: `surreal start --user root --pass root memory` を起動してから
NEKOBUS_TEST_DB=ws://127.0.0.1:8000 cargo test -p nekobus-db
```
