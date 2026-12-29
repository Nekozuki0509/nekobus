//! 実際の SurrealDB で確かめる。`NEKOBUS_TEST_DB`(例: ws://127.0.0.1:8000、root/root)がなければ飛ばす。

use std::{collections::BTreeMap, time::Duration};

use futures::StreamExt;
use nekobus_db::{
    Change, Database, Datetime, Db, Expr, Link, Table, count, raw, record, surrealdb::opt::auth::Root, value,
};

async fn client(name: &str) -> Option<Db> {
    let url = std::env::var("NEKOBUS_TEST_DB").ok()?;
    let db = nekobus_db::surrealdb::engine::any::connect(url).await.unwrap();
    db.signin(Root { username: "root".into(), password: "root".into() }).await.unwrap();
    db.query(format!("REMOVE NAMESPACE IF EXISTS `{name}`; DEFINE NAMESPACE `{name}`; USE NS `{name}`; DEFINE DATABASE main;"))
        .await.unwrap().check().unwrap();
    db.use_ns(name).use_db("main").await.unwrap();
    Some(db)
}

#[value]
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub enum Rank {
    #[default]
    Normal,
    #[rename("VIP")]
    Special,
}

#[value]
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Entry {
    pub reason: String,
    pub amount: i64,
    pub note: Option<String>,
}

#[value]
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Loose {
    pub tags: BTreeMap<String, u32>,
}

#[record]
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Guild {
    #[key]
    pub id: u64,
    pub name: String,
}

#[record(table = "account", index(rank, balance))]
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Account {
    #[key]
    pub user: String,
    #[unique]
    pub name: Option<String>,
    #[index]
    pub balance: u64,
    #[default(0)]
    pub debt: u64,
    #[default(Rank::Normal)]
    pub rank: Rank,
    pub history: Vec<Entry>,
    pub meta: BTreeMap<String, String>,
    pub loose: Vec<Loose>,
    pub wait: Duration,
    pub seen: Option<Datetime>,
    pub r#type: String,
    pub guild: Option<Link<Guild>>,
}

#[record]
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Member {
    #[key]
    pub guild: u64,
    #[key]
    pub user: String,
    pub home: Link<Guild>,
    pub level: u32,
}

#[record]
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Log {
    #[key(auto)]
    pub id: String,
    pub text: String,
}

#[record]
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Friend {
    #[key(auto)]
    pub id: String,
    #[from]
    pub from: Link<Account>,
    #[to]
    pub to: Link<Account>,
    pub since: u32,
}

/// ハンドラの中(`Send` な Future)でも、手元の値を借りて使える。
async fn transfer(from: String, to: String, amount: u64) -> anyhow::Result<u64> {
    ACCOUNTS.upsert(from.as_str(), |a| a.balance += amount).await?;
    ACCOUNTS.update(from.as_str(), |a| a.debt += amount).await?;
    ACCOUNTS.filter(Account::USER.eq(from.as_str())).set(Account::DEBT, 0).await?;
    DB.transaction(async |tx| {
        let accounts = ACCOUNTS.on(&tx);
        accounts.update(from.as_str(), |a| a.balance -= amount).await?;
        accounts.upsert(to.as_str(), |a| a.balance += amount).await?;
        anyhow::Ok(())
    })
    .await?;
    let total = ACCOUNTS.filter(Account::USER.one_of([from.as_str(), to.as_str()])).sum(Account::BALANCE).await?;
    ACCOUNTS.delete(from.as_str()).await?;
    ACCOUNTS.delete(to.as_str()).await?;
    Ok(total)
}

static DB: Database = Database::new()
    .table::<Account>()
    .table::<Guild>()
    .table::<Member>()
    .table::<Log>()
    .table::<Friend>()
    .schema("DEFINE FUNCTION OVERWRITE fn::twice($n: int) { RETURN $n * 2 };");
static ACCOUNTS: Table<Account> = Table::new(&DB);
static GUILDS: Table<Guild> = Table::new(&DB);
static MEMBERS: Table<Member> = Table::new(&DB);
static LOGS: Table<Log> = Table::new(&DB);
static FRIENDS: Table<Friend> = Table::new(&DB);

fn account(user: &str, balance: u64) -> Account {
    Account { user: user.into(), balance, ..Default::default() }
}
fn users(rows: Vec<Account>) -> Vec<String> {
    rows.into_iter().map(|a| a.user).collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn everything() {
    assert!(ACCOUNTS.get("x").await.unwrap_err().to_string().contains("connect"));
    let Some(db) = client("nekobus_table_test").await else { return };
    DB.open(db).await.unwrap();

    // 1行ずつ
    let full = Account {
        user: "full".into(),
        name: Some("ねこ".into()),
        balance: 5,
        debt: 1,
        rank: Rank::Special,
        history: vec![Entry { reason: "a".into(), amount: -3, note: None }],
        meta: BTreeMap::from([("k".into(), "v".into())]),
        loose: vec![Loose { tags: BTreeMap::from([("t".into(), 1)]) }],
        wait: Duration::from_millis(1500),
        seen: Some(Datetime::now()),
        r#type: "t".into(),
        guild: Some(Link::to(1u64)),
    };
    assert_eq!(ACCOUNTS.create(full.clone()).await.unwrap(), full);
    assert_eq!(ACCOUNTS.get("full").await.unwrap(), Some(full.clone()));
    assert!(ACCOUNTS.create(full.clone()).await.is_err());
    assert_eq!(ACCOUNTS.get("none").await.unwrap(), None);
    assert!(ACCOUNTS.create(Account { name: Some("ねこ".into()), ..account("dup", 0) }).await.is_err());
    assert_eq!(ACCOUNTS.put(Account { name: None, ..full.clone() }).await.unwrap().name, None);
    assert_eq!(ACCOUNTS.update("none", |a| a.balance = 1).await.unwrap(), None);
    assert_eq!(ACCOUNTS.update("full", |a| a.balance += 1).await.unwrap().unwrap().balance, 6);
    assert_eq!(ACCOUNTS.upsert("new", |a| a.balance += 1).await.unwrap(), account("new", 1));
    assert_eq!(ACCOUNTS.delete("new").await.unwrap(), Some(account("new", 1)));
    assert_eq!(ACCOUNTS.delete("new").await.unwrap(), None);
    assert!(ACCOUNTS.create(account("", 0)).await.is_err());
    ACCOUNTS.delete("full").await.unwrap();

    // 同時に足しても失われない
    let all = (0..40).map(|_| ACCOUNTS.upsert("hot", |a| a.balance += 1));
    for result in futures::future::join_all(all).await {
        result.unwrap();
    }
    assert_eq!(ACCOUNTS.delete("hot").await.unwrap().unwrap().balance, 40);

    let task = tokio::spawn(transfer("from".into(), "to".into(), 7));
    assert_eq!(task.await.unwrap().unwrap(), 7);

    // まとめて作る、検索
    let rows = [account("a", 10), account("b", 20), account("c", 30), Account { rank: Rank::Special, ..account("d", 30) }];
    assert_eq!(ACCOUNTS.insert(rows.clone()).await.unwrap().len(), 4);
    assert!(ACCOUNTS.insert([account("e", 1), account("a", 1)]).await.is_err());
    assert_eq!(ACCOUNTS.all().count().await.unwrap(), 4);
    let find = |c: Expr<bool>| async { users(ACCOUNTS.filter(c).order_by(Account::USER).await.unwrap()) };
    assert_eq!(find(Account::BALANCE.ge(20)).await, ["b", "c", "d"]);
    assert_eq!(find(Account::BALANCE.eq(10).or(Account::RANK.eq(Rank::Special))).await, ["a", "d"]);
    assert_eq!(find(Account::USER.one_of(["a", "c"])).await, ["a", "c"]);
    assert_eq!(find((!Account::USER.eq("a")).and(Account::BALANCE.lt(30))).await, ["b"]);
    assert_eq!(find(Account::NAME.is_none()).await.len(), 4);
    assert_eq!(find(Account::HISTORY.len().gt(0)).await.len(), 0);
    assert_eq!(find(raw("fn::twice(balance) = $n").bind("n", 40)).await, ["b"]);
    assert_eq!(find(Account::USER.starts_with("a")).await, ["a"]);
    let ordered = ACCOUNTS.all().order_desc(Account::BALANCE).order_desc(Account::USER).skip(1).limit(2);
    assert_eq!(users(ordered.await.unwrap()), ["c", "b"]);
    assert_eq!(ACCOUNTS.all().order_by(Account::USER).first().await.unwrap().unwrap().user, "a");
    assert!(!ACCOUNTS.filter(Account::USER.eq("zz")).exists().await.unwrap());
    assert!(ACCOUNTS.all().exists().await.unwrap());

    // 選ぶ、集計
    let picked = ACCOUNTS.all().order_desc(Account::USER).limit(1).select((Account::USER, Account::BALANCE * 2));
    assert_eq!(picked.await.unwrap(), [("d".to_string(), 60)]);
    assert_eq!(ACCOUNTS.all().order_by(Account::BALANCE).limit(1).select(Account::USER).await.unwrap(), ["a"]);
    assert_eq!(ACCOUNTS.all().sum(Account::BALANCE).await.unwrap(), 90);
    assert_eq!(ACCOUNTS.all().avg(Account::BALANCE).await.unwrap(), Some(22.5));
    assert_eq!(ACCOUNTS.all().max(Account::BALANCE).await.unwrap(), Some(30));
    let none = || ACCOUNTS.filter(Account::USER.eq("zz"));
    assert_eq!(none().min(Account::BALANCE).await.unwrap(), None);
    assert_eq!(none().avg(Account::BALANCE).await.unwrap(), None);
    assert_eq!(none().sum(Account::BALANCE).await.unwrap(), 0);
    assert_eq!(none().count().await.unwrap(), 0);
    let mut groups = ACCOUNTS.all().group_by(Account::BALANCE).select((count(), Account::DEBT.sum())).await.unwrap();
    groups.sort();
    assert_eq!(groups, [(10, (1, 0)), (20, (1, 0)), (30, (2, 0))]);
    let groups = ACCOUNTS.all().group_by((Account::RANK, Account::BALANCE)).select(count()).await.unwrap();
    assert_eq!(groups.len(), 4);

    // 条件で更新、削除
    let changed = ACCOUNTS.filter(Account::BALANCE.gt(10)).set(Account::DEBT, Account::DEBT + 10);
    let changed = changed.set(Account::BALANCE, Account::BALANCE - Account::DEBT).await.unwrap();
    assert_eq!(changed.len(), 3);
    assert!(changed.iter().all(|a| a.debt == 10));
    let top = ACCOUNTS.all().order_by(Account::USER).limit(1).set(Account::BALANCE, 0).await.unwrap();
    assert_eq!(users(top), ["a"]);
    assert!(ACCOUNTS.filter(Account::USER.eq("a")).set(Account::BALANCE, Account::BALANCE - 1).await.is_err());
    let gone = ACCOUNTS.all().order_desc(Account::USER).limit(1).delete().await.unwrap();
    assert_eq!(users(gone), ["d"]);

    // トランザクション
    let result = DB.transaction(async |tx| {
        let accounts = ACCOUNTS.on(&tx);
        accounts.update("b", |a| a.balance = 999).await?;
        assert_eq!(accounts.get("b").await?.unwrap().balance, 999);
        accounts.filter(Account::USER.eq("c")).delete().await?;
        anyhow::bail!("やめる")
    });
    let result: anyhow::Result<()> = result.await;
    assert_eq!(result.unwrap_err().to_string(), "やめる");
    assert_ne!(ACCOUNTS.get("b").await.unwrap().unwrap().balance, 999);
    assert!(ACCOUNTS.get("c").await.unwrap().is_some());

    // 組み合わせた主キー、参照
    GUILDS.create(Guild { id: 1, name: "g".into() }).await.unwrap();
    let member = Member { guild: 1, user: "a".into(), home: Link::to(1u64), level: 3 };
    assert_eq!(MEMBERS.create(member.clone()).await.unwrap(), member);
    assert_eq!(MEMBERS.get((1, "a".to_string())).await.unwrap(), Some(member));
    assert_eq!(MEMBERS.filter(Member::GUILD.eq(1)).order_by(Member::USER).await.unwrap().len(), 1);
    let fetched = MEMBERS.all().fetch(Member::HOME).await.unwrap();
    assert_eq!(fetched[0].home.value().unwrap().name, "g");
    assert_eq!(MEMBERS.filter(Member::HOME.eq(Link::to(1u64))).count().await.unwrap(), 1);

    ACCOUNTS.filter(Account::USER.eq("a")).set(Account::GUILD, Link::to(1u64)).await.unwrap();
    let linked = ACCOUNTS.filter(Account::GUILD.is_some()).fetch(Account::GUILD).await.unwrap();
    assert_eq!(linked[0].guild.as_ref().unwrap().value().unwrap().name, "g");

    // 自動の主キー、関係
    let log = LOGS.create(Log { text: "x".into(), ..Default::default() }).await.unwrap();
    assert!(!log.id.is_empty());
    assert_eq!(LOGS.get(log.id.as_str()).await.unwrap(), Some(log));
    let friend = Friend { from: Link::to("a"), to: Link::to("b"), since: 1, ..Default::default() };
    let friend = FRIENDS.create(friend).await.unwrap();
    assert_eq!(FRIENDS.filter(Friend::FROM.eq(Link::to("a"))).await.unwrap(), std::slice::from_ref(&friend));
    assert_eq!(FRIENDS.update(friend.id.as_str(), |f| f.since = 2).await.unwrap().unwrap().since, 2);
    let both = FRIENDS.all().fetch(Friend::TO).await.unwrap();
    assert_eq!(both[0].to.value().unwrap().user, "b");
    // 端の行を消すと、関係も消える
    ACCOUNTS.delete("b").await.unwrap();
    assert_eq!(FRIENDS.all().count().await.unwrap(), 0);

    // 変更の監視
    let mut live = GUILDS.live().await.unwrap();
    GUILDS.create(Guild { id: 2, name: "n".into() }).await.unwrap();
    GUILDS.update(2u64, |g| g.name = "m".into()).await.unwrap();
    GUILDS.delete(2u64).await.unwrap();
    let mut next = async || tokio::time::timeout(Duration::from_secs(5), live.next()).await.unwrap().unwrap().unwrap();
    assert_eq!(next().await, Change::Created(Guild { id: 2, name: "n".into() }));
    assert_eq!(next().await, Change::Updated(Guild { id: 2, name: "m".into() }));
    assert_eq!(next().await, Change::Deleted(Guild { id: 2, name: "m".into() }));
}

macro_rules! version {
    ($name:ident { $($fields:tt)* }) => {
        mod $name {
            #[nekobus_db::record(table = "item")]
            #[derive(Debug, Clone, Default)]
            pub struct Item { $($fields)* }
            pub async fn open(db: &nekobus_db::Db) -> anyhow::Result<nekobus_db::Table<Item>> {
                let database: &'static _ = Box::leak(Box::new(nekobus_db::Database::new().table::<Item>()));
                database.open(db.clone()).await?;
                Ok(nekobus_db::Table::new(database))
            }
        }
    };
}
version!(v1 { #[key] pub id: String, pub n: String });
version!(needs_default { #[key] pub id: String, pub n: String, pub added: u64 });
version!(v2 { #[key] pub id: String, pub n: String, #[default(3)] pub added: u64, pub maybe: Option<bool> });
version!(changed { #[key] pub id: String, pub n: u64, #[default(3)] pub added: u64 });
version!(v3 { #[key] pub id: String, #[convert("<int>$value", 0)] pub n: u64, #[default(3)] pub added: u64 });
version!(unique { #[key] pub id: String, #[convert("<int>$value", 0)] pub n: u64, #[default(3)] #[unique] pub added: u64 });

#[tokio::test(flavor = "multi_thread")]
async fn changing_the_struct() {
    let Some(db) = client("nekobus_schema_test").await else { return };
    let items = v1::open(&db).await.unwrap();
    items.create(v1::Item { id: "a".into(), n: "12".into() }).await.unwrap();
    items.create(v1::Item { id: "b".into(), n: "x".into() }).await.unwrap();
    v1::open(&db).await.unwrap();

    let error = needs_default::open(&db).await.err().unwrap().to_string();
    assert!(error.contains("#[default(..)]"), "{error}");
    for _ in 0..2 {
        let items = v2::open(&db).await.unwrap();
        let a = items.get("a").await.unwrap().unwrap();
        assert_eq!((a.n.as_str(), a.added, a.maybe), ("12", 3, None));
    }
    items_set(&v2::open(&db).await.unwrap()).await;

    let error = changed::open(&db).await.err().unwrap().to_string();
    assert!(error.contains("#[convert("), "{error}");
    assert_eq!(v2::open(&db).await.unwrap().get("b").await.unwrap().unwrap().n, "x"); // 元のまま
    for _ in 0..2 {
        let items = v3::open(&db).await.unwrap();
        let (a, b) = (items.get("a").await.unwrap().unwrap(), items.get("b").await.unwrap().unwrap());
        assert_eq!((a.n, a.added, b.n), (12, 7, 0));
    }
    v3::open(&db).await.unwrap().update("b", |i| i.added = 7).await.unwrap();
    let error = format!("{:#}", unique::open(&db).await.err().unwrap());
    assert!(error.contains("重複"), "{error}");
}

version!(wide {
    #[key] pub id: String, pub n: u64, pub list: Vec<crate::Entry>, pub map: std::collections::BTreeMap<String, u64>,
    pub maps: Vec<std::collections::BTreeMap<String, u64>>, #[default(super::Rank::Normal)] pub rank: crate::Rank
});
version!(narrow { #[key] pub id: String, pub n: u64 });

#[tokio::test(flavor = "multi_thread")]
async fn removing_columns() {
    let Some(db) = client("nekobus_remove_test").await else { return };
    let map = BTreeMap::from([("k".to_string(), 1)]);
    let row = wide::Item { id: "a".into(), list: vec![Entry::default()], map: map.clone(), maps: vec![map], ..Default::default() };
    wide::open(&db).await.unwrap().create(row).await.unwrap();
    for _ in 0..2 {
        let items = narrow::open(&db).await.unwrap();
        items.put(narrow::Item { id: "b".into(), n: 1 }).await.unwrap();
        items.update("a", |i| i.n += 1).await.unwrap();
        items.delete("b").await.unwrap();
        items.delete("c").await.unwrap();
    }
    // 消した列のデータは残っていて、戻せば読める
    let old = wide::open(&db).await.unwrap().get("a").await.unwrap().unwrap();
    assert_eq!((old.n, old.list.len(), old.map["k"], old.maps[0]["k"]), (2, 1, 1, 1));

    // 空の行があれば、戻せない
    let items = narrow::open(&db).await.unwrap();
    items.put(narrow::Item { id: "c".into(), n: 1 }).await.unwrap();
    let error = wide::open(&db).await.err().unwrap().to_string();
    assert!(error.contains("#[default(..)]"), "{error}");
}

async fn items_set(items: &Table<v2::Item>) {
    items.update("a", |i| i.added = 7).await.unwrap();
}
