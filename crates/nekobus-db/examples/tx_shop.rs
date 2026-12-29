//! `tests/remote.rs` が使う小さなモジュール。`bank` か `shop` として起動する。
//! 使い方の見本: 断るときは `?`、登録は `serve_tx`。

use nekobus::{Rpc, Service, ServiceName};
use nekobus_db::{Database, ServeTx as _, Table, Tx, record};
use serde::{Deserialize, Serialize};

pub enum Name {
    Bank,
    Shop,
}
impl ServiceName for Name {
    fn name(&self) -> &'static str {
        match self {
            Self::Bank => "bank",
            Self::Shop => "shop",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, thiserror::Error)]
pub enum Refusal {
    #[error("{0} がありません")]
    NotFound(String),
    #[error("{need} 必要ですが、{have} しかありません")]
    NotEnough { have: u64, need: u64 },
}

#[derive(Debug, Serialize, Deserialize, Rpc)]
#[rpc(Name::Bank -> Result<u64, Refusal>)]
pub struct Balance(pub String);
#[derive(Debug, Serialize, Deserialize, Rpc)]
#[rpc(Name::Bank -> Result<u64, Refusal>)]
pub struct Withdraw(pub String, pub u64);
#[derive(Debug, Serialize, Deserialize, Rpc)]
#[rpc(Name::Bank -> u64)]
pub struct Deposit(pub String, pub u64);
#[derive(Debug, Serialize, Deserialize, Rpc)]
#[rpc(Name::Shop -> Result<u64, Refusal>)]
pub struct Take(pub String, pub u64);

#[record]
#[derive(Debug, Clone, Default)]
pub struct Row {
    #[key]
    pub id: String,
    pub count: u64,
}

pub static BANK: Database = Database::new().table::<Row>();
pub static ACCOUNTS: Table<Row> = Table::new(&BANK);
pub static SHOP: Database = Database::new().table::<Row>();
pub static STOCK: Table<Row> = Table::new(&SHOP);

async fn subtract(table: &Table<Row>, tx: &Tx, id: &str, amount: u64) -> anyhow::Result<u64> {
    let rows = table.on(tx);
    let mut row = rows.get(id).await?.ok_or_else(|| Refusal::NotFound(id.into()))?;
    // 書いた後で断っても、残らないことを確かめるために、先に書く
    let before = row.count;
    row.count = before.saturating_sub(amount);
    let after = rows.put(row).await?.count;
    if before < amount {
        return Err(Refusal::NotEnough { have: before, need: amount }.into());
    }
    Ok(after)
}

pub fn bank(service: &mut Service) {
    service.serve_tx(&BANK, |tx: Tx, req: Balance| async move {
        let row = ACCOUNTS.on(&tx).get(req.0.as_str()).await?;
        Ok(row.ok_or_else(|| Refusal::NotFound(req.0.clone()))?.count)
    });
    service.serve_tx(&BANK, |tx: Tx, Withdraw(id, amount)| async move {
        subtract(&ACCOUNTS, &tx, &id, amount).await
    });
    service.serve_tx(&BANK, |tx: Tx, Deposit(id, amount)| async move {
        Ok(ACCOUNTS.on(&tx).upsert(id.as_str(), |r| r.count += amount).await?.count)
    });
}

pub fn shop(service: &mut Service) {
    service.serve_tx(&SHOP, |tx: Tx, Take(id, amount)| async move { subtract(&STOCK, &tx, &id, amount).await });
}

#[allow(dead_code)]
#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let [name, prefix, nats, url, ns] = args.as_slice() else { anyhow::bail!("引数が足りません") };
    let client = nekobus_db::surrealdb::engine::any::connect(url).await?;
    let root = nekobus_db::surrealdb::opt::auth::Root { username: "root".into(), password: "root".into() };
    client.signin(root).await?;
    client.use_ns(ns).use_db(name).await?;
    let mut service = Service::nats(prefix, name, nats).await?;
    if name == "bank" {
        BANK.open(client).await?;
        bank(&mut service);
    } else {
        SHOP.open(client).await?;
        shop(&mut service);
    }
    service.run().await
}
