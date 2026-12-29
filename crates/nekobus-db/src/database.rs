//! 接続とトランザクション。

use std::{
    future::Future,
    hash::BuildHasher,
    sync::{Arc, OnceLock},
    time::Duration,
};

use anyhow::{Context as _, Result, anyhow};
use nekobus::TxError;
use surrealdb::{
    engine::any::Any,
    method::{Query as RawQuery, Transaction},
    types::{QueryError, Value},
};

use tokio::sync::{RwLock, RwLockReadGuard};

use crate::{Config, Db, Record, expr::Sql, remote::Remote, schema::TableSchema};

const MAX: usize = 64;
/// 他の書き込みとぶつかったときに、やり直す回数。
const RETRIES: u32 = 30;

/// (テーブル名, 定義)
type Registered = (&'static str, fn() -> TableSchema);

/// このモジュールのデータベース。`static` に置いて使う。
pub struct Database {
    db: OnceLock<Db>,
    tables: [Option<Registered>; MAX],
    extra: [Option<&'static str>; MAX],
    /// 書き込みは共有で持ち、複数のサービスにまたがるトランザクションは独占する
    pub(crate) gate: RwLock<()>,
    pub(crate) remote: Remote,
}

impl Default for Database {
    fn default() -> Self {
        Self::new()
    }
}

impl Database {
    pub const fn new() -> Self {
        Self { db: OnceLock::new(), tables: [None; MAX], extra: [None; MAX], gate: RwLock::const_new(()), remote: Remote::new() }
    }

    /// 使うテーブルを登録する。接続したときに定義を適用する。
    pub const fn table<R: Record>(mut self) -> Self {
        let mut i = 0;
        while self.tables[i].is_some() {
            i += 1;
        }
        self.tables[i] = Some((R::TABLE, R::schema));
        self
    }

    /// 構造体で書けない定義を足す。接続するたびに実行するので、`OVERWRITE` か `IF NOT EXISTS` を付ける。
    pub const fn schema(mut self, sql: &'static str) -> Self {
        let mut i = 0;
        while self.extra[i].is_some() {
            i += 1;
        }
        self.extra[i] = Some(sql);
        self
    }

    /// 環境変数の設定([`Config::from_env`])で接続し、定義を適用する。
    pub async fn connect(&self, project: &str, module: &str) -> Result<()> {
        self.open(Config::from_env()?.connect(project, module).await?).await
    }

    /// 接続済みのクライアントを使い、定義を適用する。
    pub async fn open(&self, db: Db) -> Result<()> {
        for (_, schema) in self.tables.iter().flatten() {
            schema().apply(&db).await?;
        }
        for sql in self.extra.iter().flatten() {
            db.query(*sql).await.and_then(|r| r.check()).with_context(|| sql.to_string())?;
        }
        self.db.set(db).ok().context("DB は接続済みです")
    }

    /// SDK のクライアント。
    pub fn client(&self) -> Result<&Db> {
        self.db.get().context("DB に接続していません。先に connect を呼んでください")
    }

    /// SurrealQL をそのまま実行する。
    pub fn query<'a>(&'a self, sql: &'a str) -> Result<RawQuery<'a, Any>> {
        Ok(self.client()?.query(sql))
    }

    /// 書き込む間持っておく。複数のサービスにまたがるトランザクションが終わるまで待つ。
    async fn writing(&self) -> Result<RwLockReadGuard<'_, ()>> {
        tokio::time::timeout(Duration::from_secs(10), self.gate.read()).await.context(
            "他のトランザクションが終わらないので、書き込めません(トランザクションの中では TABLE.on(&tx) を使ってください)",
        )
    }

    /// 全部が反映されるか、全部取り消されるかのどちらかにする。`Err` を返すと取り消す。
    ///
    /// 断ることがあるなら、結果を `Answer<T, Refusal>` で受け、`Err(Refusal::NotFound.into())` のように `Err` で抜ける。`Ok(Err(..))` は、取り消し忘れになるので使えない。
    ///
    /// 他の書き込みとぶつかると最初からやり直すので、中では DB の操作だけを行う。
    ///
    /// ```ignore
    /// DB.transaction(async |tx| {
    ///     let accounts = ACCOUNTS.on(&tx);
    ///     accounts.upsert(&from, |a| a.balance -= 10).await?;
    ///     accounts.upsert(&to, |a| a.balance += 10).await?;
    ///     anyhow::Ok(())
    /// }).await?;
    /// ```
    pub async fn transaction<T, E, Fut>(&self, f: impl Fn(Tx) -> Fut + Send + Sync) -> Result<T, E>
    where
        T: Send,
        E: TxError,
        Fut: Future<Output = Result<T, E>> + Send,
    {
        if std::any::type_name::<T>().starts_with("core::result::Result<") {
            return Err(anyhow!(
                "transaction の中から Ok(Err(..)) を返すと、書き込みが残ります。断るときも Err(理由.into()) か ? で抜けてください"
            )
            .into());
        }
        self.attempt(f, |r| r.as_ref().map(|_| ()).map_err(E::internal), |e| Err(e.into())).await
    }

    /// `check` が失敗とみなしたら取り消し、ぶつかったならやり直す。
    pub(crate) async fn attempt<X: Send, Fut: Future<Output = X> + Send>(
        &self,
        f: impl Fn(Tx) -> Fut + Send + Sync,
        check: fn(&X) -> std::result::Result<(), Option<&anyhow::Error>>,
        failed: fn(anyhow::Error) -> X,
    ) -> X {
        let _gate = match self.writing().await {
            Ok(gate) => gate,
            Err(e) => return failed(e),
        };
        let mut attempt = 0;
        loop {
            let tx = match Tx::begin(self).await {
                Ok(tx) => tx,
                Err(e) => return failed(e),
            };
            let result = f(tx.clone()).await;
            let (result, conflict) = match check(&result).map_err(|e| e.is_some_and(is_conflict)) {
                Ok(()) => match tx.commit().await {
                    Ok(()) => return result,
                    Err(e) => {
                        let conflict = is_conflict(&e);
                        (failed(e), conflict)
                    }
                },
                Err(conflict) => {
                    tx.cancel().await;
                    (result, conflict)
                }
            };
            if !wait_for_retry(&mut attempt, conflict).await {
                return result;
            }
        }
    }
}

/// 実行中のトランザクション。`TABLE.on(&tx)` で使う。
#[derive(Clone)]
pub struct Tx(Arc<Transaction<Any>>);

impl Tx {
    pub(crate) async fn begin(db: &Database) -> Result<Self> {
        Ok(Self(Arc::new(db.client()?.clone().begin().await?)))
    }

    pub(crate) async fn commit(self) -> Result<()> {
        let tx = Arc::into_inner(self.0).context("tx は、トランザクションの処理が終わるまでに手放してください")?;
        tx.commit().await?;
        Ok(())
    }

    pub(crate) async fn cancel(self) {
        if let Some(tx) = Arc::into_inner(self.0) {
            let _ = tx.cancel().await;
        }
    }

    /// SurrealQL をそのまま実行する。
    pub fn query<'a>(&'a self, sql: &'a str) -> RawQuery<'a, Any> {
        self.0.query(sql)
    }
}

pub(crate) fn is_conflict(error: &anyhow::Error) -> bool {
    error.chain().any(|e| {
        let kind = e.downcast_ref::<surrealdb::Error>().and_then(|e| e.query_details());
        matches!(kind, Some(QueryError::TransactionConflict)) || e.to_string().contains("can be retried")
    })
}

/// 他の書き込みとぶつかったなら、少し待って `true`(やり直す)を返す。
async fn wait_for_retry(attempt: &mut u32, conflict: bool) -> bool {
    if !conflict || *attempt >= RETRIES {
        return false;
    }
    *attempt += 1;
    // 同時に失敗した相手とずれるように、範囲を広げながらランダムに待つ
    let range = (4_u64 << (*attempt).min(6)) * 1000;
    let random = std::hash::RandomState::new().hash_one(*attempt);
    tokio::time::sleep(Duration::from_micros(random % range)).await;
    true
}

/// どこで実行するか。
#[derive(Clone, Copy)]
pub(crate) enum Exec<'a> {
    Db(&'static Database),
    Tx(&'a Tx),
}

impl Exec<'_> {
    /// 1文を実行し、結果の行を返す。
    pub async fn run(self, table: &'static str, sql: Sql) -> Result<Vec<Value>> {
        let (sql, vars) = sql.render();
        let _gate = match self {
            Exec::Db(database) if !sql.starts_with("SELECT") => Some(database.writing().await?),
            _ => None,
        };
        let mut attempt = 0;
        let result = loop {
            let query = match self {
                Exec::Tx(tx) => tx.0.query(sql.as_str()),
                Exec::Db(database) => {
                    anyhow::ensure!(
                        database.tables.iter().flatten().any(|(name, _)| *name == table),
                        "Database に {table} のテーブルが登録されていません(.table::<..>() を足してください)"
                    );
                    database.client()?.query(sql.as_str())
                }
            };
            let result = query.bind(vars.clone()).await.and_then(|r| r.check()).with_context(|| sql.clone());
            // トランザクションの中なら、全体をやり直す
            let retry = |e| matches!(self, Exec::Db(_)) && is_conflict(e);
            match result {
                Err(e) if wait_for_retry(&mut attempt, retry(&e)).await => {}
                other => break other,
            }
        };
        match result?.take::<Value>(0)? {
            Value::Array(rows) => Ok(rows.into_vec()),
            Value::None | Value::Null => Ok(Vec::new()),
            row => Ok(vec![row]),
        }
    }
}
