//! テーブルの読み書き。

use std::marker::PhantomData;

use anyhow::{Context as _, Result, anyhow, bail};
use futures::{Stream, StreamExt};
use surrealdb::{
    Notification,
    types::{Action, Array, Object, RecordId, RecordIdKey, Value},
};

use crate::{
    Database, IntoExpr, Key, Query, Tx,
    database::Exec,
    expr::Sql,
    schema::TableSchema,
};

/// テーブルの行。[`macro@crate::record`] で実装する。
pub trait Record: Sized + Send + Sync + 'static {
    type Key: Key;
    const TABLE: &'static str;
    const RELATION: Option<(&'static str, &'static str)>;
    fn schema() -> TableSchema;
    /// 主キー。自動で決める場合は `None`。
    fn key(&self) -> Result<Option<RecordIdKey>>;
    fn set_key(&mut self, key: RecordIdKey) -> Result<()>;
    /// 主キー以外の列。
    fn columns(&self) -> Vec<(&'static str, Value)>;
    fn from_columns(key: RecordIdKey, columns: Object) -> Result<Self>;
}

pub(crate) fn from_row<R: Record>(row: Value) -> Result<R> {
    let mut object = crate::column::object(row)?;
    let Some(Value::RecordId(id)) = object.remove("id") else { bail!("{} の行に id がありません", R::TABLE) };
    let name = format!("{}:{:?}", R::TABLE, id.key);
    R::from_columns(id.key, object).with_context(|| format!("{name} を読めません"))
}

pub(crate) fn from_rows<R: Record>(rows: Vec<Value>) -> Result<Vec<R>> {
    rows.into_iter().map(from_row).collect()
}

/// テーブル。`static` に置いて使う。
pub struct Table<R> {
    db: &'static Database,
    _r: PhantomData<fn() -> R>,
}

/// トランザクションの中のテーブル。[`Table`] と同じ操作ができる。
pub struct TableIn<'a, R> {
    exec: Exec<'a>,
    _r: PhantomData<fn() -> R>,
}

impl<R: Record> Table<R> {
    pub const fn new(db: &'static Database) -> Self {
        Self { db, _r: PhantomData }
    }

    /// トランザクションの中で使う。
    pub fn on<'a>(&self, tx: &'a Tx) -> TableIn<'a, R> {
        TableIn { exec: Exec::Tx(tx), _r: PhantomData }
    }

    fn direct(&self) -> TableIn<'static, R> {
        TableIn { exec: Exec::Db(self.db), _r: PhantomData }
    }

    pub async fn get(&self, key: impl Into<R::Key>) -> Result<Option<R>> {
        self.direct().get(key).await
    }

    /// 全件。
    pub fn all(&self) -> Query<'static, R> {
        self.direct().all()
    }

    /// 条件に合う行。続けて `order_by`、`limit`、`set`、`delete` などを付けられる。
    pub fn filter(&self, condition: impl IntoExpr<bool>) -> Query<'static, R> {
        self.all().filter(condition)
    }

    /// 新しい行を作る。同じ主キーがあればエラー。
    pub async fn create(&self, row: R) -> Result<R> {
        self.direct().create(row).await
    }

    /// まとめて作る。1つでも作れなければ、全部作らない。
    pub async fn insert(&self, rows: impl IntoIterator<Item = R>) -> Result<Vec<R>> {
        self.direct().insert(rows).await
    }

    /// 行を書く。なければ作る。
    pub async fn put(&self, row: R) -> Result<R> {
        self.direct().put(row).await
    }

    /// 消した行を返す。なければ `None`。
    pub async fn delete(&self, key: impl Into<R::Key>) -> Result<Option<R>> {
        self.direct().delete(key).await
    }

    /// 読んで、変えて、書く。行がなければ何もせず `None`。
    ///
    /// 他の書き込みとぶつかると、新しい値を読み直してやり直す。
    pub async fn update(&self, key: impl Into<R::Key>, f: impl Fn(&mut R) + Send + Sync) -> Result<Option<R>> {
        let key = key.into();
        let (key, f) = (&key, &f);
        self.db.transaction(|tx| async move { self.on(&tx).update_key(key, f).await }).await
    }

    /// [`Table::update`] と同じ。行がなければ `Default` から始めて作る。
    pub async fn upsert(&self, key: impl Into<R::Key>, f: impl Fn(&mut R) + Send + Sync) -> Result<R>
    where
        R: Default,
    {
        let key = key.into();
        let (key, f) = (&key, &f);
        self.db.transaction(|tx| async move { self.on(&tx).upsert_key(key, f).await }).await
    }

    /// これから起きる変更を受け取る。
    pub async fn live(&self) -> Result<impl Stream<Item = Result<Change<R>>> + Send + Unpin + use<R>> {
        let db = self.db.client()?;
        let sql = format!("LIVE SELECT * FROM `{}`", R::TABLE);
        let stream = db.query(sql).await?.check()?.stream::<Notification<Value>>(0)?;
        Ok(Box::pin(stream.filter_map(|item| async {
            let item = match item {
                Ok(item) => item,
                Err(e) => return Some(Err(e.into())),
            };
            let change: fn(R) -> Change<R> = match item.action {
                Action::Create => Change::Created,
                Action::Update => Change::Updated,
                Action::Delete => Change::Deleted,
                _ => return Some(Err(anyhow!("変更の監視が止められました"))),
            };
            Some(from_row(item.data).map(change))
        })))
    }
}

/// [`Table::live`] で届く変更。
#[derive(Debug, Clone, PartialEq)]
pub enum Change<R> {
    Created(R),
    Updated(R),
    Deleted(R),
}

fn id<R: Record>(key: RecordIdKey) -> Value {
    Value::RecordId(RecordId::new(R::TABLE, key))
}

fn assign(sql: &mut Sql, columns: Vec<(&'static str, Value)>) {
    for (i, (name, value)) in columns.into_iter().enumerate() {
        sql.push(if i == 0 { " SET " } else { ", " }).push(format!("`{name}` = ")).bind(value);
    }
}

fn row_object<R: Record>(row: &R) -> Result<Value> {
    let mut object = Object::new();
    if let Some(key) = row.key()? {
        object.insert("id", id::<R>(key));
    }
    for (name, value) in row.columns() {
        object.insert(name, value);
    }
    Ok(Value::Object(object))
}

impl<'a, R: Record> TableIn<'a, R> {
    async fn run(&self, sql: Sql) -> Result<Vec<R>> {
        from_rows(self.exec.run(R::TABLE, sql).await?)
    }

    async fn one(&self, sql: Sql) -> Result<Option<R>> {
        Ok(self.run(sql).await?.into_iter().next())
    }

    async fn get_key(&self, key: &R::Key) -> Result<Option<R>> {
        let mut sql = Sql::text("SELECT * FROM ");
        sql.bind(id::<R>(key.to_key()?));
        self.one(sql).await
    }

    pub async fn get(&self, key: impl Into<R::Key>) -> Result<Option<R>> {
        self.get_key(&key.into()).await
    }

    pub fn all(&self) -> Query<'a, R> {
        Query::new(self.exec)
    }

    pub fn filter(&self, condition: impl IntoExpr<bool>) -> Query<'a, R> {
        self.all().filter(condition)
    }

    pub async fn create(&self, row: R) -> Result<R> {
        self.insert([row]).await?.pop().context("作った行が返ってきません")
    }

    pub async fn insert(&self, rows: impl IntoIterator<Item = R>) -> Result<Vec<R>> {
        let rows = rows.into_iter().map(|r| row_object(&r)).collect::<Result<Vec<_>>>()?;
        if rows.is_empty() {
            return Ok(Vec::new());
        }
        let relation = if R::RELATION.is_some() { "RELATION " } else { "" };
        let mut sql = Sql::text(format!("INSERT {relation}INTO `{}` ", R::TABLE));
        sql.bind(Value::Array(Array::from(rows)));
        self.run(sql).await
    }

    pub async fn put(&self, row: R) -> Result<R> {
        let Some(key) = row.key()? else { return self.create(row).await };
        // 参照の両端は後から変えられず、UPSERT でも作れない
        let relation = R::RELATION.is_some();
        let mut columns = row.columns();
        if relation {
            columns.retain(|(name, _)| !["in", "out"].contains(name));
        }
        let mut sql = Sql::text(if relation { "UPDATE " } else { "UPSERT " });
        sql.bind(id::<R>(key));
        assign(&mut sql, columns);
        match self.one(sql).await? {
            Some(row) => Ok(row),
            None => self.create(row).await,
        }
    }

    pub async fn delete(&self, key: impl Into<R::Key>) -> Result<Option<R>> {
        let mut sql = Sql::text("DELETE ");
        sql.bind(id::<R>(key.into().to_key()?)).push(" RETURN BEFORE");
        self.one(sql).await
    }

    async fn update_key(&self, key: &R::Key, f: &(impl Fn(&mut R) + Send + Sync)) -> Result<Option<R>> {
        let Some(mut row) = self.get_key(key).await? else { return Ok(None) };
        f(&mut row);
        row.set_key(key.to_key()?)?;
        self.put(row).await.map(Some)
    }

    async fn upsert_key(&self, key: &R::Key, f: &(impl Fn(&mut R) + Send + Sync)) -> Result<R>
    where
        R: Default,
    {
        let mut row = self.get_key(key).await?.unwrap_or_default();
        row.set_key(key.to_key()?)?;
        f(&mut row);
        row.set_key(key.to_key()?)?;
        self.put(row).await
    }

    pub async fn update(&self, key: impl Into<R::Key>, f: impl Fn(&mut R) + Send + Sync) -> Result<Option<R>> {
        self.update_key(&key.into(), &f).await
    }

    pub async fn upsert(&self, key: impl Into<R::Key>, f: impl Fn(&mut R) + Send + Sync) -> Result<R>
    where
        R: Default,
    {
        self.upsert_key(&key.into(), &f).await
    }
}
