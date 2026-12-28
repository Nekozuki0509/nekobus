//! `filter` から続ける検索、更新、削除、集計。

use std::{future::IntoFuture, marker::PhantomData};

use anyhow::{Context as _, Result};
use futures::{FutureExt, future::BoxFuture};
use surrealdb::types::{Object, Value};

use crate::{
    Column, ColumnType, Expr, Fetch, IntoExpr, Numeric, Record,
    column::field,
    database::Exec,
    expr::Sql,
    table::from_rows,
};

/// 検索。`.await` すると行を返す。
#[must_use = ".await するまで実行しません"]
pub struct Query<'a, R> {
    exec: Exec<'a>,
    filter: Option<Expr<bool>>,
    /// (式, 列名をそのまま使えるか, 降順か)
    order: Vec<(Sql, bool, bool)>,
    limit: Option<u64>,
    skip: Option<u64>,
    fetch: Vec<&'static str>,
    _r: PhantomData<fn() -> R>,
}

impl<'a, R: Record> Query<'a, R> {
    pub(crate) fn new(exec: Exec<'a>) -> Self {
        Self { exec, filter: None, order: Vec::new(), limit: None, skip: None, fetch: Vec::new(), _r: PhantomData }
    }

    /// 重ねると「かつ」になる。「または」は [`Expr::or`]。
    pub fn filter(mut self, condition: impl IntoExpr<bool>) -> Self {
        let condition = condition.into_expr();
        self.filter = Some(match self.filter {
            Some(old) => old.and(condition),
            None => condition,
        });
        self
    }

    /// 小さい順。重ねると、同じ値のときに次の列を使う。
    pub fn order_by<T>(self, column: Column<R, T>) -> Self {
        self.order(column, false)
    }

    /// 大きい順。
    pub fn order_desc<T>(self, column: Column<R, T>) -> Self {
        self.order(column, true)
    }

    fn order<T>(mut self, column: Column<R, T>, desc: bool) -> Self {
        self.order.push((Sql::text(column.sql), column.stored, desc));
        self
    }

    pub fn limit(mut self, count: u64) -> Self {
        self.limit = Some(count);
        self
    }

    /// 先頭から飛ばす件数。
    pub fn skip(mut self, count: u64) -> Self {
        self.skip = Some(count);
        self
    }

    /// 参照先の行も読む。[`Link::value`](crate::Link::value) で取り出せる。
    pub fn fetch<L: Fetch>(mut self, column: Column<R, L>) -> Self {
        self.fetch.push(column.sql);
        self
    }

    fn condition(&self, sql: &mut Sql) {
        if let Some(filter) = &self.filter {
            sql.push(" WHERE ").append(filter.sql.clone());
        }
    }

    /// `SELECT 列 FROM ..`。`whole` は、列名のまま並べ替えられる(`SELECT *`)場合。
    fn select_sql(&self, columns: Sql, whole: bool) -> Sql {
        let mut sql = Sql::text("SELECT ");
        sql.append(columns);
        // 並べ替えに使えるのは、選んだ列だけ
        let mut order = Vec::new();
        for (i, (expr, stored, desc)) in self.order.iter().enumerate() {
            let name = if *stored && whole {
                let Some(crate::expr::Part::Sql(name)) = expr.0.first() else { continue };
                name.clone()
            } else {
                sql.push(", ").append(expr.clone()).push(format!(" AS __o{i}"));
                format!("__o{i}")
            };
            order.push(format!("{name}{}", if *desc { " DESC" } else { "" }));
        }
        sql.push(format!(" FROM `{}`", R::TABLE));
        self.condition(&mut sql);
        if !order.is_empty() {
            sql.push(format!(" ORDER BY {}", order.join(", ")));
        }
        if let Some(limit) = self.limit {
            sql.push(format!(" LIMIT {limit}"));
        }
        if let Some(skip) = self.skip {
            sql.push(format!(" START {skip}"));
        }
        if !self.fetch.is_empty() {
            sql.push(format!(" FETCH {}", self.fetch.join(", ")));
        }
        sql
    }

    /// `UPDATE` と `DELETE` の対象。件数を絞る場合は、先に主キーを選ぶ。
    fn target(&self, verb: &str, middle: Sql) -> Sql {
        let mut sql = Sql::text(format!("{verb} "));
        if self.limit.is_none() && self.skip.is_none() {
            sql.push(format!("`{}`", R::TABLE)).append(middle);
            self.condition(&mut sql);
        } else {
            sql.push("(SELECT VALUE id FROM (").append(self.select_sql(Sql::text("*"), true)).push("))");
            sql.append(middle);
        }
        sql
    }

    /// 最初の1件。
    pub async fn first(self) -> Result<Option<R>> {
        Ok(self.limit(1).await?.into_iter().next())
    }

    pub async fn exists(self) -> Result<bool> {
        Ok(!self.exec.run(R::TABLE, self.limit(1).select_sql(Sql::text("id"), false)).await?.is_empty())
    }

    /// 件数(`limit` と `skip` は使わない)。
    pub async fn count(self) -> Result<u64> {
        Ok(self.aggregate(crate::count()).await?.unwrap_or(0))
    }

    pub async fn sum<T: Numeric>(self, column: Column<R, T>) -> Result<T> {
        Ok(self.aggregate(column.sum()).await?.unwrap_or_default())
    }

    /// 1件もなければ `None`。`min` と `max` も同じ。
    pub async fn avg<T: Numeric>(self, column: Column<R, T>) -> Result<Option<f64>> {
        self.aggregate(column.avg()).await
    }

    pub async fn min<T: Numeric>(self, column: Column<R, T>) -> Result<Option<T>> {
        self.aggregate(column.min()).await
    }

    pub async fn max<T: Numeric>(self, column: Column<R, T>) -> Result<Option<T>> {
        self.aggregate(column.max()).await
    }

    async fn aggregate<T: ColumnType>(self, expr: Expr<T>) -> Result<Option<T>> {
        let mut sql = Sql::text("SELECT count() AS n, ");
        sql.append(expr.sql).push(format!(" AS c FROM `{}`", R::TABLE));
        self.condition(&mut sql);
        sql.push(" GROUP ALL");
        let Some(row) = self.exec.run(R::TABLE, sql).await?.into_iter().next() else { return Ok(None) };
        let mut row = crate::column::object(row)?;
        // 0件のとき、平均は NaN、最小は無限大になる
        if field::<u64>(&mut row, "n")? == 0 { Ok(None) } else { field(&mut row, "c").map(Some) }
    }

    /// 列や式だけを読む。1つならその型、タプルならタプルで返す。
    pub fn select<C: Columns>(self, columns: C) -> Selected<'a, C::Out> {
        let mut sql = Sql::default();
        columns.push(&mut sql, "c");
        let sql = self.select_sql(sql, false);
        Selected { exec: self.exec, table: R::TABLE, sql, read: |mut row| C::read(&mut row, "c") }
    }

    /// 同じ値ごとにまとめる。続けて `select` で集計する。
    ///
    /// ```ignore
    /// // サーバーごとの人数と合計
    /// ACCOUNTS.all().group_by(Account::GUILD).select((count(), Account::BALANCE.sum())).await?;
    /// ```
    pub fn group_by<K: Columns>(self, keys: K) -> Grouped<'a, R, K> {
        Grouped { query: self, keys }
    }

    /// 条件に合う行の列を書き換える。続けて何度でも付けられ、`.await` で変えた後の行を返す。
    pub fn set<T>(self, column: Column<R, T>, value: impl IntoExpr<T>) -> Update<'a, R> {
        Update { query: self, set: Vec::new() }.set(column, value)
    }

    /// 条件に合う行を消し、消した行を返す。
    pub async fn delete(self) -> Result<Vec<R>> {
        let mut sql = self.target("DELETE", Sql::default());
        sql.push(" RETURN BEFORE");
        from_rows(self.exec.run(R::TABLE, sql).await?)
    }
}

impl<'a, R: Record> IntoFuture for Query<'a, R> {
    type Output = Result<Vec<R>>;
    type IntoFuture = BoxFuture<'a, Self::Output>;
    fn into_future(self) -> Self::IntoFuture {
        let sql = self.select_sql(Sql::text("*"), true);
        async move { from_rows(self.exec.run(R::TABLE, sql).await?) }.boxed()
    }
}

/// `filter(..).set(..)`。`.await` で実行する。
#[must_use = ".await するまで実行しません"]
pub struct Update<'a, R> {
    query: Query<'a, R>,
    set: Vec<(&'static str, Sql)>,
}

impl<R: Record> Update<'_, R> {
    /// # Panics
    /// 主キーを変えようとした場合。
    pub fn set<T>(mut self, column: Column<R, T>, value: impl IntoExpr<T>) -> Self {
        assert!(column.stored, "主キーは変えられません");
        self.set.push((column.sql, value.into_expr().sql));
        self
    }
}

impl<'a, R: Record> IntoFuture for Update<'a, R> {
    type Output = Result<Vec<R>>;
    type IntoFuture = BoxFuture<'a, Self::Output>;
    fn into_future(self) -> Self::IntoFuture {
        let mut set = Sql::default();
        for (i, (name, value)) in self.set.into_iter().enumerate() {
            set.push(format!("{}{name} = ", if i == 0 { " SET " } else { ", " })).append(value);
        }
        let mut sql = self.query.target("UPDATE", set);
        sql.push(" RETURN AFTER");
        async move { from_rows(self.query.exec.run(R::TABLE, sql).await?) }.boxed()
    }
}

/// `select` に渡せるもの: 列、式、それらのタプル。
pub trait Columns: Send + 'static {
    type Out: Send + 'static;
    #[doc(hidden)]
    fn push(self, sql: &mut Sql, prefix: &str);
    #[doc(hidden)]
    fn read(row: &mut Object, prefix: &str) -> Result<Self::Out>;
}

impl<R: 'static, T: ColumnType> Columns for Column<R, T> {
    type Out = T;
    fn push(self, sql: &mut Sql, prefix: &str) {
        sql.push(format!("{} AS {prefix}", self.sql));
    }
    fn read(row: &mut Object, prefix: &str) -> Result<T> {
        field(row, prefix)
    }
}
impl<T: ColumnType> Columns for Expr<T> {
    type Out = T;
    fn push(self, sql: &mut Sql, prefix: &str) {
        sql.append(self.sql).push(format!(" AS {prefix}"));
    }
    fn read(row: &mut Object, prefix: &str) -> Result<T> {
        field(row, prefix)
    }
}
macro_rules! tuples {
    ($(($($name:ident . $index:tt),+)),+) => {$(
        impl<$($name: Columns),+> Columns for ($($name,)+) {
            type Out = ($($name::Out,)+);
            fn push(self, sql: &mut Sql, prefix: &str) {
                $(
                    if $index > 0 {
                        sql.push(", ");
                    }
                    self.$index.push(sql, &format!("{prefix}{}", $index));
                )+
            }
            fn read(row: &mut Object, prefix: &str) -> Result<Self::Out> {
                Ok(($($name::read(row, &format!("{prefix}{}", $index))?,)+))
            }
        }
    )+};
}
tuples!(
    (A.0, B.1),
    (A.0, B.1, C.2),
    (A.0, B.1, C.2, D.3),
    (A.0, B.1, C.2, D.3, E.4),
    (A.0, B.1, C.2, D.3, E.4, F.5)
);

/// `select` の結果。`.await` で実行する。
#[must_use = ".await するまで実行しません"]
pub struct Selected<'a, T> {
    exec: Exec<'a>,
    table: &'static str,
    sql: Sql,
    read: fn(Object) -> Result<T>,
}

impl<'a, T: Send + 'static> IntoFuture for Selected<'a, T> {
    type Output = Result<Vec<T>>;
    type IntoFuture = BoxFuture<'a, Self::Output>;
    fn into_future(self) -> Self::IntoFuture {
        let Self { exec, table, sql, read } = self;
        async move {
            let rows: Vec<Value> = exec.run(table, sql).await?;
            rows.into_iter()
                .map(|row| read(crate::column::object(row)?).with_context(|| format!("{table} の結果を読めません")))
                .collect()
        }
        .boxed()
    }
}

/// `group_by` の途中。`select` で、まとめた値と集計の組を返す。
#[must_use = "select を続けてください"]
pub struct Grouped<'a, R, K> {
    query: Query<'a, R>,
    keys: K,
}

impl<'a, R: Record, K: Columns> Grouped<'a, R, K> {
    pub fn select<C: Columns>(self, columns: C) -> Selected<'a, (K::Out, C::Out)> {
        let mut keys = Sql::default();
        self.keys.push(&mut keys, "k");
        // まとめる列の名前(`式 AS k0` の後ろ)
        let names: Vec<String> = keys
            .0
            .iter()
            .filter_map(|part| match part {
                crate::expr::Part::Sql(text) => text.rsplit_once(" AS ").map(|(_, name)| name.to_string()),
                crate::expr::Part::Bind(_) => None,
            })
            .collect();
        let mut sql = Sql::text("SELECT ");
        sql.append(keys).push(", ");
        columns.push(&mut sql, "c");
        sql.push(format!(" FROM `{}`", R::TABLE));
        self.query.condition(&mut sql);
        sql.push(format!(" GROUP BY {}", names.join(", ")));
        Selected {
            exec: self.query.exec,
            table: R::TABLE,
            sql,
            read: |mut row| Ok((K::read(&mut row, "k")?, C::read(&mut row, "c")?)),
        }
    }
}
