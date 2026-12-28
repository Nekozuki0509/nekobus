//! 構造体から作る、テーブルと列の定義。

use anyhow::{Context as _, Result, bail};
use surrealdb::types::{Object, Value};

use crate::{ColumnType, Db, column::to_sql};

pub struct TableSchema {
    pub name: &'static str,
    /// (`in`, `out`)
    pub relation: Option<(&'static str, &'static str)>,
    pub fields: Vec<Field>,
    pub indexes: Vec<Index>,
}

pub struct Field {
    name: &'static str,
    sql: String,
    assert: Option<String>,
    flexible: Option<String>,
    default: Option<String>,
    /// (変換する式, 変換できないときの値)
    convert: Option<(&'static str, String)>,
    /// 今の型の値として、そのまま使えるか
    fits: fn(&Value) -> bool,
}

/// 読んで書き戻しても変わらない値だけを、合うとみなす。
fn fits<T: ColumnType>(value: &Value) -> bool {
    T::from_db(value.clone()).is_ok_and(|v| v.to_db() == *value)
}

impl Field {
    pub fn new<T: ColumnType>(
        name: &'static str,
        default: Option<String>,
        convert: Option<(&'static str, String)>,
    ) -> Self {
        Self { name, sql: T::sql(), assert: T::assert(), flexible: T::flexible(), default, convert, fits: fits::<T> }
    }

    /// 列の定義。辞書が配列などの中にあれば、その場所の定義も続く。
    fn definitions(&self, table: &str) -> Vec<String> {
        let Self { name, sql, .. } = self;
        let mut main = format!("DEFINE FIELD OVERWRITE `{name}` ON `{table}` TYPE {sql}");
        let mut all = Vec::new();
        match self.flexible.as_deref() {
            Some("") => main.push_str(" FLEXIBLE"),
            Some(path) => {
                all.push(format!("DEFINE FIELD OVERWRITE `{name}`{path} ON `{table}` TYPE object FLEXIBLE"))
            }
            None => {}
        }
        if let Some(default) = &self.default {
            main.push_str(&format!(" DEFAULT {default}"));
        }
        if let Some(assert) = &self.assert {
            main.push_str(&format!(" ASSERT {assert}"));
        }
        all.insert(0, main);
        all
    }
}

pub struct Index {
    unique: bool,
    columns: &'static [&'static str],
}

impl Index {
    pub const fn new(unique: bool, columns: &'static [&'static str]) -> Self {
        Self { unique, columns }
    }

    /// 定義の中身から名前を決めるので、変えると別の索引になる。
    fn name(&self) -> String {
        format!("{}_{}", self.columns.join("_"), if self.unique { "unique" } else { "index" })
    }
}

async fn run(db: &Db, sql: String) -> Result<()> {
    db.query(sql.as_str()).await.and_then(|r| r.check()).with_context(|| sql)?;
    Ok(())
}

fn names(info: &Object, key: &str) -> Vec<String> {
    match info.get(key) {
        Some(Value::Object(o)) => o.keys().map(|k| k.trim_matches('`').to_string()).collect(),
        _ => Vec::new(),
    }
}

impl TableSchema {
    pub(crate) async fn apply(&self, db: &Db) -> Result<()> {
        let table = self.name;
        let kind = match self.relation {
            Some((from, to)) => format!("RELATION IN `{from}` OUT `{to}`"),
            None => "NORMAL".into(),
        };
        // 作り直すと列の定義が消える版に備え、あるときは変えない
        run(db, format!("DEFINE TABLE IF NOT EXISTS `{table}` TYPE {kind} SCHEMAFULL")).await?;
        let info: Value = db.query(format!("INFO FOR TABLE `{table}`")).await?.check()?.take(0)?;
        let Value::Object(info) = info else { bail!("テーブル {table} の情報を読めません") };

        let known = names(&info, "fields");
        for field in &self.fields {
            self.define(db, field, known.iter().any(|k| k == field.name)).await?;
        }
        for index in &self.indexes {
            let columns: Vec<_> = index.columns.iter().map(|c| format!("`{c}`")).collect();
            let (name, unique) = (index.name(), if index.unique { " UNIQUE" } else { "" });
            let fields = columns.join(", ");
            run(db, format!("DEFINE INDEX IF NOT EXISTS `{name}` ON `{table}` FIELDS {fields}{unique}"))
                .await
                .with_context(|| format!("{table} に索引 {name} を作れません(重複した値があるかもしれません)"))?;
        }

        // データを消すことになるので、残っているものは知らせるだけにする
        let nested = |name: &str| name.contains(['.', '[', '*']);
        for name in known.iter().filter(|n| !nested(n) && !["id", "in", "out"].contains(&n.as_str())) {
            if self.fields.iter().all(|f| f.name != name) {
                self.relax(db, name).await?;
                tracing::warn!(
                    "テーブル {table} に、構造体にない列 {name} が残っています。不要なら REMOVE FIELD `{name}` ON `{table}`; と UPDATE `{table}` UNSET `{name}`; で消してください"
                );
            }
        }
        for name in names(&info, "indexes") {
            if self.indexes.iter().all(|i| i.name() != name) {
                tracing::warn!(
                    "テーブル {table} に、構造体にない索引 {name} が残っています。不要なら REMOVE INDEX `{name}` ON `{table}`; で消してください"
                );
            }
        }
        Ok(())
    }

    /// 残っている列を省けるようにする。必須のままだと、新しい行を作れない。
    async fn relax(&self, db: &Db, name: &str) -> Result<()> {
        let table = self.name;
        let sql = format!("INFO FOR TABLE `{table}` STRUCTURE");
        let info: Value = db.query(sql).await?.check()?.take("fields")?;
        let Value::Array(fields) = info else { bail!("テーブル {table} の列を読めません") };
        for field in fields.into_vec() {
            let Value::Object(field) = field else { continue };
            let text = |key| match field.get(key) {
                Some(Value::String(s)) => s.trim_matches('`').to_string(),
                _ => String::new(),
            };
            if text("name") != name {
                continue;
            }
            let (kind, assert) = (text("kind"), text("assert"));
            if assert.is_empty() && (kind.is_empty() || kind == "any" || kind.starts_with("none")) {
                return Ok(());
            }
            let kind = if kind.starts_with("none") || kind == "any" { kind } else { format!("none | {kind}") };
            let flexible = if matches!(field.get("flexible"), Some(Value::Bool(true))) { " FLEXIBLE" } else { "" };
            return run(db, format!("DEFINE FIELD OVERWRITE `{name}` ON `{table}` TYPE {kind}{flexible}")).await;
        }
        Ok(())
    }

    /// 今ある値がすべて新しい型に合うか、空の行を `#[default]` で埋められるなら、埋める値を返す。
    async fn fallback(&self, db: &Db, field: &Field) -> Result<String> {
        let (table, name) = (self.name, field.name);
        let sql = format!("SELECT VALUE `{name}` FROM `{table}`");
        let values: Value = db.query(sql).await?.check()?.take(0)?;
        let Value::Array(values) = values else { bail!("{table}.{name} を読めません") };
        let empty = |v: &Value| matches!(v, Value::None | Value::Null);
        let values = values.into_vec();
        if let Some(bad) = values.iter().find(|v| !empty(v) && !(field.fits)(v)) {
            bail!(
                "{table}.{name} の型を変えましたが、合わない値があります: {}。#[convert(\"<変換する式>\", <できないときの値>)] を付けてください",
                to_sql(bad)
            );
        }
        match (&field.default, values.first()) {
            (Some(default), _) => Ok(default.clone()),
            // 全部合うので、実際には使われない
            (None, Some(first)) if !values.iter().any(empty) => Ok(to_sql(first)),
            _ => bail!(
                "{table}.{name} が空の行があり、入れる値がありません。#[default(..)] を付けるか、Option にしてください"
            ),
        }
    }

    async fn define(&self, db: &Db, field: &Field, existed: bool) -> Result<()> {
        let (table, name) = (self.name, field.name);
        let definitions = field.definitions(table);
        let Err(error) = run(db, definitions[0].clone()).await else {
            for nested in &definitions[1..] {
                run(db, nested.clone()).await?;
            }
            return Ok(());
        };
        // 今ある行が新しい定義に合わない
        if !format!("{error:#}").contains("MIGRATE EXISTING ROWS") {
            return Err(error);
        }
        let (using, fallback) = match (&field.convert, existed) {
            (Some((using, fallback)), true) => (*using, fallback.clone()),
            _ => ("$value", self.fallback(db, field).await?),
        };
        let stamp = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)?.as_micros();
        let migrate = format!("MIGRATE EXISTING ROWS AS `{name}_{stamp}` USING {using} FALLBACK {fallback}");
        run(db, format!("{} {migrate}", definitions[0])).await?;
        for nested in &definitions[1..] {
            run(db, nested.clone()).await?;
        }
        tracing::info!("{table}.{name} の定義を変え、今ある行を合わせました");
        Ok(())
    }
}
