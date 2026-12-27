//! `static` に置く状態と設定。
//!
//! ```
//! use nekobus_state::Var;
//! static COUNT: Var<u32> = Var::new(0);
//! COUNT.update(|c| *c += 1);
//! assert_eq!(COUNT.get(), 1);
//! ```

use std::{
    path::{Path, PathBuf},
    sync::{Arc, Mutex, OnceLock, PoisonError, RwLock},
};

use anyhow::Context as _;
use arc_swap::ArcSwap;
use serde::{Serialize, de::DeserializeOwned};

/// メモリだけに置く共有の値。
pub struct Var<T>(RwLock<T>);

impl<T: Clone> Var<T> {
    pub const fn new(value: T) -> Self {
        Self(RwLock::new(value))
    }

    pub fn get(&self) -> T {
        self.0.read().unwrap_or_else(PoisonError::into_inner).clone()
    }

    pub fn set(&self, value: T) {
        *self.0.write().unwrap_or_else(PoisonError::into_inner) = value;
    }

    pub fn update(&self, f: impl FnOnce(&mut T)) {
        f(&mut self.0.write().unwrap_or_else(PoisonError::into_inner));
    }
}

/// TOML ファイルに保存される共有の値。1つのファイルに書くプロセスは1つにする。
pub struct Shared<T> {
    path: &'static str,
    value: OnceLock<ArcSwap<T>>,
    writer: Mutex<()>,
}

fn read<T: DeserializeOwned>(path: &str) -> anyhow::Result<T> {
    let text = std::fs::read_to_string(path).with_context(|| format!("{path} を読めません"))?;
    toml::from_str(&text).with_context(|| format!("{path} の形式が違います"))
}

fn write<T: Serialize>(path: &Path, value: &T) -> anyhow::Result<()> {
    let text = toml::to_string_pretty(value)?;
    let mut tmp = PathBuf::from(path).into_os_string();
    tmp.push(".tmp");
    std::fs::write(&tmp, text)?;
    // 置き換えは一度に行う(書きかけのファイルを残さない)
    std::fs::rename(&tmp, path)?;
    Ok(())
}

impl<T: DeserializeOwned> Shared<T> {
    pub const fn toml(path: &'static str) -> Self {
        Self { path, value: OnceLock::new(), writer: Mutex::new(()) }
    }

    /// まだなら読み込む。起動時に呼ぶと、ファイルの誤りにすぐ気づける。
    pub fn load(&self) -> anyhow::Result<Arc<T>> {
        if let Some(v) = self.value.get() {
            return Ok(v.load_full());
        }
        let value = read(self.path)?;
        Ok(self.value.get_or_init(|| ArcSwap::from_pointee(value)).load_full())
    }

    /// その時点の値。
    ///
    /// # Panics
    /// 初回の読み込みに失敗した場合。
    pub fn get(&self) -> Arc<T> {
        self.load().unwrap_or_else(|e| panic!("{e:#}"))
    }

    pub fn reload(&self) -> anyhow::Result<()> {
        let _guard = self.writer.lock().unwrap_or_else(PoisonError::into_inner);
        let value = Arc::new(read(self.path)?);
        match self.value.get() {
            Some(cell) => cell.store(value),
            None => drop(self.value.set(ArcSwap::new(value))),
        }
        Ok(())
    }

    /// 保存してから反映する。
    pub fn update(&self, f: impl FnOnce(&mut T)) -> anyhow::Result<()>
    where
        T: Clone + Serialize,
    {
        let _guard = self.writer.lock().unwrap_or_else(PoisonError::into_inner);
        let mut value = T::clone(&*self.load()?);
        f(&mut value);
        write(Path::new(self.path), &value)?;
        if let Some(cell) = self.value.get() {
            cell.store(Arc::new(value));
        }
        Ok(())
    }
}
