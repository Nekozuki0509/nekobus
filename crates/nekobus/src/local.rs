use std::{
    collections::HashMap,
    sync::{Arc, Mutex, RwLock},
};

use bytes::Bytes;

use crate::node::Node;

/// プロセス内の通信路。同じ `LocalBus` に載せた `Service` 同士がやり取りできる。
#[derive(Clone, Default)]
pub struct LocalBus(pub(crate) Arc<Inner>);

#[derive(Default)]
pub(crate) struct Inner {
    pub nodes: RwLock<HashMap<String, Arc<Node>>>,
    /// まだ受け手がいないジョブ: (サービス, op) ごと
    pub pending: Mutex<HashMap<(String, String), Vec<Bytes>>>,
}

impl LocalBus {
    pub fn new() -> Self {
        Self::default()
    }

    pub(crate) fn join(&self, node: Arc<Node>) {
        let old = self.0.nodes.write().unwrap().insert(node.name.clone(), node.clone());
        assert!(old.is_none(), "service registered twice: {}", node.name);
    }

    pub(crate) fn node(&self, name: &str) -> Option<Arc<Node>> {
        self.0.nodes.read().unwrap().get(name).cloned()
    }

    pub(crate) fn nodes(&self) -> Vec<Arc<Node>> {
        self.0.nodes.read().unwrap().values().cloned().collect()
    }
}
