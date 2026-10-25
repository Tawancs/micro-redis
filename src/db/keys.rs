use crate::db::Db;

impl Db {
    pub fn exists(&self, db_index: usize, key: &[u8]) -> bool {
        let namespace = self.namespaces[db_index].lock().unwrap();
        namespace.entries.contains_key(key)
    }
}