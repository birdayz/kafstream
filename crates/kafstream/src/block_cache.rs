//! Use Foyer without SlateDB's eager machine-dependent default cache.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};

use async_trait::async_trait;
use slatedb::Error;
use slatedb::db_cache::DEFAULT_MAX_CAPACITY;
use slatedb::db_cache::{
    CacheFetch, CacheLoader, CachedEntry, CachedKey, DEFAULT_BLOCK_CACHE_CAPACITY,
    DEFAULT_META_CACHE_CAPACITY, DbCache, SplitCache,
};

pub(crate) struct FoyerCache(foyer::Cache<CachedKey, CachedEntry>);

impl FoyerCache {
    pub(crate) fn new() -> Self {
        Self::with_capacity(DEFAULT_MAX_CAPACITY)
    }

    pub(crate) fn new_with_cache(cache: foyer::Cache<CachedKey, CachedEntry>) -> Self {
        Self(cache)
    }

    fn with_capacity(capacity: u64) -> Self {
        Self(
            foyer::CacheBuilder::new(capacity as usize)
                .with_weighter(|_, value: &CachedEntry| value.size())
                .with_shards(16)
                .build(),
        )
    }

    fn get(&self, key: &CachedKey) -> Option<CachedEntry> {
        self.0.get(key).map(|entry| entry.value().clone())
    }

    async fn fetch(&self, key: CachedKey, loader: CacheLoader) -> Result<CacheFetch, Error> {
        let loaded = Arc::new(AtomicBool::new(false));
        let flag = loaded.clone();
        let entry = self
            .0
            .get_or_fetch(&key, move || async move {
                flag.store(true, Relaxed);
                loader().await
            })
            .await
            .map_err(|e| {
                Error::unavailable("Foyer cache fetch failed".into()).with_source(Box::new(e))
            })?;
        let value = entry.value().clone();
        Ok(if loaded.load(Relaxed) {
            CacheFetch::miss(value)
        } else {
            CacheFetch::hit(value)
        })
    }
}

/// Keep SlateDB's separate block and metadata limits, but don't discover the CPU count.
pub(crate) fn reader_cache() -> Arc<dyn DbCache> {
    Arc::new(
        SplitCache::new()
            .with_block_cache(Some(Arc::new(FoyerCache::with_capacity(
                DEFAULT_BLOCK_CACHE_CAPACITY,
            ))))
            .with_meta_cache(Some(Arc::new(FoyerCache::with_capacity(
                DEFAULT_META_CACHE_CAPACITY,
            ))))
            .build(),
    )
}

#[async_trait]
impl DbCache for FoyerCache {
    async fn get_block(&self, key: &CachedKey) -> Result<Option<CachedEntry>, Error> {
        Ok(self.get(key))
    }

    async fn get_index(&self, key: &CachedKey) -> Result<Option<CachedEntry>, Error> {
        Ok(self.get(key))
    }

    async fn get_filter(&self, key: &CachedKey) -> Result<Option<CachedEntry>, Error> {
        Ok(self.get(key))
    }

    async fn get_stats(&self, key: &CachedKey) -> Result<Option<CachedEntry>, Error> {
        Ok(self.get(key))
    }

    async fn insert(&self, key: CachedKey, value: CachedEntry) {
        self.0.insert(key, value);
    }

    async fn remove(&self, key: &CachedKey) {
        self.0.remove(key);
    }

    fn entry_count(&self) -> u64 {
        0
    }

    async fn fetch_block(&self, key: CachedKey, loader: CacheLoader) -> Result<CacheFetch, Error> {
        self.fetch(key, loader).await
    }

    async fn fetch_index(&self, key: CachedKey, loader: CacheLoader) -> Result<CacheFetch, Error> {
        self.fetch(key, loader).await
    }

    async fn fetch_filter(&self, key: CachedKey, loader: CacheLoader) -> Result<CacheFetch, Error> {
        self.fetch(key, loader).await
    }

    async fn fetch_stats(&self, key: CachedKey, loader: CacheLoader) -> Result<CacheFetch, Error> {
        self.fetch(key, loader).await
    }
}
