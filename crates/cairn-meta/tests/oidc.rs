use cairn_types::MetadataStore;
use cairn_types::testing::assert_oidc_metadata;
use std::sync::Arc;

#[tokio::test]
async fn oidc_sqlite_writer_and_shard_cache_contract() {
    let primary = Arc::new(cairn_meta::open_in_memory().unwrap());
    let secondary = Arc::new(cairn_meta::open_in_memory().unwrap());
    let shards = cairn_meta::ShardedMetadataStore::new(vec![primary, secondary.clone()]);
    let cached = cairn_meta::CachedMetadataStore::new(Arc::new(shards), 1024 * 1024);
    assert_oidc_metadata(&cached).await;
    assert!(secondary.oidc_config().await.unwrap().is_none());
    assert_eq!(secondary.count_users().await.unwrap(), 0);
}
