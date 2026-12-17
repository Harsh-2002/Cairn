use cairn_types::testing::assert_oidc_metadata;

#[tokio::test]
async fn oidc_libsql_writer_contract() {
    let store = cairn_meta_async::open_libsql_in_memory().await.unwrap();
    assert_oidc_metadata(&store).await;
}

#[tokio::test]
async fn oidc_turso_writer_contract() {
    let dir = tempfile::tempdir().unwrap();
    let store = cairn_meta_async::open_turso(
        &dir.path().join("oidc.db"),
        &cairn_meta_async::OpenOptions::default(),
    )
    .await
    .unwrap();
    assert_oidc_metadata(&store).await;
}
