//! Shared metadata contract for configuration fencing and OIDC account/session ownership.

use crate::auth::Role;
use crate::id::UserId;
use crate::meta::{
    Mutation, MutationOutcome, OidcConfigRecord, OidcIdentity, OidcLogin, User, UserRecord,
};
use crate::{MetaError, MetadataStore, Timestamp};

/// Exercise the same atomic OIDC operations on every metadata backend and wrapper.
pub async fn assert_oidc_metadata(store: &dyn MetadataStore) {
    let mut config = OidcConfigRecord::default();
    assert!(store.oidc_config().await.unwrap().is_none());
    config.settings.enabled = true;
    config.settings.issuer = "https://issuer.example".into();
    config.client_secret_sealed = Some(vec![1, 2, 3]);
    store
        .submit(Mutation::SetOidcConfig(Box::new(config.clone())))
        .await
        .unwrap();
    assert!(matches!(
        store
            .submit(Mutation::SetOidcConfig(Box::new(config.clone())))
            .await,
        Err(MetaError::PreconditionFailed)
    ));
    let user_id = UserId("oidc-first".into());
    let enrollment = |id: UserId, token_hash: &str| OidcLogin {
        identity: OidcIdentity {
            issuer: config.settings.issuer.clone(),
            subject: "provider-subject".into(),
            user_id: id.clone(),
            email: "a@example.test".into(),
            display_name: "Provider name".into(),
            created_at: Timestamp(10),
            last_login_at: Timestamp(10),
        },
        user: UserRecord {
            user: User {
                id: id.clone(),
                display_name: "Cairn account".into(),
                access_key_id: id.0.clone(),
                sigv4_access_key_id: None,
                role: Role::Administrator,
                is_active: true,
                quota_bytes: None,
                created_at: Timestamp(10),
                updated_at: Timestamp(10),
            },
            bearer_secret_hash: "test-placeholder-hash".into(),
            sigv4_secret_ciphertext: None,
            sigv4_secret_nonce: None,
        },
        token_hash: token_hash.into(),
        expires_at: Timestamp(20),
        database_revision: Some(1),
    };

    let finish = |login| Mutation::FinishOidcLogin(Box::new(login));
    let first = enrollment(user_id.clone(), "first-token");
    let second = enrollment(UserId("unused-candidate".into()), "second-token");
    let (first_result, second_result) = futures_util::future::join(
        store.submit(finish(first.clone())),
        store.submit(finish(second.clone())),
    )
    .await;
    assert!(matches!(first_result.unwrap(), MutationOutcome::Ack));
    assert!(matches!(second_result.unwrap(), MutationOutcome::Ack));
    assert_eq!(store.count_users().await.unwrap(), 1);
    let user_id = store
        .oidc_identity(&config.settings.issuer, "provider-subject")
        .await
        .unwrap()
        .unwrap()
        .user_id;
    assert!(user_id == first.user.user.id || user_id == second.user.user.id);
    for token in ["first-token", "second-token"] {
        assert_eq!(
            store
                .oidc_session_user(token, Timestamp(19))
                .await
                .unwrap()
                .unwrap()
                .user_id,
            user_id
        );
        assert!(
            store
                .oidc_session_user(token, Timestamp(20))
                .await
                .unwrap()
                .is_none()
        );
    }

    // An insert error after provisioning rolls back both the new account and the identity link.
    let mut duplicate_token = enrollment(UserId("must-roll-back".into()), "first-token");
    duplicate_token.identity.subject = "other-provider-subject".into();
    assert!(matches!(
        store.submit(finish(duplicate_token)).await,
        Err(MetaError::Conflict)
    ));
    assert_eq!(store.count_users().await.unwrap(), 1);
    assert!(
        store
            .oidc_identity(&config.settings.issuer, "other-provider-subject")
            .await
            .unwrap()
            .is_none()
    );

    store
        .submit(Mutation::DeleteOidcSession("first-token".into()))
        .await
        .unwrap();
    assert!(
        store
            .oidc_session_user("first-token", Timestamp(15))
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        store
            .oidc_session_user("second-token", Timestamp(15))
            .await
            .unwrap()
            .is_some()
    );
    assert!(matches!(
        store
            .submit(Mutation::RewrapOidcSecret {
                expected: vec![1],
                replacement: vec![9]
            })
            .await,
        Err(MetaError::PreconditionFailed)
    ));
    store
        .submit(Mutation::RewrapOidcSecret {
            expected: vec![1, 2, 3],
            replacement: vec![9],
        })
        .await
        .unwrap();
    assert_eq!(store.oidc_config().await.unwrap().unwrap().revision, 1);
    config.revision = 1;
    config.client_secret_sealed = None;
    store
        .submit(Mutation::SetOidcConfig(Box::new(config.clone())))
        .await
        .unwrap();
    let current = store.oidc_config().await.unwrap().unwrap();
    assert_eq!(current.revision, 2);
    assert_eq!(current.client_secret_sealed, Some(vec![9]));
    assert!(
        store
            .oidc_session_user("second-token", Timestamp(15))
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        matches!(
            store.submit(finish(first.clone())).await,
            Err(MetaError::PreconditionFailed)
        ),
        "callback admission must be fenced by the Writer"
    );

    let latest = OidcLogin {
        database_revision: Some(2),
        ..first
    };
    store.submit(finish(latest.clone())).await.unwrap();
    for (role, previous_ts, timestamp) in [(Role::Member, 10, 11), (Role::Administrator, 11, 12)] {
        store
            .submit(Mutation::PatchUser {
                user_id: user_id.clone(),
                role: Some(role),
                is_active: None,
                updated_at: Timestamp(timestamp),
                expected_updated_at: Timestamp(previous_ts),
            })
            .await
            .unwrap();
        assert!(
            store
                .oidc_session_user("first-token", Timestamp(15))
                .await
                .unwrap()
                .is_none()
        );
        if role == Role::Member {
            assert!(matches!(
                store.submit(finish(latest.clone())).await.unwrap(),
                MutationOutcome::OidcUserNotAllowed
            ));
        }
    }
    store.submit(finish(latest)).await.unwrap();
    store.submit(Mutation::DeleteUser(user_id)).await.unwrap();
    assert!(
        store
            .oidc_session_user("first-token", Timestamp(15))
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        store
            .oidc_identity(&config.settings.issuer, "provider-subject")
            .await
            .unwrap()
            .is_none()
    );
}

#[cfg(test)]
#[tokio::test]
async fn oidc_in_memory_contract() {
    assert_oidc_metadata(&super::InMemoryMetadataStore::default()).await;
}
