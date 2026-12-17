//! Async mirror of the SQLite OIDC settings, identity and console-session queries.

use crate::driver::{AsyncSqlDriver, Value, query_one};
use crate::model::to_json;
use cairn_types::MetaError;
use cairn_types::id::UserId;
use cairn_types::meta::{
    MutationOutcome, OidcConfigRecord, OidcIdentity, OidcLogin, OidcSessionUser, OidcSettings,
};
use cairn_types::time::Timestamp;

pub(crate) async fn config(
    driver: &dyn AsyncSqlDriver,
) -> Result<Option<OidcConfigRecord>, MetaError> {
    let row = query_one(
        driver,
        "SELECT enabled, display_name, issuer, client_id, client_secret_sealed,
                scopes, group_claim, allowed_groups, revision, updated_at
         FROM oidc_config WHERE id=1",
        vec![],
    )
    .await?;
    row.map(|r| {
        let invalid = |_| MetaError::Engine("invalid stored OIDC settings".into());
        let client_secret_sealed = match r.value(4) {
            Value::Null => None,
            Value::Blob(_) => r.get_opt_blob(4),
            _ => {
                return Err(MetaError::Engine(
                    "invalid stored OIDC secret envelope".into(),
                ));
            }
        };
        Ok(OidcConfigRecord {
            settings: OidcSettings {
                enabled: r.get_i64(0) == 1,
                display_name: r.get_text(1),
                issuer: r.get_text(2),
                client_id: r.get_text(3),
                scopes: serde_json::from_str(&r.get_text(5)).map_err(invalid)?,
                group_claim: r.get_text(6),
                allowed_groups: serde_json::from_str(&r.get_text(7)).map_err(invalid)?,
            },
            client_secret_sealed,
            revision: r.get_i64(8),
            updated_at: Timestamp(r.get_i64(9)),
        })
    })
    .transpose()
}

pub(crate) async fn identity(
    driver: &dyn AsyncSqlDriver,
    issuer: &str,
    subject: &str,
) -> Result<Option<OidcIdentity>, MetaError> {
    let row = query_one(
        driver,
        "SELECT user_id, email, display_name, created_at, last_login_at
         FROM oidc_identities WHERE issuer=?1 AND subject=?2",
        vec![
            Value::Text(issuer.to_owned()),
            Value::Text(subject.to_owned()),
        ],
    )
    .await?;
    Ok(row.map(|r| OidcIdentity {
        issuer: issuer.to_owned(),
        subject: subject.to_owned(),
        user_id: UserId(r.get_text(0)),
        email: r.get_text(1),
        display_name: r.get_text(2),
        created_at: Timestamp(r.get_i64(3)),
        last_login_at: Timestamp(r.get_i64(4)),
    }))
}

pub(crate) async fn session_user(
    driver: &dyn AsyncSqlDriver,
    token_hash: &str,
    now: Timestamp,
) -> Result<Option<OidcSessionUser>, MetaError> {
    let row = query_one(
        driver,
        "SELECT id, display_name, access_key_id, policy FROM users
             WHERE id=(SELECT user_id FROM oidc_sessions WHERE token_hash=?1 AND expires_at>?2)
               AND is_active=1 AND role='administrator'",
        vec![Value::Text(token_hash.to_owned()), Value::Int(now.0)],
    )
    .await?;
    Ok(row.map(|r| OidcSessionUser {
        user_id: UserId(r.get_text(0)),
        display_name: r.get_text(1),
        access_key_id: r.get_text(2),
        policy: r.get_opt_text(3),
    }))
}

pub(crate) async fn set_config(
    driver: &dyn AsyncSqlDriver,
    record: &OidcConfigRecord,
) -> Result<MutationOutcome, MetaError> {
    let settings = &record.settings;
    let sql = if record.revision == 0 {
        "INSERT INTO oidc_config (id, enabled, display_name, issuer, client_id,
             client_secret_sealed, scopes, group_claim, allowed_groups, updated_at, revision)
         VALUES (1, ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10 + 1)
         ON CONFLICT(id) DO NOTHING"
    } else {
        "UPDATE oidc_config SET enabled=?1, display_name=?2, issuer=?3, client_id=?4,
             client_secret_sealed=COALESCE(?5, client_secret_sealed), scopes=?6, group_claim=?7,
             allowed_groups=?8, updated_at=?9, revision=revision+1
         WHERE id=1 AND revision=?10 AND revision<9223372036854775807"
    };
    let count = driver
        .execute(
            sql,
            vec![
                Value::Int(i64::from(settings.enabled)),
                Value::Text(settings.display_name.clone()),
                Value::Text(settings.issuer.clone()),
                Value::Text(settings.client_id.clone()),
                record
                    .client_secret_sealed
                    .clone()
                    .map_or(Value::Null, Value::Blob),
                Value::Text(to_json(&settings.scopes)),
                Value::Text(settings.group_claim.clone()),
                Value::Text(to_json(&settings.allowed_groups)),
                Value::Int(record.updated_at.0),
                Value::Int(record.revision),
            ],
        )
        .await?;
    if count != 1 {
        return Err(MetaError::PreconditionFailed);
    }
    driver.execute("DELETE FROM oidc_sessions", vec![]).await?;
    Ok(MutationOutcome::Ack)
}

pub(crate) async fn finish_login(
    driver: &dyn AsyncSqlDriver,
    login: &OidcLogin,
) -> Result<MutationOutcome, MetaError> {
    if let Some(revision) = login.database_revision
        && !query_one(
            driver,
            "SELECT EXISTS(SELECT 1 FROM oidc_config WHERE id=1 AND enabled=1 AND revision=?1)",
            vec![Value::Int(revision)],
        )
        .await?
        .is_some_and(|r| r.get_i64(0) == 1)
    {
        return Err(MetaError::PreconditionFailed);
    }
    let link = &login.identity;
    let user_id = match identity(driver, &link.issuer, &link.subject).await? {
        Some(existing) => {
            let allowed = query_one(
                driver,
                "SELECT EXISTS(SELECT 1 FROM users
                 WHERE id=?1 AND is_active=1 AND role='administrator')",
                vec![Value::Text(existing.user_id.0.clone())],
            )
            .await?
            .is_some_and(|r| r.get_i64(0) == 1);
            if !allowed {
                return Ok(MutationOutcome::OidcUserNotAllowed);
            }
            driver
                .execute(
                    "UPDATE oidc_identities SET email=?3, display_name=?4, last_login_at=?5
                 WHERE issuer=?1 AND subject=?2",
                    vec![
                        Value::Text(link.issuer.clone()),
                        Value::Text(link.subject.clone()),
                        Value::Text(link.email.clone()),
                        Value::Text(link.display_name.clone()),
                        Value::Int(link.last_login_at.0),
                    ],
                )
                .await?;
            existing.user_id
        }
        None => {
            if link.user_id != login.user.user.id
                || !login.user.user.is_active
                || login.user.user.role != cairn_types::auth::Role::Administrator
            {
                return Err(MetaError::Integrity);
            }
            crate::apply::insert_user(driver, &login.user).await?;
            driver
                .execute(
                    "INSERT INTO oidc_identities
                 (issuer, subject, user_id, email, display_name, created_at, last_login_at)
                 VALUES (?1,?2,?3,?4,?5,?6,?7)",
                    vec![
                        Value::Text(link.issuer.clone()),
                        Value::Text(link.subject.clone()),
                        Value::Text(link.user_id.0.clone()),
                        Value::Text(link.email.clone()),
                        Value::Text(link.display_name.clone()),
                        Value::Int(link.created_at.0),
                        Value::Int(link.last_login_at.0),
                    ],
                )
                .await?;
            link.user_id.clone()
        }
    };
    driver
        .execute(
            "DELETE FROM oidc_sessions WHERE expires_at<=?1",
            vec![Value::Int(link.last_login_at.0)],
        )
        .await?;
    driver
        .execute(
            "INSERT INTO oidc_sessions (token_hash, user_id, created_at, expires_at)
         VALUES (?1,?2,?3,?4)",
            vec![
                Value::Text(login.token_hash.clone()),
                Value::Text(user_id.0),
                Value::Int(link.last_login_at.0),
                Value::Int(login.expires_at.0),
            ],
        )
        .await?;
    Ok(MutationOutcome::Ack)
}

pub(crate) async fn revoke_user(driver: &dyn AsyncSqlDriver, id: &UserId) -> Result<(), MetaError> {
    driver
        .execute(
            "DELETE FROM oidc_sessions WHERE user_id=?1",
            vec![Value::Text(id.0.clone())],
        )
        .await?;
    Ok(())
}
