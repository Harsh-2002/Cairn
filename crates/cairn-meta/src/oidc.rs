//! Account-global OIDC settings, identity links and revocable browser sessions.

use crate::model::{engine_err, to_json};
use cairn_types::MetaError;
use cairn_types::id::UserId;
use cairn_types::meta::{
    MutationOutcome, OidcConfigRecord, OidcIdentity, OidcLogin, OidcSessionUser, OidcSettings,
};
use cairn_types::time::Timestamp;
use rusqlite::{Connection, OptionalExtension, params};

pub(crate) fn config(conn: &Connection) -> Result<Option<OidcConfigRecord>, MetaError> {
    let row = conn
        .query_row(
            "SELECT enabled, display_name, issuer, client_id, client_secret_sealed,
                    scopes, group_claim, allowed_groups, revision, updated_at
             FROM oidc_config WHERE id=1",
            [],
            |r| {
                Ok((
                    OidcConfigRecord {
                        settings: OidcSettings {
                            enabled: r.get(0)?,
                            display_name: r.get(1)?,
                            issuer: r.get(2)?,
                            client_id: r.get(3)?,
                            scopes: Vec::new(),
                            group_claim: r.get(6)?,
                            allowed_groups: Vec::new(),
                        },
                        client_secret_sealed: r.get(4)?,
                        revision: r.get(8)?,
                        updated_at: Timestamp(r.get(9)?),
                    },
                    r.get::<_, String>(5)?,
                    r.get::<_, String>(7)?,
                ))
            },
        )
        .optional()
        .map_err(engine_err)?;
    row.map(|(mut record, scopes, groups)| {
        let invalid = |_| MetaError::Engine("invalid stored OIDC settings".into());
        record.settings.scopes = serde_json::from_str(&scopes).map_err(invalid)?;
        record.settings.allowed_groups = serde_json::from_str(&groups).map_err(invalid)?;
        Ok(record)
    })
    .transpose()
}

pub(crate) fn identity(
    conn: &Connection,
    issuer: &str,
    subject: &str,
) -> Result<Option<OidcIdentity>, MetaError> {
    conn.query_row(
        "SELECT user_id, email, display_name, created_at, last_login_at
         FROM oidc_identities WHERE issuer=?1 AND subject=?2",
        params![issuer, subject],
        |r| {
            Ok(OidcIdentity {
                issuer: issuer.to_owned(),
                subject: subject.to_owned(),
                user_id: UserId(r.get(0)?),
                email: r.get(1)?,
                display_name: r.get(2)?,
                created_at: Timestamp(r.get(3)?),
                last_login_at: Timestamp(r.get(4)?),
            })
        },
    )
    .optional()
    .map_err(engine_err)
}

pub(crate) fn session_user(
    conn: &Connection,
    token_hash: &str,
    now: Timestamp,
) -> Result<Option<OidcSessionUser>, MetaError> {
    conn.query_row(
        "SELECT id, display_name, access_key_id, policy FROM users
         WHERE id=(SELECT user_id FROM oidc_sessions WHERE token_hash=?1 AND expires_at>?2)
           AND is_active=1 AND role='administrator'",
        params![token_hash, now.0],
        |r| {
            Ok(OidcSessionUser {
                user_id: UserId(r.get(0)?),
                display_name: r.get(1)?,
                access_key_id: r.get(2)?,
                policy: r.get(3)?,
            })
        },
    )
    .optional()
    .map_err(engine_err)
}

pub(crate) fn set_config(
    conn: &Connection,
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
    let count = conn
        .execute(
            sql,
            params![
                settings.enabled,
                settings.display_name,
                settings.issuer,
                settings.client_id,
                record.client_secret_sealed,
                to_json(&settings.scopes),
                settings.group_claim,
                to_json(&settings.allowed_groups),
                record.updated_at.0,
                record.revision,
            ],
        )
        .map_err(engine_err)?;
    if count != 1 {
        return Err(MetaError::PreconditionFailed);
    }
    conn.execute("DELETE FROM oidc_sessions", [])
        .map_err(engine_err)?;
    Ok(MutationOutcome::Ack)
}

pub(crate) fn finish_login(
    conn: &Connection,
    login: &OidcLogin,
) -> Result<MutationOutcome, MetaError> {
    if let Some(revision) = login.database_revision
        && !conn
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM oidc_config WHERE id=1 AND enabled=1 AND revision=?1)",
                [revision],
                |r| r.get::<_, bool>(0),
            )
            .map_err(engine_err)?
    {
        return Err(MetaError::PreconditionFailed);
    }

    let link = &login.identity;
    let user_id = match identity(conn, &link.issuer, &link.subject)? {
        Some(existing) => {
            let allowed = conn
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM users
                     WHERE id=?1 AND is_active=1 AND role='administrator')",
                    [&existing.user_id.0],
                    |r| r.get::<_, bool>(0),
                )
                .map_err(engine_err)?;
            if !allowed {
                return Ok(MutationOutcome::OidcUserNotAllowed);
            }
            conn.execute(
                "UPDATE oidc_identities SET email=?3, display_name=?4, last_login_at=?5
                 WHERE issuer=?1 AND subject=?2",
                params![
                    link.issuer,
                    link.subject,
                    link.email,
                    link.display_name,
                    link.last_login_at.0
                ],
            )
            .map_err(engine_err)?;
            existing.user_id
        }
        None => {
            if link.user_id != login.user.user.id
                || !login.user.user.is_active
                || login.user.user.role != cairn_types::auth::Role::Administrator
            {
                return Err(MetaError::Integrity);
            }
            crate::apply::insert_user(conn, &login.user)?;
            conn.execute(
                "INSERT INTO oidc_identities
                 (issuer, subject, user_id, email, display_name, created_at, last_login_at)
                 VALUES (?1,?2,?3,?4,?5,?6,?7)",
                params![
                    link.issuer,
                    link.subject,
                    link.user_id.0,
                    link.email,
                    link.display_name,
                    link.created_at.0,
                    link.last_login_at.0,
                ],
            )
            .map_err(engine_err)?;
            link.user_id.clone()
        }
    };
    conn.execute(
        "DELETE FROM oidc_sessions WHERE expires_at<=?1",
        [link.last_login_at.0],
    )
    .map_err(engine_err)?;
    conn.execute(
        "INSERT INTO oidc_sessions (token_hash, user_id, created_at, expires_at)
         VALUES (?1,?2,?3,?4)",
        params![
            login.token_hash,
            user_id.0,
            link.last_login_at.0,
            login.expires_at.0
        ],
    )
    .map_err(engine_err)?;
    Ok(MutationOutcome::Ack)
}

pub(crate) fn revoke_user(conn: &Connection, id: &UserId) -> Result<(), MetaError> {
    conn.execute("DELETE FROM oidc_sessions WHERE user_id=?1", [&id.0])
        .map_err(engine_err)?;
    Ok(())
}
