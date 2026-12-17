//! Policy JSON parsing lives in `cairn-types` (`cairn_types::policy`) so the metadata cache can
//! expose typed cached bucket policies without a dependency from the metadata crate back into the
//! policy engine. Re-exported here for the existing authz API surface.

pub use cairn_types::policy::{intersect_admin_session_policy, parse_policy, parse_user_policy};
