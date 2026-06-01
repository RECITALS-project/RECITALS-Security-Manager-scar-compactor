use anyhow::Result;
use sqlx::postgres::PgPoolOptions;
use sqlx::Row;

pub type DbPool = sqlx::PgPool;

/// Create a connection pool to the collector's PostgreSQL database.
pub async fn connect(url: &str) -> Result<DbPool> {
    let pool = PgPoolOptions::new()
        .max_connections(5)
        .connect(url)
        .await?;
    Ok(pool)
}

/// Validates an API key by SHA-256 hash.
/// Returns the user_id if the key is active, not expired, and the owning user is active.
pub async fn validate_api_key(pool: &DbPool, key_hash: &str) -> Result<Option<i32>> {
    let row = sqlx::query(
        r#"
        SELECT ak.user_id
        FROM api_keys ak
        JOIN users u ON ak.user_id = u.id
        WHERE ak.key_hash = $1
          AND ak.is_active = true
          AND u.is_active = true
          AND (ak.expires_at IS NULL OR ak.expires_at > NOW())
        LIMIT 1
        "#,
    )
    .bind(key_hash)
    .fetch_optional(pool)
    .await?;
    Ok(row.map(|r| r.get::<i32, _>("user_id")))
}

/// Confirms that a user account is still active.
/// Used for JWT auth where the token may outlive account deactivation.
pub async fn validate_user_active(pool: &DbPool, user_id: i32) -> Result<bool> {
    let row = sqlx::query("SELECT 1 FROM users WHERE id = $1 AND is_active = true")
        .bind(user_id)
        .fetch_optional(pool)
        .await?;
    Ok(row.is_some())
}

/// Checks whether a user has write access to the given index.
///
/// Mirrors the collector's `_user_has_x_access_to_index` logic:
///   1. Admin role bypass — any user with role name `admin` can write anywhere
///   2. User-level permission — exact `index_name` match or wildcard `*`
///   3. Role-level permission — same match criteria, with recursive parent-role traversal
///
/// The `*` wildcard means "write access to all indexes" and is checked alongside
/// the exact index name so that a single permission row can cover all buckets.
pub async fn user_has_index_write_access(
    pool: &DbPool,
    user_id: i32,
    index_name: &str,
) -> Result<bool> {
    // 1. Admin bypass
    let admin = sqlx::query(
        r#"
        SELECT 1 FROM user_roles ur
        JOIN roles r ON ur.role_id = r.id
        WHERE ur.user_id = $1 AND r.name = 'admin'
        LIMIT 1
        "#,
    )
    .bind(user_id)
    .fetch_optional(pool)
    .await?;
    if admin.is_some() {
        return Ok(true);
    }

    // 2. User-level permission (exact match or wildcard)
    let user_perm = sqlx::query(
        r#"
        SELECT 1 FROM user_permissions
        WHERE user_id = $1
          AND (index_name = $2 OR index_name = '*')
          AND write_permission = true
        LIMIT 1
        "#,
    )
    .bind(user_id)
    .bind(index_name)
    .fetch_optional(pool)
    .await?;
    if user_perm.is_some() {
        return Ok(true);
    }

    // 3. Role-level permission with recursive parent traversal (exact match or wildcard)
    let role_perm = sqlx::query(
        r#"
        WITH RECURSIVE role_tree AS (
            SELECT r.id, r.parent_id
            FROM roles r
            JOIN user_roles ur ON r.id = ur.role_id
            WHERE ur.user_id = $1
            UNION ALL
            SELECT r.id, r.parent_id
            FROM roles r
            JOIN role_tree rt ON r.id = rt.parent_id
        )
        SELECT 1 FROM role_permissions rp
        JOIN role_tree rt ON rp.role_id = rt.id
        WHERE (rp.index_name = $2 OR rp.index_name = '*')
          AND rp.write_permission = true
        LIMIT 1
        "#,
    )
    .bind(user_id)
    .bind(index_name)
    .fetch_optional(pool)
    .await?;
    Ok(role_perm.is_some())
}
