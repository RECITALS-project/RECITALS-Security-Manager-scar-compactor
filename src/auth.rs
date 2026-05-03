use jsonwebtoken::{decode, Algorithm, DecodingKey, Validation};
use serde::{Deserialize, Serialize};

const API_KEY_PREFIX: &str = "scar_";

/// Minimal JWT claims — only what we need to validate.
#[derive(Debug, Serialize, Deserialize)]
pub struct JwtClaims {
    pub sub: String,
    pub exp: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub jti: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub username: Option<String>,
}

/// Extract the raw token from an `Authorization: Bearer <token>` header value.
pub fn extract_bearer_token(header_value: &str) -> Option<&str> {
    header_value
        .strip_prefix("Bearer ")
        .map(str::trim)
        .filter(|t| !t.is_empty())
}

/// Returns true if the token looks like an API key (scar_ prefix).
pub fn is_api_key(token: &str) -> bool {
    token.starts_with(API_KEY_PREFIX)
}

/// Validate a JWT token against the given secret and algorithm.
/// Returns the decoded claims if the signature is valid and the token has not expired,
/// or None if validation fails.
pub fn validate_jwt(token: &str, secret: &str, algorithm: &str) -> Option<JwtClaims> {
    if secret.is_empty() {
        tracing::warn!("index_auth_enabled is true but jwt_secret_key is not configured");
        return None;
    }
    let alg = match algorithm.to_uppercase().as_str() {
        "HS384" => Algorithm::HS384,
        "HS512" => Algorithm::HS512,
        _ => Algorithm::HS256,
    };
    let key = DecodingKey::from_secret(secret.as_bytes());
    let mut validation = Validation::new(alg);
    validation.validate_exp = true;
    decode::<JwtClaims>(token, &key, &validation)
        .ok()
        .map(|d| d.claims)
}

