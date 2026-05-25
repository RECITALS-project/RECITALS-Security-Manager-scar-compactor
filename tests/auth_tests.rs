use compactor::auth::{extract_bearer_token, is_api_key, validate_jwt};
use jsonwebtoken::{encode, EncodingKey, Header};
use serde::{Deserialize, Serialize};

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

#[derive(Serialize, Deserialize)]
struct Claims {
    sub: String,
    exp: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    jti: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    username: Option<String>,
}

fn make_token(sub: &str, exp_offset_secs: i64, secret: &str) -> String {
    use std::time::{SystemTime, UNIX_EPOCH};
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64;
    let exp = (now + exp_offset_secs) as usize;
    let claims = Claims {
        sub: sub.to_string(),
        exp,
        jti: Some("test-jti".to_string()),
        username: Some("testuser".to_string()),
    };
    encode(
        &Header::default(), // HS256
        &claims,
        &EncodingKey::from_secret(secret.as_bytes()),
    )
    .unwrap()
}

// ---------------------------------------------------------------------------
// extract_bearer_token
// ---------------------------------------------------------------------------

#[test]
fn test_extract_bearer_token_valid() {
    let token = extract_bearer_token("Bearer mytoken123");
    assert_eq!(token, Some("mytoken123"));
}

#[test]
fn test_extract_bearer_token_with_whitespace() {
    // Leading/trailing whitespace on the token itself is trimmed
    let token = extract_bearer_token("Bearer   mytoken123  ");
    assert_eq!(token, Some("mytoken123"));
}

#[test]
fn test_extract_bearer_token_missing_bearer_prefix() {
    assert_eq!(extract_bearer_token("mytoken123"), None);
    assert_eq!(extract_bearer_token("Basic dXNlcjpwYXNz"), None);
    assert_eq!(extract_bearer_token("bearer mytoken123"), None); // case-sensitive
}

#[test]
fn test_extract_bearer_token_empty_after_prefix() {
    assert_eq!(extract_bearer_token("Bearer "), None);
    assert_eq!(extract_bearer_token("Bearer    "), None);
}

#[test]
fn test_extract_bearer_token_empty_string() {
    assert_eq!(extract_bearer_token(""), None);
}

// ---------------------------------------------------------------------------
// is_api_key
// ---------------------------------------------------------------------------

#[test]
fn test_is_api_key_with_scar_prefix() {
    assert!(is_api_key("scar_abc123xyz"));
    assert!(is_api_key("scar_"));
}

#[test]
fn test_is_api_key_without_scar_prefix() {
    assert!(!is_api_key("eyJhbGciOiJIUzI1NiJ9.payload.sig")); // JWT
    assert!(!is_api_key("someothertoken"));
    assert!(!is_api_key(""));
    assert!(!is_api_key("SCAR_uppercase")); // prefix is case-sensitive
}

// ---------------------------------------------------------------------------
// validate_jwt
// ---------------------------------------------------------------------------

#[test]
fn test_validate_jwt_valid_token_returns_claims() {
    let secret = "test-secret";
    let token = make_token("42", 3600, secret);
    let claims = validate_jwt(&token, secret, "HS256");
    assert!(claims.is_some());
    assert_eq!(claims.unwrap().sub, "42");
}

#[test]
fn test_validate_jwt_valid_token_sub_is_user_id() {
    let secret = "my-secret";
    let token = make_token("99", 3600, secret);
    let claims = validate_jwt(&token, secret, "HS256").unwrap();
    assert_eq!(claims.sub, "99");
}

#[test]
fn test_validate_jwt_wrong_secret_returns_none() {
    let token = make_token("42", 3600, "correct-secret");
    assert!(validate_jwt(&token, "wrong-secret", "HS256").is_none());
}

#[test]
fn test_validate_jwt_expired_token_returns_none() {
    let secret = "test-secret";
    // jsonwebtoken has a default 60-second leeway; expire well outside that window
    let token = make_token("42", -120, secret);
    assert!(validate_jwt(&token, secret, "HS256").is_none());
}

#[test]
fn test_validate_jwt_empty_secret_returns_none() {
    let token = make_token("42", 3600, "some-secret");
    // Empty secret → rejects regardless of token
    assert!(validate_jwt(&token, "", "HS256").is_none());
}

#[test]
fn test_validate_jwt_malformed_token_returns_none() {
    assert!(validate_jwt("not.a.jwt", "secret", "HS256").is_none());
    assert!(validate_jwt("", "secret", "HS256").is_none());
    assert!(validate_jwt("Bearer eyJ...", "secret", "HS256").is_none());
}

#[test]
fn test_validate_jwt_algorithm_fallback_to_hs256() {
    // Unknown algorithm strings fall back to HS256
    let secret = "test-secret";
    let token = make_token("1", 3600, secret);
    let claims = validate_jwt(&token, secret, "UNKNOWN");
    // Token was signed with HS256 (Header::default()), fallback is HS256 → still valid
    assert!(claims.is_some());
}

#[test]
fn test_validate_jwt_hs256_explicit() {
    let secret = "my-secret";
    let token = make_token("7", 3600, secret);
    assert!(validate_jwt(&token, secret, "HS256").is_some());
}
