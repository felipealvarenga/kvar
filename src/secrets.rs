#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SecretMatch {
    pub rule: &'static str,
    pub line: usize,
}

const KNOWN_PREFIXES: &[(&str, &str, usize)] = &[
    ("ghp_", "github-personal-access-token", 20),
    ("gho_", "github-oauth-token", 20),
    ("ghu_", "github-user-token", 20),
    ("ghs_", "github-server-token", 20),
    ("ghr_", "github-refresh-token", 20),
    ("github_pat_", "github-fine-grained-pat", 20),
    ("sk_live_", "stripe-live-key", 16),
    ("rk_live_", "stripe-restricted-key", 16),
    ("whsec_", "stripe-webhook-secret", 20),
    ("sk-ant-", "anthropic-api-key", 16),
    ("sk-proj-", "openai-project-key", 20),
    ("xai-", "xai-api-key", 20),
    ("xoxb-", "slack-bot-token", 12),
    ("xoxp-", "slack-user-token", 12),
    ("xoxa-", "slack-app-token", 12),
    ("xoxr-", "slack-refresh-token", 12),
    ("xoxs-", "slack-session-token", 12),
    ("AIza", "google-api-key", 35),
    ("npm_", "npm-access-token", 24),
    ("pypi-", "pypi-api-token", 24),
    ("hf_", "huggingface-token", 24),
    ("SG.", "sendgrid-api-key", 24),
    ("brd_", "braind-bearer-token", 24),
];

const DB_URL_SCHEMES: &[&str] = &[
    "postgres://",
    "postgresql://",
    "mysql://",
    "mariadb://",
    "mongodb://",
    "mongodb+srv://",
    "redis://",
    "rediss://",
    "amqp://",
    "amqps://",
];

const ENV_SECRET_KEYS: &[&str] = &[
    "API_KEY",
    "SECRET_KEY",
    "PRIVATE_KEY",
    "ACCESS_TOKEN",
    "AUTH_TOKEN",
    "CLIENT_SECRET",
    "PASSWORD",
    "PASSWD",
    "JWT_SECRET",
    "SIGNING_SECRET",
    "WEBHOOK_SECRET",
];

const PLACEHOLDERS: &[&str] = &[
    "example",
    "placeholder",
    "changeme",
    "your_",
    "your-",
    "replace_me",
    "replace-me",
    "dummy",
    "fake",
    "sample",
    "redacted",
    "xxxxxx",
    "000000",
];

/// Scan text for high-confidence secrets, returning the first match without echoing the secret.
pub fn scan(content: &str) -> Option<SecretMatch> {
    for (idx, line) in content.lines().enumerate() {
        let line_no = idx + 1;
        if let Some(rule) = scan_line(line) {
            return Some(SecretMatch {
                rule,
                line: line_no,
            });
        }
    }
    None
}

pub fn redact_lines(content: &str) -> String {
    let mut out = Vec::new();
    let mut in_pem = false;
    for line in content.lines() {
        if in_pem {
            out.push("[redacted secret]".to_string());
            if line.trim().contains("-----END ") && line.trim().contains("PRIVATE KEY-----") {
                in_pem = false;
            }
            continue;
        }
        if contains_private_key_header(line) {
            in_pem = true;
            out.push("[redacted secret]".to_string());
            continue;
        }
        if scan_line(line).is_some() {
            out.push("[redacted secret]".to_string());
        } else {
            out.push(line.to_string());
        }
    }
    out.join("\n")
}

fn scan_line(line: &str) -> Option<&'static str> {
    if contains_private_key_header(line) {
        return Some("private-key-pem");
    }
    if contains_aws_key(line) {
        return Some("aws-access-key");
    }
    for &(prefix, rule, min_tail) in KNOWN_PREFIXES {
        if has_prefixed_token(line, prefix, min_tail) {
            return Some(rule);
        }
    }
    if contains_legacy_openai_key(line) {
        return Some("openai-api-key");
    }
    if contains_db_url_with_password(line) {
        return Some("database-url-credentials");
    }
    if contains_jwt(line) {
        return Some("jwt-token");
    }
    if contains_bearer_token(line) {
        return Some("bearer-token");
    }
    if contains_env_secret(line) {
        return Some("credential-assignment");
    }
    None
}

fn contains_private_key_header(line: &str) -> bool {
    let trimmed = line.trim();
    trimmed.contains("-----BEGIN ") && trimmed.contains("PRIVATE KEY-----")
}

fn is_token_char(b: u8) -> bool {
    b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.')
}

fn is_boundary_before(bytes: &[u8], start: usize) -> bool {
    start == 0 || !is_token_char(bytes[start - 1])
}

fn is_placeholder(val: &str) -> bool {
    let lower = val.to_ascii_lowercase();
    if lower.starts_with('<') || lower.starts_with('$') || lower.starts_with("${") {
        return true;
    }
    if PLACEHOLDERS.iter().any(|p| lower.contains(p)) {
        return true;
    }
    let bytes = val.as_bytes();
    bytes.len() >= 8 && bytes.iter().all(|&b| b == bytes[0])
}

fn has_prefixed_token(line: &str, prefix: &str, min_tail: usize) -> bool {
    let bytes = line.as_bytes();
    let mut offset = 0;
    while let Some(pos) = line[offset..].find(prefix) {
        let start = offset + pos;
        offset = start + prefix.len();
        if !is_boundary_before(bytes, start) {
            continue;
        }
        let tail_start = start + prefix.len();
        let tail_len = bytes[tail_start..]
            .iter()
            .take_while(|&&b| is_token_char(b))
            .count();
        if tail_len >= min_tail {
            let candidate = &line[start..tail_start + tail_len];
            if !is_placeholder(candidate) {
                return true;
            }
        }
    }
    false
}

fn contains_legacy_openai_key(line: &str) -> bool {
    let bytes = line.as_bytes();
    let mut offset = 0;
    while let Some(pos) = line[offset..].find("sk-") {
        let start = offset + pos;
        offset = start + 3;
        if !is_boundary_before(bytes, start) {
            continue;
        }
        let tail = &bytes[start + 3..];
        let len = tail
            .iter()
            .take_while(|&&b| b.is_ascii_alphanumeric())
            .count();
        if len >= 40 {
            let candidate = &line[start..start + 3 + len];
            if !is_placeholder(candidate)
                && has_mixed_secret_chars(&line[start + 3..start + 3 + len])
            {
                return true;
            }
        }
    }
    false
}

fn contains_db_url_with_password(line: &str) -> bool {
    let lower = line.to_ascii_lowercase();
    for scheme in DB_URL_SCHEMES {
        let mut offset = 0;
        while let Some(pos) = lower[offset..].find(scheme) {
            let start = offset + pos + scheme.len();
            offset = start;
            let rest = &line[start..];
            let end = rest
                .find(|c: char| c.is_whitespace() || matches!(c, '"' | '\'' | '`' | ')' | '>'))
                .unwrap_or(rest.len());
            let authority_and_path = &rest[..end];
            let authority = authority_and_path
                .split('/')
                .next()
                .unwrap_or(authority_and_path);
            let Some((userinfo, host)) = authority.rsplit_once('@') else {
                continue;
            };
            if host.is_empty() {
                continue;
            }
            let Some((_, pass)) = userinfo.split_once(':') else {
                continue;
            };
            if pass.len() >= 6 && !is_placeholder(pass) && pass != "password" && pass != "pass" {
                return true;
            }
        }
    }
    false
}

fn contains_aws_key(line: &str) -> bool {
    let bytes = line.as_bytes();
    for prefix in ["AKIA", "ASIA"] {
        let mut offset = 0;
        while let Some(pos) = line[offset..].find(prefix) {
            let start = offset + pos;
            offset = start + 4;
            if !is_boundary_before(bytes, start) {
                continue;
            }
            let end = start + 20;
            if end <= bytes.len()
                && bytes[start + 4..end]
                    .iter()
                    .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
                && (end == bytes.len() || !is_token_char(bytes[end]))
                && !is_placeholder(&line[start..end])
            {
                return true;
            }
        }
    }
    false
}

fn contains_jwt(line: &str) -> bool {
    let mut offset = 0;
    let bytes = line.as_bytes();
    while let Some(pos) = line[offset..].find("eyJ") {
        let start = offset + pos;
        offset = start + 3;
        if !is_boundary_before(bytes, start) {
            continue;
        }
        let token_len = bytes[start..]
            .iter()
            .take_while(|&&b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
            .count();
        let token = &line[start..start + token_len];
        let mut parts = token.split('.');
        if let (Some(h), Some(p), Some(s), None) =
            (parts.next(), parts.next(), parts.next(), parts.next())
            && h.len() >= 16
            && p.starts_with("eyJ")
            && p.len() >= 16
            && s.len() >= 16
            && !is_placeholder(token)
        {
            return true;
        }
    }
    false
}

fn contains_bearer_token(line: &str) -> bool {
    let lower = line.to_ascii_lowercase();
    let mut offset = 0;
    while let Some(pos) = lower[offset..].find("bearer ") {
        let start = offset + pos + "bearer ".len();
        offset = start;
        let rest = line[start..].trim_start();
        let val_len = rest
            .as_bytes()
            .iter()
            .take_while(|&&b| {
                b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.' | b'+' | b'/' | b'=')
            })
            .count();
        if val_len >= 24 {
            let val = &rest[..val_len];
            if !is_placeholder(val) && has_mixed_secret_chars(val) {
                return true;
            }
        }
    }
    false
}

fn contains_env_secret(line: &str) -> bool {
    let trimmed = line.trim();
    if trimmed.starts_with('#') || trimmed.starts_with("//") {
        return false;
    }
    let Some((lhs, rhs)) = trimmed.split_once('=') else {
        return false;
    };
    let key = lhs.trim().trim_start_matches("export ").trim();
    if key.is_empty() || key.contains(' ') {
        return false;
    }
    let upper_key = key.to_ascii_uppercase();
    if !ENV_SECRET_KEYS
        .iter()
        .any(|suffix| upper_key.ends_with(suffix))
    {
        return false;
    }
    let val = rhs.trim().trim_matches('"').trim_matches('\'').trim();
    val.len() >= 16 && !val.contains(' ') && !is_placeholder(val) && has_mixed_secret_chars(val)
}

fn has_mixed_secret_chars(val: &str) -> bool {
    let has_alpha = val.bytes().any(|b| b.is_ascii_alphabetic());
    let has_digit = val.bytes().any(|b| b.is_ascii_digit());
    has_alpha && has_digit
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn allows_normal_markdown_and_placeholders() {
        let md = "\
# Setup notes

Use `Authorization: Bearer YOUR_STATIC_TOKEN_HERE` or `API_KEY=<replace_me>`.
Example DSN: `postgres://user:password@localhost:5432/app` or `postgres://user:example@db/app`.
Discuss `sk_live_` prefix rules without an actual key.
";
        assert_eq!(scan(md), None);
    }

    #[test]
    fn detects_private_key_tokens_and_db_urls() {
        assert_eq!(
            scan("notes\n-----BEGIN OPENSSH PRIVATE KEY-----\nabc\n"),
            Some(SecretMatch {
                rule: "private-key-pem",
                line: 2
            })
        );
        assert_eq!(
            scan("token: ghp_1234567890abcdefghijklmnop"),
            Some(SecretMatch {
                rule: "github-personal-access-token",
                line: 1
            })
        );
        assert_eq!(
            scan("token: brd_A1b2C3d4E5f6G7h8I9j0K1l2M3n4"),
            Some(SecretMatch {
                rule: "braind-bearer-token",
                line: 1
            })
        );
        assert_eq!(
            scan("url: postgres://admin:s3cr3tP4ss99@prod.db.internal:5432/main"),
            Some(SecretMatch {
                rule: "database-url-credentials",
                line: 1
            })
        );
        assert_eq!(
            scan("legacy: sk-Ab12Cd34Ef56Gh78Ij90Kl12Mn34Op56Qr78St90Uv12"),
            Some(SecretMatch {
                rule: "openai-api-key",
                line: 1
            })
        );
        assert_eq!(
            scan("webhook: whsec_1234567890abcdefghijklmno"),
            Some(SecretMatch {
                rule: "stripe-webhook-secret",
                line: 1
            })
        );
        assert_eq!(
            scan("OPENAI_API_KEY=Abc123Def456Ghi789Jkl012"),
            Some(SecretMatch {
                rule: "credential-assignment",
                line: 1
            })
        );
    }
}
