/// Key names that mark a value as secret. Matched as lowercase substrings.
pub const SENSITIVE: [&str; 12] = [
    "access_token",
    "api_key",
    "apikey",
    "authorization",
    "passphrase",
    "passwd",
    "password",
    "private_key",
    "secret",
    "token",
    "keyfile_dict",
    "service_account",
];

/// True when `key` contains any `SENSITIVE` word, ignoring case and outer spaces.
pub fn should_hide(key: &str) -> bool {
    let key = key.trim().to_lowercase();
    SENSITIVE.iter().any(|word| key.contains(word))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hides_sensitive_keys() {
        assert!(should_hide("SENSORS_API_KEY"));
        assert!(should_hide("db_password"));
        assert!(should_hide("Authorization"));
        assert!(should_hide("  Private_Key "));
        assert!(!should_hide("alert_channel"));
    }
}
