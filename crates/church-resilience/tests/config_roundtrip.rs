//! TOML documents survive a TOML value round trip and report actionable errors.
#![cfg(feature = "config")]

use church_resilience::{ConfigError, ResilienceConfig};
use std::time::Duration;

#[test]
fn toml_document_roundtrip_preserves_config_and_named_settings() {
    let input = r#"
[bulkheads.db]
max_concurrent = 3
max_waiting = 2
max_wait = "250ms"
[retries.api]
retries = 2
base = "1.5s"
[hedges.api]
delay = "40ms"
max_hedges = 1
"#;
    let original = ResilienceConfig::from_toml(input).expect("configuration");
    let value: toml::Value = toml::from_str(input).expect("TOML value");
    let rewritten = toml::to_string(&value).expect("serialize TOML value");
    let reread = ResilienceConfig::from_toml(&rewritten).expect("rewritten configuration");
    assert_eq!(original, reread);
    assert_eq!(
        reread.bulkheads["db"].max_wait,
        Some(Duration::from_millis(250))
    );
    assert_eq!(reread.retries["api"].base, Duration::from_millis(1500));
    assert_eq!(reread.hedges["api"].delay, Duration::from_millis(40));
}

#[test]
fn errors_identify_unknown_key_and_bad_duration_with_location() {
    for (input, message) in [
        ("[bulkheads.db]\nmax_concurent = 3\n", "max_concurent"),
        ("[hedges.api]\ndelay = \"5fortnights\"\n", "5fortnights"),
    ] {
        let error = ResilienceConfig::from_toml(input).expect_err("invalid config");
        assert!(matches!(error, ConfigError::Parse(_)));
        let text = error.to_string();
        assert!(text.contains("invalid resilience configuration"), "{text}");
        assert!(text.contains(message), "{text}");
        assert!(text.contains("line 2"), "{text}");
    }
}
