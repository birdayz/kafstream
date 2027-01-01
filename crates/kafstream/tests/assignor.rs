//! Check the public configuration with a private environment for each case.

use std::process::Command;

use kafstream::{Assignor, Config};

#[test]
fn assignor_from_env() {
    // Never change the environment of other tests in this process.
    if let Ok(expected) = std::env::var("TEST_EXPECT_ASSIGNOR") {
        let result = Config::from_env().map(|config| config.assignor);
        match (expected.as_str(), result) {
            ("sticky", Ok(Assignor::Sticky)) => {}
            ("weighted", Ok(Assignor::Weighted { weights })) => {
                let expected = [("catalog".into(), 20), ("prices".into(), 3)];
                assert_eq!(weights, expected.into());
            }
            ("error", Err(e)) => assert!(e.to_string().contains("KSTREAMS_ASSIGNOR"), "{e:#}"),
            (expected, actual) => panic!("expected {expected}, got {actual:?}"),
        }
        return;
    }

    let valid = r#"{"catalog":20,"prices":3}"#;
    for (strategy, weights, expected) in [
        (None, None, "sticky"),
        (Some("weighted"), Some(valid), "weighted"),
        (Some("weighted"), None, "error"),
        (Some("sticky"), Some(valid), "error"),
        (Some("weighted"), Some("{"), "error"),
        (Some("weighted"), Some(r#"{"catalog":20} {}"#), "error"),
    ] {
        let mut test = Command::new(std::env::current_exe().unwrap());
        test.args(["--exact", "assignor_from_env"])
            .env_clear()
            .env("TEST_EXPECT_ASSIGNOR", expected)
            .env("KAFKA_BROKERS", "localhost:9092")
            .env("KSTREAMS_STATE", "memory:///");
        if let Some(strategy) = strategy {
            test.env("KSTREAMS_ASSIGNOR", strategy);
        }
        if let Some(weights) = weights {
            test.env("KSTREAMS_ASSIGNOR_WEIGHTS", weights);
        }
        assert!(test.status().unwrap().success(), "{strategy:?} {weights:?}");
    }
}
