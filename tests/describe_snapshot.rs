//! The server instructions and tool schemas are the interface an agent
//! sees: any change to them must be deliberate. This compares
//! `email-mcp --describe --json` with the committed snapshot.
//!
//! After an intended change, regenerate it with
//! `UPDATE_DESCRIBE_SNAPSHOT=1 cargo test --test describe_snapshot`.

use std::path::Path;
use std::process::Command;

#[test]
fn describe_matches_snapshot() {
    let out = Command::new(env!("CARGO_BIN_EXE_email-mcp"))
        .args(["--describe", "--json"])
        .output()
        .expect("run email-mcp --describe --json");
    assert!(
        out.status
            .success(),
        "--describe failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let actual = String::from_utf8(out.stdout).expect("UTF-8 output");

    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/describe.json");
    if std::env::var_os("UPDATE_DESCRIBE_SNAPSHOT").is_some() {
        std::fs::write(&path, &actual).expect("write snapshot");
        return;
    }
    let expected = std::fs::read_to_string(&path).expect("read tests/describe.json");
    assert!(
        actual == expected,
        "--describe output differs from tests/describe.json; if the change is \
         intended, rerun with UPDATE_DESCRIBE_SNAPSHOT=1"
    );
}
