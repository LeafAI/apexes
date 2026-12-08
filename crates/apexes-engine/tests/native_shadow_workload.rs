// The actual release supervisor is Linux-specific. Its existing fixture
// tests exercise policy separately; this test executes the native workload.
#[cfg(target_os = "linux")]
#[test]
fn native_shadow_workload_runs_under_fenced_supervisor() {
    let script = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../scripts/qualify_native_shadow_workload.py");
    let result = std::process::Command::new("python3")
        .arg("-B")
        .arg(script)
        .arg("--binary")
        .arg(env!("CARGO_BIN_EXE_apexes-shadow-workload"))
        .output()
        .expect("run native supervisor qualification");
    assert!(
        result.status.success(),
        "{}\n{}",
        String::from_utf8_lossy(&result.stdout),
        String::from_utf8_lossy(&result.stderr)
    );
}
