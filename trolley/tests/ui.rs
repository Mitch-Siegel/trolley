//! trybuild tests that are expected to either pass (./*.rs) or fail (./fail/*.rs)
//!

/// Designed to run only with cargo 1.100.0 (github ci.yml)
/// `cargo +1.100.0 test -p trolley --test ui --all-features --locked`
/// changing this verison may require re-generateion of trybuild .stderr files
#[test]
fn ui() {
    let t = trybuild::TestCases::new();
    t.compile_fail("tests/ui/fail/*.rs");
    t.pass("tests/ui/*.rs");
}
