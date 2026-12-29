//! trybuild tests that are expected to either pass (./*.rs) or fail (./fail/*.rs)
//!

#[test]
fn ui() {
    let t = trybuild::TestCases::new();
    t.compile_fail("tests/ui/fail/*.rs");
    t.pass("tests/ui/*.rs");
}
