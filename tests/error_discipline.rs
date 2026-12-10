//! Error-discipline guard check for `ouro-ipc` (CORE-007 acceptance 19, CORE-011).

#[test]
fn crate_passes_error_discipline_guard() {
    ouro_test::discipline::check_crate!();
}
