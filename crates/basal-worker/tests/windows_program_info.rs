//! What Windows reads from the finished program. A program without a name
//! builds and runs all the same, so nothing else notices when it's lost.
#![cfg(windows)]

use cortexkit_windows_program_info::{Program, check_program};

mod windows_common;

#[test]
fn windows_shows_the_programs_name_version_and_icon() {
    check_program(
        windows_common::dev_binary(env!("CARGO_BIN_EXE_ck-basal-worker")),
        &Program {
            file: "ck-basal-worker",
            description: "Automations script runner",
            version: env!("CARGO_PKG_VERSION"),
        },
    )
    .unwrap_or_else(|wrong| panic!("{wrong}"));
}
