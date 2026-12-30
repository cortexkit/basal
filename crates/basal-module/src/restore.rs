//! The `restore` command never enters supervised startup. Only the local service
//! can confirm the destination and authorize a folder change.

use std::ffi::OsString;
use std::io;
use std::process::ExitCode;

use basal_module::restore_command::{check_or_place, undo};
use cortexkit_restore::answer::{Answer, codes};
use cortexkit_restore::call::Call;

pub(super) fn run(args: impl Iterator<Item = OsString>) -> ExitCode {
    let call = match Call::parse(args) {
        Ok(call) => call,
        Err(error) => {
            let _ = error.write_report(io::stderr().lock());
            return ExitCode::from(error.exit_code() as u8);
        }
    };
    let answer = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime.block_on(execute(&call)),
        Err(_) => Answer::refused(codes::RUN_UNKNOWN, "Automations could not start this step."),
    };
    match answer.write_to(&mut io::stdout().lock()) {
        Ok(code) => ExitCode::from(code as u8),
        Err(_) => {
            // The folder may already have changed. Never follow a partial
            // answer with another one or claim that the step did not run.
            eprintln!("Automations could not send the restore result.");
            ExitCode::FAILURE
        }
    }
}

async fn execute(call: &Call) -> Answer {
    if call.is_undo() {
        undo(call).await
    } else {
        check_or_place(call).await
    }
}
