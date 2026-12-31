//! The `restore` command never enters supervised startup. Only the local service
//! can confirm the destination and authorize a folder change.

use std::ffi::OsString;
use std::io;
use std::process::ExitCode;

use basal_module::restore_command::with_progress;
use cortexkit_restore::answer::{Answer, Progress, codes};
use cortexkit_restore::call::Call;

pub(super) fn run(args: impl Iterator<Item = OsString>) -> ExitCode {
    let call = match Call::parse(args) {
        Ok(call) => call,
        Err(error) => {
            let _ = error.write_report(io::stderr().lock());
            return ExitCode::from(error.exit_code() as u8);
        }
    };
    let mut progress = Progress::new(io::stdout().lock(), "files");
    let mut done = 0;
    let mut output_failed = false;
    let answer = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime.block_on(with_progress(&call, || {
            done += 1;
            if !output_failed {
                output_failed = progress.worked(done, None).is_err();
            }
        })),
        Err(_) => Answer::refused(codes::RUN_UNKNOWN, "Automations could not start this step."),
    };
    if !output_failed && let Ok(code) = progress.write_answer(&answer) {
        return ExitCode::from(code as u8);
    }
    // The folder may already have changed. Never follow a partial JSON line
    // with another one or claim that the step did not run.
    eprintln!("Automations could not send the restore result.");
    ExitCode::FAILURE
}
