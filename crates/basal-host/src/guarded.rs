//! Threads that the program can't do without.
//!
//! A panic ends only its own thread. When that thread serves the whole program,
//! such as the one that reads the answers to approval cards, nobody notices that
//! it is gone, and its work stops until the next restart.

use std::any::Any;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::thread::{Builder, JoinHandle};

/// Starts a named thread and tells `panicked` when `work` panics, so that the
/// program can end and start anew. A `work` that returns has ended in order, as
/// at a shutdown, and nothing is told.
///
/// `work` and all it holds is gone when `panicked` is called.
pub fn spawn(
    name: impl Into<String>,
    panicked: impl FnOnce(&str) + Send + 'static,
    work: impl FnOnce() + Send + 'static,
) -> std::io::Result<JoinHandle<()>> {
    let name = name.into();
    let thread = name.clone();
    Builder::new().name(name).spawn(move || {
        if let Err(panic) = catch_unwind(AssertUnwindSafe(work)) {
            let why = format!("the {thread} thread panicked: {}", message(&*panic));
            tracing::error!("{why}");
            panicked(&why);
        }
    })
}

fn message(panic: &(dyn Any + Send)) -> &str {
    panic
        .downcast_ref::<String>()
        .map(String::as_str)
        .or_else(|| panic.downcast_ref::<&str>().copied())
        .unwrap_or("unknown panic")
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc;

    #[test]
    fn only_a_panic_is_reported() {
        let run = |work: fn()| {
            let (told, reports) = mpsc::channel();
            let panicked = move |why: &str| told.send(why.to_owned()).unwrap();
            let thread = spawn("test-worker", panicked, work).unwrap();
            assert_eq!(thread.thread().name(), Some("test-worker"));
            thread.join().unwrap();
            reports.iter().collect::<Vec<_>>()
        };
        assert_eq!(run(|| {}), Vec::<String>::new());
        assert_eq!(
            run(|| panic!("no answer")),
            ["the test-worker thread panicked: no answer"]
        );
        let formatted = run(|| {
            let missing = 3;
            panic!("{missing} answers")
        });
        assert_eq!(formatted, ["the test-worker thread panicked: 3 answers"]);
    }
}
