//! Offline preparation of a staged copy of a Basal store before it is placed
//! back into service after a backup or a move to another computer.
//!
//! The API in this module works on a dedicated, already-opened staged
//! [`crate::Store`] that the caller opened with current migrations and no run
//! log. It is only for a newly staged database and has no authority to open a
//! live module data directory. It never consults a run log or an old run actor,
//! connects no host, starts no worker, and exposes no RPC, command or hook.
//!
//! **Precondition for the caller before placement:** before the first normal
//! open of the placed copy, the run-log directory for that store must be absent
//! or moved aside. This applies both when the copy returns to the computer
//! that wrote it (`this_computer` true) and when it moves to a replacement
//! computer (`this_computer` false). The copy keeps its store id and log epoch,
//! so with an old run-log directory beside it, startup can take the ordinary
//! recovery path and read that log (`crates/basal-core/src/run_log/restore.rs`).
//! Leaving the log high-water mark and other run-log metadata untouched during
//! the offline pass is safe only under this precondition: the first open
//! without a log directory starts a new epoch above the stored mark and drops
//! the old segments.

pub mod interrupted;
pub mod stopped;
