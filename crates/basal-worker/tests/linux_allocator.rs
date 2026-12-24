//! The confined worker keeps running when the C library's allocator asks for huge
//! pages.
//!
//! The release worker uses the C library of the machine it runs on. Since glibc
//! 2.43 the allocator does this by itself on 64-bit Arm. Everywhere else a glibc
//! setting switches it on, so this test makes the same calls on every machine. The
//! allocator asks only if the system leaves huge pages to programs (`madvise` mode).
//! Set BASAL_REQUIRE_HUGE_PAGE_ADVICE=1 to fail in any other mode.
#![cfg(target_os = "linux")]
mod common;

use basal_proto::{
    ActivationRequest, ActivationResult, Budgets, JsonText, PROTOCOL_VERSION, ParentMessage,
    Profile, WorkerMessage, read_worker_message, write_parent_message,
};
use std::io::Read;
use std::process::{Command, Stdio};

/// Runs a script that keeps about 16 MiB alive. The heap grows step by step well past
/// the 2 MiB that the allocator may already hold before the worker confines itself.
fn grow_the_heap(tunables: Option<&str>) -> ActivationResult {
    let mut command = Command::new(common::worker_binary());
    command
        .arg("--landlock=required")
        .env_clear()
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    if let Some(tunables) = tunables {
        command.env("GLIBC_TUNABLES", tunables);
    }
    let mut child = command.spawn().unwrap();
    let mut input = child.stdin.take().unwrap();
    let mut output = child.stdout.take().unwrap();
    let mut receive = |child: &mut std::process::Child| match read_worker_message(&mut output) {
        Ok(message) => message,
        Err(error) => {
            let mut stderr = String::new();
            let _ = child.stderr.take().unwrap().read_to_string(&mut stderr);
            panic!(
                "{error}; the worker ended with {}: {stderr}",
                child.wait().unwrap()
            );
        }
    };
    let hello = ParentMessage::Hello {
        protocol_version: PROTOCOL_VERSION,
    };
    write_parent_message(&mut input, &hello).unwrap();
    let WorkerMessage::Welcome(welcome) = receive(&mut child) else {
        panic!("the worker didn't answer the handshake");
    };
    let request = ActivationRequest {
        activation_id: 1,
        profile: Profile::Flow,
        tools: vec![],
        prelude_hash: welcome.prelude_hash,
        // Small values extend the heap, large ones get a mapping of their own.
        script: "const kept = []; for (let i = 0; i < 4096; i++) kept.push(String(1000 + i).repeat(512));
            for (let i = 0; i < 2; i++) kept.push(new Uint8Array(4 * 1024 * 1024).fill(i));
            return kept.length;"
            .into(),
        trigger: JsonText::null(),
        self_input: JsonText::null(),
        params_input: JsonText::null(),
        budgets: Budgets {
            memory_bytes: 64 * 1024 * 1024,
            ..Budgets::default()
        },
        prefix: vec![],
    };
    write_parent_message(&mut input, &ParentMessage::Activate(Box::new(request))).unwrap();
    let WorkerMessage::Finished { result, .. } = receive(&mut child) else {
        panic!("the script made no host call, so only its result can follow");
    };
    write_parent_message(&mut input, &ParentMessage::Shutdown).unwrap();
    drop(input);
    assert!(child.wait().unwrap().success());
    result
}

#[test]
fn a_growing_heap_that_asks_for_huge_pages_does_not_end_the_worker() {
    let mode = std::fs::read_to_string("/sys/kernel/mm/transparent_hugepage/enabled")
        .unwrap_or_else(|error| format!("unreadable: {error}"));
    eprintln!("huge pages: {}", mode.trim());
    if std::env::var("BASAL_REQUIRE_HUGE_PAGE_ADVICE").as_deref() == Ok("1") {
        assert!(
            mode.contains("[madvise]"),
            "the allocator asks for huge pages only in madvise mode"
        );
    }
    for tunables in [None, Some("glibc.malloc.hugetlb=1")] {
        assert_eq!(
            grow_the_heap(tunables),
            ActivationResult::Completed {
                value: JsonText::new("4098").unwrap()
            },
            "{tunables:?}"
        );
    }
}
