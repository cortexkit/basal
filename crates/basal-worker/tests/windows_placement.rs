#![cfg(windows)]

use basal_launch::{LaunchOptions, create_or_open_profile, grant_test_binary_directory, launch};
use basal_proto::{FLOW_JOB_COMMIT_BYTES, PROTOCOL_VERSION, ParentMessage, WorkerMessage};
use std::io::{Read, Write};
use std::path::PathBuf;
use std::process::Command;

#[test]
fn compare_released_worker() {
    let root = PathBuf::from(std::env::var_os("TRIAL_ROOT").unwrap());
    let package = create_or_open_profile().unwrap();
    let hello = basal_proto::encode_parent_frame(&ParentMessage::Hello {
        protocol_version: PROTOCOL_VERSION,
    })
    .unwrap();
    let mut successes = Vec::new();
    let modes = ["private", "image-read", "image-rx", "package", "private-again"];
    for mode in modes {
        let dir = root.join(mode);
        assert!(dir.is_dir());
        let image = dir.join("ckdev-basal-worker.exe");
        std::fs::copy(root.join("ck-basal-worker.exe"), &image).unwrap();
        if mode == "package" {
            grant_test_binary_directory(&image, &package).unwrap();
        } else if mode.starts_with("image-") {
            let rights = if mode == "image-read" { "R" } else { "RX" };
            assert!(Command::new("icacls")
                .arg(&image)
                .arg("/grant")
                .arg(format!("*{}:({rights})", package.as_str()))
                .status()
                .unwrap()
                .success());
        }
        for path in [&dir, &image] {
            assert!(Command::new("icacls").arg(path).status().unwrap().success());
        }
        let mut child = match launch(&LaunchOptions::new(&image, FLOW_JOB_COMMIT_BYTES)) {
            Ok(child) => child,
            Err(error) => {
                println!("{mode} launch error: {error}");
                continue;
            }
        };
        let sent = child.stdin.take().unwrap().write_all(&hello);
        let reply = basal_proto::read_worker_message(&mut child.stdout.take().unwrap());
        let code = child.wait().unwrap();
        let mut stderr = String::new();
        child.stderr.take().unwrap().read_to_string(&mut stderr).unwrap();
        println!("{mode}: sent={sent:?} reply={reply:?} exit=0x{code:08X} stderr={stderr}");
        if matches!(reply, Ok(WorkerMessage::Welcome(_))) && code == 0 {
            successes.push(mode);
        }
    }
    println!("Successful placements: {successes:?}");
    assert_eq!(successes, modes);
}
