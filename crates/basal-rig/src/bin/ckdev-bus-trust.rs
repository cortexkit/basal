//! Offline NATS trust ceremony for the isolated ckdev-flows rig, never production.
//!
//! The operator root exists only in this process. It signs the two payloads produced by
//! the pinned ck-bus's install-plan and is dropped before install-apply returns. The
//! long-lived signer, system-account and box-account keys stay in the rig's file-keyed
//! vault; no production credential, keychain or account is consulted.

use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    process::Command,
};

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use ed25519_dalek::{Signer as _, SigningKey};
use rand_core::OsRng;
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};

const USAGE: &str = "usage: ckdev-bus-trust --bus <ckdev-bus> --nats-dir <dir> --signer-pub <64 hex> --sysaccount-pub <64 hex> --port <port> --monitor-port <port>";

struct Args {
    bus: PathBuf,
    nats_dir: PathBuf,
    signer_pub: String,
    sysaccount_pub: String,
    port: String,
    monitor_port: String,
}

fn arguments() -> Result<Args, String> {
    let mut values = BTreeMap::new();
    let mut args = std::env::args().skip(1);
    while let Some(flag) = args.next() {
        let value = args.next().ok_or_else(|| format!("{flag} needs a value"))?;
        if !matches!(
            flag.as_str(),
            "--bus"
                | "--nats-dir"
                | "--signer-pub"
                | "--sysaccount-pub"
                | "--port"
                | "--monitor-port"
        ) {
            return Err(format!("unknown argument {flag}; {USAGE}"));
        }
        if values.insert(flag.clone(), value).is_some() {
            return Err(format!("{flag} given twice"));
        }
    }
    let mut take = |name: &str| {
        values
            .remove(name)
            .ok_or_else(|| format!("missing {name}; {USAGE}"))
    };
    let args = Args {
        bus: PathBuf::from(take("--bus")?),
        nats_dir: PathBuf::from(take("--nats-dir")?),
        signer_pub: take("--signer-pub")?,
        sysaccount_pub: take("--sysaccount-pub")?,
        port: take("--port")?,
        monitor_port: take("--monitor-port")?,
    };
    if !values.is_empty() {
        return Err(USAGE.into());
    }
    Ok(args)
}

fn bus_command(bus: &Path, args: &[String]) -> Result<Value, String> {
    let output = Command::new(bus)
        .args(args)
        .output()
        .map_err(|error| format!("could not run {}: {error}", bus.display()))?;
    if !output.status.success() {
        let detail = String::from_utf8_lossy(&output.stderr);
        return Err(format!(
            "{} {} failed: {}",
            bus.display(),
            args.first().map(String::as_str).unwrap_or(""),
            detail.trim()
        ));
    }
    serde_json::from_slice(&output.stdout)
        .map_err(|error| format!("{} returned invalid JSON: {error}", bus.display()))
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn public_half(value: &str) -> Result<(), String> {
    if value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        Ok(())
    } else {
        Err("vault public keys must be 64 lowercase hex characters".into())
    }
}

fn signed_payload_args(
    root: &SigningKey,
    nats_dir: &Path,
    plan: &Value,
) -> Result<Vec<String>, String> {
    if plan["status"] != "ceremony needed" {
        return Err("a fresh operator root must produce a new ceremony".into());
    }
    let payloads = plan["payloads"]
        .as_array()
        .ok_or("install-plan has no payload list")?;
    if payloads.len() != 2 {
        return Err(
            "install-plan must name exactly the operator and system-account payloads".into(),
        );
    }
    let mut args = Vec::new();
    for (kind, file, input_flag, signature_flag) in [
        (
            "operator",
            "operator.input",
            "--operator-input",
            "--operator-sig",
        ),
        (
            "system_account",
            "system_account.input",
            "--sysaccount-input",
            "--sysaccount-sig",
        ),
    ] {
        let matching: Vec<_> = payloads
            .iter()
            .filter(|payload| payload["payload"] == kind)
            .collect();
        let [payload] = matching.as_slice() else {
            return Err(format!("install-plan must name {kind} exactly once"));
        };
        let path = nats_dir.join("ceremony").join(file);
        if payload["path"].as_str() != path.to_str() {
            return Err(format!("install-plan named an unexpected path for {kind}"));
        }
        let input =
            std::fs::read(&path).map_err(|error| format!("read {}: {error}", path.display()))?;
        if payload["sha256"].as_str() != Some(hex(&Sha256::digest(&input)).as_str()) {
            return Err(format!("install-plan's digest does not match {kind}"));
        }
        let signature = URL_SAFE_NO_PAD.encode(root.sign(&input).to_bytes());
        args.extend([
            input_flag.into(),
            path.to_string_lossy().into_owned(),
            signature_flag.into(),
            signature,
        ]);
    }
    Ok(args)
}

fn verify_env(env: &Value, nats_dir: &Path, port: &str, plan: &Value) -> Result<(), String> {
    let expected = json!({
        "CKBUS_NATS_URL": format!("nats://127.0.0.1:{port}"),
        "CKBUS_OPERATOR_JWT": nats_dir.join("operator.jwt").to_string_lossy(),
        "CKBUS_SYSTEM_ACCOUNT": plan["system_account"].as_str().ok_or("install-plan omitted the system account")?,
    });
    if env != &expected {
        return Err("install-apply returned unexpected bus environment values".into());
    }
    Ok(())
}

fn run(args: Args) -> Result<Value, String> {
    if !args.bus.is_absolute() || !args.nats_dir.is_absolute() {
        return Err("the bus binary and NATS directory must be absolute paths".into());
    }
    public_half(&args.signer_pub)?;
    public_half(&args.sysaccount_pub)?;
    for port in [&args.port, &args.monitor_port] {
        if port.parse::<u16>().ok().filter(|port| *port != 0).is_none() {
            return Err(format!("invalid loopback port {port}"));
        }
    }
    let root = SigningKey::generate(&mut OsRng);
    let root_pub = hex(&root.verifying_key().to_bytes());
    let plan = bus_command(
        &args.bus,
        &[
            "install-plan".into(),
            "--nats-dir".into(),
            args.nats_dir.to_string_lossy().into_owned(),
            "--root-pub".into(),
            root_pub.clone(),
            "--signer-pub".into(),
            args.signer_pub,
            "--sysaccount-pub".into(),
            args.sysaccount_pub,
        ],
    )?;
    let mut apply = vec![
        "install-apply".into(),
        "--nats-dir".into(),
        args.nats_dir.to_string_lossy().into_owned(),
        "--root-pub".into(),
        root_pub,
        "--port".into(),
        args.port.clone(),
        "--monitor-port".into(),
        args.monitor_port,
    ];
    apply.extend(signed_payload_args(&root, &args.nats_dir, &plan)?);
    drop(root);
    let applied = bus_command(&args.bus, &apply)?;
    if applied["status"] != "applied" {
        return Err("install-apply did not apply the rig's trust".into());
    }
    let env = applied["env"].clone();
    verify_env(&env, &args.nats_dir, &args.port, &plan)?;
    Ok(env)
}

fn main() {
    let result = arguments().and_then(run);
    match result {
        Ok(env) => println!(
            "{}",
            serde_json::to_string(&env).expect("bus environment is JSON")
        ),
        Err(error) => {
            eprintln!("ckdev-bus-trust: {error}");
            std::process::exit(1);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn public_halves_are_strict_lowercase_hex() {
        public_half(&"ab".repeat(32)).unwrap();
        for invalid in ["", &"AB".repeat(32), &"g0".repeat(32), &"a".repeat(63)] {
            assert!(public_half(invalid).is_err());
        }
    }

    #[test]
    fn environment_must_name_the_rig_loopback_and_planned_account() {
        let dir = Path::new("/rig/data/cortexkit/nats-server");
        let plan = json!({"system_account": "A-rig"});
        let env = json!({
            "CKBUS_NATS_URL": "nats://127.0.0.1:8792",
            "CKBUS_OPERATOR_JWT": dir.join("operator.jwt").to_string_lossy(),
            "CKBUS_SYSTEM_ACCOUNT": "A-rig",
        });
        verify_env(&env, dir, "8792", &plan).unwrap();
        let mut wrong = env.clone();
        wrong["CKBUS_NATS_URL"] = json!("nats://0.0.0.0:8792");
        assert!(verify_env(&wrong, dir, "8792", &plan).is_err());
    }
}
