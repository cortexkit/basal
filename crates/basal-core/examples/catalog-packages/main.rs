use std::{env, path::Path};

mod generate;

fn main() -> generate::Result<()> {
    const USAGE: &str = "expected <out-dir> [--package-version <flow-name>=<major.minor.patch>]";
    let mut args = env::args_os().skip(1);
    let out = args.next().ok_or(USAGE)?;
    if out.is_empty() {
        return Err(USAGE.into());
    }
    let raw_override = match args.next() {
        None => None,
        Some(flag) if flag == "--package-version" => Some(
            args.next()
                .and_then(|v| v.into_string().ok())
                .ok_or(USAGE)?,
        ),
        Some(_) => return Err(USAGE.into()),
    };
    if args.next().is_some() {
        return Err(USAGE.into());
    }
    let version = raw_override
        .as_deref()
        .map(generate::VersionOverride::parse)
        .transpose()?;
    let root = generate::root();
    generate::generate(&root, &generate::revision(&root)?, Path::new(&out), version)
}
