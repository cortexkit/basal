use std::{env, path::Path};

mod generate;

fn main() -> generate::Result<()> {
    let mut args = env::args_os().skip(1);
    let out = args.next().ok_or("expected an output directory")?;
    if out.is_empty() || args.next().is_some() {
        return Err("expected one output directory".into());
    }
    let root = generate::root();
    generate::generate(&root, &generate::revision(&root)?, Path::new(&out))
}
