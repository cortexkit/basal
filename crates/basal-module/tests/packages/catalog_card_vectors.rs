use sha2::{Digest, Sha256};
use std::{fs, path::Path};

#[test]
fn historical_catalog_card_vectors_match_sha256sums() {
    for (bytes, hash) in [
        (
            include_bytes!("../vectors/ck-catalog-v1/card-proof.json").as_slice(),
            "9bbecce313cdf4e41019061b15d74e066d52386c7660d1a146558aa35cef6ab1",
        ),
        (
            include_bytes!("../vectors/catalog-card-status-v1/records.json").as_slice(),
            "63bf3a0e545a4a0f2bfd01acf77e83f36997a338f54767c3e2ce9816db336419",
        ),
    ] {
        assert_eq!(
            format!("{:x}", Sha256::digest(bytes)),
            hash,
            "pinned peer fixture changed"
        );
    }
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/catalog-card-v1");
    let sums = fs::read_to_string(dir.join("SHA256SUMS")).unwrap();
    let mut expected = vec!["README.md", "SHA256SUMS"];
    for (hash, name) in sums.lines().map(|line| line.split_once("  ").unwrap()) {
        let actual = Sha256::digest(fs::read(dir.join(name)).unwrap());
        assert_eq!(format!("{actual:x}"), hash, "historical vector: {name}");
        expected.push(name);
    }
    expected.sort_unstable();

    let mut names: Vec<_> = fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort_unstable();
    assert_eq!(
        names, expected,
        "every historical vector must have a checksum"
    );
}
