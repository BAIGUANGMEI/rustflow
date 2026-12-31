//! Compress only the checked-in, public UI files. Cargo builds need no JS toolchain.
use std::env;
use std::fmt::Write as _;
use std::fs;
use std::io::{self, Write};
use std::path::PathBuf;

use flate2::Compression;
use flate2::write::GzEncoder;
use ring::digest::{SHA256, digest};

fn etag(bytes: &[u8]) -> String {
    let mut tag = String::from("\"");
    for byte in digest(&SHA256, bytes).as_ref() {
        write!(tag, "{byte:02x}").unwrap();
    }
    tag.push('"');
    tag
}

// Only accept the output pattern configured in web/vite.config.ts.
fn is_chunk(file: &str) -> bool {
    let Some(stem) = file
        .strip_prefix("chunk-")
        .and_then(|s| s.strip_suffix(".js"))
    else {
        return false;
    };
    stem.len() > 13
        && stem.as_bytes()[stem.len() - 13] == b'-'
        && stem
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

fn main() -> io::Result<()> {
    let out = PathBuf::from(env::var_os("OUT_DIR").expect("cargo OUT_DIR"));
    let mut assets = String::from("&[\n");
    println!("cargo:rerun-if-changed=src/ui/chunks.txt");
    let chunks = fs::read_to_string("src/ui/chunks.txt")?;
    let mut entries = vec![
        (String::from("/"), "index.html", "text/html"),
        (String::from("/docs"), "docs.html", "text/html"),
        (String::from("/assets/app.css"), "app.css", "text/css"),
        (
            String::from("/assets/app.js"),
            "app.js",
            "application/javascript",
        ),
    ];
    for file in chunks.lines() {
        assert!(is_chunk(file), "invalid embedded chunk: {file}");
        entries.push((format!("/assets/{file}"), file, "application/javascript"));
    }
    for (route, file, mime) in entries {
        println!("cargo:rerun-if-changed=src/ui/{file}");
        let source = format!("src/ui/{file}");
        assert!(
            fs::symlink_metadata(&source)?.is_file(),
            "not a file: {source}"
        );
        let raw = fs::read(&source)?;
        assert!(!raw.is_empty(), "empty embedded file: {file}");
        let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
        encoder.write_all(&raw)?;
        let gzip = encoder.finish()?;
        fs::write(out.join(format!("{file}.gz")), &gzip)?;

        writeln!(
            assets,
            r#"Asset {{
                route: {route:?},
                content_type: "{mime}; charset=utf-8",
                identity: Representation {{
                    bytes: include_bytes!(concat!(env!("CARGO_MANIFEST_DIR"), "/src/ui/{file}")),
                    etag: {:?},
                }},
                gzip: Representation {{
                    bytes: include_bytes!(concat!(env!("OUT_DIR"), "/{file}.gz")),
                    etag: {:?},
                }},
            }},"#,
            etag(&raw),
            etag(&gzip),
        )
        .unwrap();
    }
    assets.push(']');
    fs::write(out.join("assets.rs"), assets)
}
