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

fn main() -> io::Result<()> {
    let out = PathBuf::from(env::var_os("OUT_DIR").expect("cargo OUT_DIR"));
    let mut assets = String::from("&[\n");
    for (route, file, mime) in [
        ("/", "index.html", "text/html"),
        ("/docs", "docs.html", "text/html"),
        ("/assets/app.css", "app.css", "text/css"),
        ("/assets/app.js", "app.js", "application/javascript"),
    ] {
        println!("cargo:rerun-if-changed=src/ui/{file}");
        let raw = fs::read(format!("src/ui/{file}"))?;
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
