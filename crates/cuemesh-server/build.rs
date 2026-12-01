use std::{env, fs, io, path::Path};

fn main() -> io::Result<()> {
    if env::var_os("CARGO_FEATURE_WEB_CHAT").is_none() {
        return Ok(());
    }
    let root = Path::new("../../web/chat/dist");
    println!("cargo:rerun-if-changed={}", root.display());
    if !root.join("index.html").is_file() || !root.join("assets").is_dir() {
        panic!("Build the Web Chat bundle first (vx just install-web build-web)");
    }
    let mut entries = String::new();
    collect(root, root, &mut entries)?;
    let output =
        Path::new(&env::var_os("OUT_DIR").expect("Cargo build output")).join("web_chat.rs");
    fs::write(
        output,
        format!("static WEB_CHAT: &[(&str, &[u8])] = &[\n{entries}];\n"),
    )
}

fn collect(root: &Path, dir: &Path, entries: &mut String) -> io::Result<()> {
    let mut files = fs::read_dir(dir)?.collect::<Result<Vec<_>, _>>()?;
    files.sort_by_key(|entry| entry.file_name());
    for entry in files {
        let path = entry.path();
        let kind = entry.file_type()?;
        if kind.is_dir() {
            collect(root, &path, entries)?;
        } else if kind.is_file() {
            let key = path
                .strip_prefix(root)
                .expect("entry within bundle")
                .to_str()
                .expect("UTF-8 bundle path")
                .replace('\\', "/");
            let source = path.canonicalize()?;
            entries.push_str(&format!("    ({key:?}, include_bytes!({source:?})),\n"));
        } else {
            panic!("Unexpected Web Chat entry {path:?}");
        }
    }
    Ok(())
}
