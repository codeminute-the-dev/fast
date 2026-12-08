//! Windows builds get the app icon and version details baked into the .exe.

use std::path::PathBuf;
use std::process::Command;

fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rerun-if-changed=data/windows/fast.ico");
    if std::env::var("CARGO_CFG_TARGET_OS").as_deref() != Ok("windows") {
        return;
    }
    let out = PathBuf::from(std::env::var("OUT_DIR").unwrap());
    let dir = PathBuf::from(std::env::var("CARGO_MANIFEST_DIR").unwrap());
    let icon = dir.join("data/windows/fast.ico").display().to_string().replace('\\', "/");
    let version = std::env::var("CARGO_PKG_VERSION").unwrap();
    let mut nums: Vec<&str> = version.split(['.', '-']).take(3).collect();
    nums.resize(4, "0");
    let rc = format!(
        "1 ICON \"{icon}\"\n\
         1 VERSIONINFO\nFILEVERSION {n}\nPRODUCTVERSION {n}\nBEGIN\n\
         BLOCK \"StringFileInfo\"\nBEGIN\nBLOCK \"040904B0\"\nBEGIN\n\
         VALUE \"FileDescription\", \"fasT BitTorrent client\"\n\
         VALUE \"ProductName\", \"fasT\"\n\
         VALUE \"FileVersion\", \"{version}\"\n\
         VALUE \"ProductVersion\", \"{version}\"\n\
         VALUE \"InternalName\", \"fasT\"\n\
         VALUE \"CompanyName\", \"codeminute\"\n\
         VALUE \"LegalCopyright\", \"Copyright (C) 2026 codeminute\"\n\
         END\nEND\n\
         BLOCK \"VarFileInfo\"\nBEGIN\nVALUE \"Translation\", 0x409, 1200\nEND\nEND\n",
        n = nums.join(",")
    );
    let rc_path = out.join("fast.rc");
    std::fs::write(&rc_path, rc).unwrap();
    let obj = out.join("fast-res.o");
    let windres = std::env::var("WINDRES").unwrap_or_else(|_| "x86_64-w64-mingw32-windres".into());
    match Command::new(&windres).arg(&rc_path).args(["-O", "coff", "-o"]).arg(&obj).status() {
        Ok(s) if s.success() => println!("cargo:rustc-link-arg-bins={}", obj.display()),
        _ => println!("cargo:warning=no {windres}: the .exe gets no icon"),
    }
}
