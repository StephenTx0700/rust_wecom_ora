use std::env;
use std::process::Command;

fn git(args: &[&str]) -> Option<String> {
    Command::new("git").env("GIT_OPTIONAL_LOCKS", "0").args(args).output().ok()
        .filter(|o| o.status.success())
        .and_then(|o| String::from_utf8(o.stdout).ok())
        .map(|s| s.trim().to_string())
}

fn main() {
    // Works with ordinary checkouts and linked Git worktrees.
    for name in ["HEAD", "index", "packed-refs"] {
        if let Some(path) = git(&["rev-parse", "--git-path", name]) {
            println!("cargo:rerun-if-changed={path}");
        }
    }
    if let Some(reference) = git(&["symbolic-ref", "-q", "HEAD"]) {
        if let Some(path) = git(&["rev-parse", "--git-path", &reference]) {
            println!("cargo:rerun-if-changed={path}");
        }
    }
    for path in ["build.rs", "Cargo.toml", "Cargo.lock", "src", "tests", "orca-plugin", ".github", "skills", "docs", "README.md", "LICENSE"] {
        println!("cargo:rerun-if-changed={path}");
    }
    println!("cargo:rerun-if-env-changed=WECOMORCA_BUILD_CHANNEL");
    let full = git(&["rev-parse", "HEAD"])
        .filter(|s| s.len() == 40 && s.bytes().all(|b| b.is_ascii_hexdigit()))
        .unwrap_or_else(|| "unknown".into());
    let short = if full == "unknown" { "unknown".into() } else {
        git(&["rev-parse", "--short", "HEAD"]).unwrap_or_else(|| full[..7].into())
    };
    let state = match git(&["status", "--porcelain"]) {
        Some(s) if s.is_empty() => "clean",
        Some(_) => "dirty",
        None => "unknown",
    };
    let channel = env::var("WECOMORCA_BUILD_CHANNEL").unwrap_or_else(|_| "local".into());
    assert!(matches!(channel.as_str(), "local" | "preview" | "release"),
            "WECOMORCA_BUILD_CHANNEL must be local, preview or release");
    let target = env::var("TARGET").expect("Cargo TARGET");
    let profile = env::var("PROFILE").expect("Cargo PROFILE");
    println!("cargo:rustc-env=BUILD_GIT_SHA={short}");
    println!("cargo:rustc-env=BUILD_GIT_SHA_FULL={full}");
    println!("cargo:rustc-env=BUILD_SOURCE_STATE={state}");
    println!("cargo:rustc-env=BUILD_CHANNEL={channel}");
    println!("cargo:rustc-env=BUILD_TARGET={target}");
    println!("cargo:rustc-env=BUILD_PROFILE={profile}");
}
