extern crate cc;
fn main() {
    println!("cargo:rerun-if-changed=src/c/relay.c");
    println!("cargo:rerun-if-changed=src/c/absdUser.c");
    println!("cargo:rerun-if-env-changed=THEOS");

    // Link stubs (stubs/*.tbd) for the private libraries we call into, so the build doesn't
    // depend on whether the SDK ships them: MobileGestalt and IOKit's power management.
    let stubs = std::path::Path::new(&std::env::var("CARGO_MANIFEST_DIR").unwrap_or_default())
        .join("stubs");
    println!("cargo:rustc-link-search=native={}", stubs.display());
    println!("cargo:rustc-link-lib=dylib=MobileGestalt");
    println!("cargo:rustc-link-lib=dylib=IOKitPM");
    println!("cargo:rustc-link-lib=framework=CoreFoundation");

    let mut build = cc::Build::new();
    // With Theos on Linux, use its archiver; on macOS the Xcode toolchain is found by itself.
    if let Ok(theos) = std::env::var("THEOS") {
        build.archiver(format!("{theos}/toolchain/linux/iphone/bin/ar"));
    }
    build
        .file("src/c/relay.c")
        .file("src/c/absdUser.c")
        .compile("relay");
}
