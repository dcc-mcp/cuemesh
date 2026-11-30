fn main() {
    println!("cargo:rerun-if-changed=branding/app.rc");
    println!("cargo:rerun-if-changed=branding/icon.ico");
    embed_resource::compile_for("branding/app.rc", ["cuemesh"], embed_resource::NONE)
        .manifest_required()
        .expect("embed the CueMesh Windows application icon");
}
