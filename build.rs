fn main() {
    println!("cargo:rerun-if-changed=ui/app.ui.slint");
    println!("cargo:rerun-if-changed=ui/assets/app-icon.svg");

    // Fluent style adapts to system dark/light theme
    let config = slint_build::CompilerConfiguration::new().with_style("fluent".into());

    slint_build::compile_with_config("ui/app.ui.slint", config)
        .expect("Error compiling Slint UI file");
}
