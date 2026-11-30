fn main() {
    #[cfg(windows)]
    {
        let mut res = winres::WindowsResource::new();
        res.set_icon("Assets\\app_icon_v2.ico");
        if let Err(err) = res.compile() {
            eprintln!("Failed to compile Windows icon resource: {err}");
            std::process::exit(1);
        }
    }
}
