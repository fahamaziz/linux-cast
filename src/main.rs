use tracing_subscriber::EnvFilter;

use linux_cast::app::LinuxCastApp;

fn init_logging() {
    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("linux_cast=info,warn"));

    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_target(true)
        .compact()
        .init();
}

fn main() -> gtk4::glib::ExitCode {
    init_logging();

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .thread_name("linux-cast-tokio")
        .build()
        .expect("failed to initialize Tokio async runtime");

    let app = LinuxCastApp::new(runtime);
    app.run()
}
