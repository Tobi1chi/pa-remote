use std::env;
fn main() -> anyhow::Result<()> {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?;
    let result = runtime.block_on(pa_iroh::run(
        tokio::io::stdin(),
        tokio::io::stdout(),
        !env::args().any(|a| a == "--dial"),
        env::args().any(|a| a == "--relay-only"),
    ));
    runtime.shutdown_background();
    result
}
