use hl_wallet_tracker::bot::TrackerBot;
use hl_wallet_tracker::config::Config;
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() {
    let cfg = match Config::load() {
        Ok(c) => c,
        Err(msg) => {
            eprintln!("{msg}");
            std::process::exit(1);
        }
    };

    let filter = EnvFilter::try_new(&cfg.log_level).unwrap_or_else(|_| EnvFilter::new("info"));
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_target(true)
        .init();

    let bot = match TrackerBot::new(cfg) {
        Ok(b) => b,
        Err(msg) => {
            eprintln!("{msg}");
            std::process::exit(1);
        }
    };
    bot.run().await;
}
