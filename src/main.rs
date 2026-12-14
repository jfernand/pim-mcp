mod describe;
mod server;

use std::sync::Arc;

use std::time::Duration;

use email_engine::background::{self, BackgroundOptions};
use email_engine::cache::queue::Queue;
use email_engine::cache::stores::{self, Opened};
use email_engine::cache::worker::WorkerConfig;
use email_engine::cached::CacheHandle;
use email_engine::config::{CacheConfig, Config};
use email_engine::{Engine, tls};
use rmcp::ServiceExt;
use tracing_subscriber::EnvFilter;

const USAGE: &str = "usage: email-mcp               serve MCP over stdio
       email-mcp --describe    print the server instructions and every tool, for review
       email-mcp --describe --json   the same, as JSON";

fn main() -> anyhow::Result<()> {
    // Every thread that polls engine futures, the main one included, gets a large stack: a
    // hostile message's deeply nested BODYSTRUCTURE would otherwise overflow it (see
    // email_engine::RECOMMENDED_STACK_SIZE).
    std::thread::Builder::new()
        .name("email-mcp".into())
        .stack_size(email_engine::RECOMMENDED_STACK_SIZE)
        .spawn(|| {
            tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .thread_stack_size(email_engine::RECOMMENDED_STACK_SIZE)
                .build()?
                .block_on(run())
        })?
        .join()
        .map_err(|_| anyhow::anyhow!("the main thread panicked"))?
}

async fn run() -> anyhow::Result<()> {
    let args: Vec<String> = std::env::args()
        .skip(1)
        .collect();
    let args: Vec<&str> = args
        .iter()
        .map(String::as_str)
        .collect();
    match args.as_slice() {
        [] => {}
        ["--describe"] | ["--describe", "--json"] | ["--json", "--describe"] => {
            // No config or network needed: the tool list is static.
            let server = server::EmailServer::new(Arc::new(Engine::default()));
            if args.contains(&"--json") {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&describe::json(&server))?
                );
            } else {
                print!("{}", describe::text(&server));
            }
            return Ok(());
        }
        ["-h"] | ["--help"] => {
            println!("{USAGE}");
            return Ok(());
        }
        _ => {
            eprintln!("{USAGE}");
            std::process::exit(2);
        }
    }

    // stdout carries the MCP protocol, so logs must go to stderr.
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_ansi(false)
        .with_env_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| "warn".into()))
        .init();
    tls::init();

    let (engine, background) = start_engine()?;
    let service = server::EmailServer::new(engine)
        .serve(rmcp::transport::stdio_pipes())
        .await?;
    let waited = service
        .waiting()
        .await;
    // stdin closed (or the service failed): stop the worker and background tasks and flush
    // the cache before exiting.
    if let Some(b) = background {
        b.shutdown()
            .await;
    }
    waited?;
    Ok(())
}

/// What runs alongside the server when the cache is on, stopped at shutdown.
struct Running {
    background: background::Background,
    worker: tokio::task::JoinHandle<()>,
}

impl Running {
    async fn shutdown(self) {
        self.background
            .shutdown([self.worker])
            .await;
    }
}

/// Load the configuration and, unless the cache is disabled or held by another process, open
/// the cache and queue, replay pending commands, and start the worker and background sync.
/// Problems with the cache or queue never stop the server: it runs uncached, as it did before
/// the cache existed, and says why in the log.
fn start_engine() -> anyhow::Result<(Arc<Engine>, Option<Running>)> {
    let config = Config::load()?;
    let cache_config = config
        .cache
        .clone();
    let stores = match stores::open_stores(&cache_config) {
        Opened::Stores(stores) => stores,
        Opened::Uncached(why) => {
            if cache_config.enabled {
                tracing::warn!("{why}");
            } else {
                tracing::info!("{why}");
            }
            return Ok((Arc::new(Engine::with_config(config)), None));
        }
        Opened::Unusable(why) => {
            tracing::error!("{why}");
            return Ok((Arc::new(Engine::with_config(config)), None));
        }
    };
    for note in &stores.notes {
        tracing::warn!("{note}");
    }
    match start_cached(config.clone(), &cache_config, stores) {
        Ok((engine, running)) => Ok((engine, Some(running))),
        Err(e) => {
            tracing::error!(
                "could not start the local cache and command queue ({e:#}); running without \
                 them. Pending changes stay in the queue for the next start"
            );
            Ok((Arc::new(Engine::with_config(config)), None))
        }
    }
}

/// An engine over the opened stores, with its worker and background tasks running. On error
/// nothing is left running and the stores are released.
fn start_cached(
    config: Config,
    cache_config: &CacheConfig,
    stores: stores::Stores,
) -> anyhow::Result<(Arc<Engine>, Running)> {
    let queue = Arc::new(Queue::open(
        stores
            .queue
            .clone(),
    )?);
    let mut handle = CacheHandle::new(
        stores
            .cache
            .clone(),
        queue,
    );
    handle.freshness = Duration::from_secs(cache_config.freshness_secs);
    let engine = Arc::new(Engine::with_config(config).with_cache(handle));
    let worker = engine.start_worker(WorkerConfig::default())?;
    let background = background::spawn_background(
        &engine,
        stores.cache,
        stores.queue,
        BackgroundOptions::default(),
    );
    Ok((engine, Running { background, worker }))
}
