mod agent;
mod breaker;
mod config;
mod fleet;
mod printer;

use agent::{run_agent, AgentIdentity, PrinterSpec};
use anyhow::Result;
use config::RuntimeMode;
use printer::{ShopFloor, SyntheticPrinter};
use tonic::transport::Channel;

pub mod print {
    pub mod v1 {
        tonic::include_proto!("print.v1");
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::from_default_env()
                .add_directive("edge_agent=info".parse()?),
        )
        .init();

    match RuntimeMode::from_env()? {
        RuntimeMode::Fleet(cfg) => fleet::run_fleet(cfg).await,
        RuntimeMode::Single(cfg) => {
            let channel = Channel::from_shared(cfg.shared.grpc_endpoint.clone())?
                .connect()
                .await?;
            let shop = ShopFloor::new(if cfg.inject_fault { 0.2 } else { 0.03 });
            let backend = SyntheticPrinter::new(cfg.shared.print_delay, shop.clone());
            let ai = edge_ai::Node::new();
            let identity = AgentIdentity {
                node_id: cfg.node_id,
                location_id: cfg.location_id,
                printers: vec![PrinterSpec {
                    id: cfg.printer_id,
                    name: cfg.printer_name,
                    model: cfg.printer_model,
                    queue_name: cfg.queue_name,
                    capabilities: vec![
                        "Color".into(),
                        "Duplex".into(),
                        "A4".into(),
                        "A3".into(),
                        "Staple".into(),
                        "Secure Release".into(),
                    ],
                    inject_fault: cfg.inject_fault,
                }],
            };
            run_agent(channel, cfg.shared, identity, backend, shop, ai).await
        }
    }
}
