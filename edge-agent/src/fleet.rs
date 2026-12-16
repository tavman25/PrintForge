use crate::agent::{run_agent, AgentIdentity, PrinterSpec};
use crate::config::FleetConfig;
use crate::printer::{ShopFloor, SyntheticPrinter};
use anyhow::{Context, Result};
use serde::Deserialize;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Semaphore;
use tokio::time::sleep;
use tonic::transport::Channel;

#[derive(Debug, Deserialize)]
struct SimPage {
    items: Vec<SimNode>,
    #[serde(rename = "nextAfter")]
    next_after: Option<String>,
}

#[derive(Debug, Deserialize)]
struct SimNode {
    #[serde(rename = "nodeId")]
    node_id: String,
    #[serde(rename = "locationId")]
    location_id: String,
    printers: Vec<SimPrinter>,
}

#[derive(Debug, Deserialize)]
struct SimPrinter {
    id: String,
    name: String,
    model: String,
    #[serde(rename = "queueName")]
    queue_name: Option<String>,
    capabilities: Option<Vec<String>>,
}

pub async fn run_fleet(cfg: FleetConfig) -> Result<()> {
    wait_for_orchestrator(&cfg).await?;
    let nodes = fetch_nodes(&cfg).await?;
    if nodes.is_empty() {
        anyhow::bail!("fleet simulator found no seeded nodes");
    }
    tracing::info!(count = nodes.len(), "starting synthetic edges");

    let channels = connect_pool(&cfg).await?;
    let shop = ShopFloor::new(cfg.fault_rate.max(0.02));
    let backend = SyntheticPrinter::new(cfg.shared.print_delay, shop.clone());
    let sem = Arc::new(Semaphore::new(cfg.connect_concurrency));

    for (idx, node) in nodes.into_iter().enumerate() {
        let permit = sem
            .clone()
            .acquire_owned()
            .await
            .context("connect semaphore")?;
        let channel = channels[idx % channels.len()].clone();
        let shared = cfg.shared.clone();
        let identity = identity_from_node(node, cfg.fault_rate);
        let printer = backend.clone();
        let shop = shop.clone();
        let ai = edge_ai::Node::new();
        tokio::spawn(async move {
            drop(permit);
            loop {
                match run_agent(
                    channel.clone(),
                    shared.clone(),
                    identity.clone(),
                    printer.clone(),
                    shop.clone(),
                    ai.clone(),
                )
                .await
                {
                    Ok(()) => tracing::info!(node_id = %identity.node_id, "synthetic edge stream closed; reconnecting"),
                    Err(err) => tracing::warn!(node_id = %identity.node_id, error = %err, "synthetic edge exited; reconnecting"),
                }
                sleep(Duration::from_secs(2)).await;
            }
        });
        if !cfg.ramp_gap.is_zero() {
            sleep(cfg.ramp_gap).await;
        }
    }

    tracing::info!("all synthetic edges launched");
    tokio::signal::ctrl_c().await.context("wait for shutdown")?;
    Ok(())
}

async fn wait_for_orchestrator(cfg: &FleetConfig) -> Result<()> {
    let client = reqwest::Client::new();
    let health = format!("{}/healthz", cfg.shared.http_base.trim_end_matches('/'));
    for attempt in 1..=180 {
        match client.get(&health).send().await {
            Ok(response) if response.status().is_success() => return Ok(()),
            Ok(response) => tracing::info!(attempt, status = %response.status(), "orchestrator not ready"),
            Err(err) => tracing::info!(attempt, error = %err, "waiting for orchestrator"),
        }
        sleep(Duration::from_secs(2)).await;
    }
    anyhow::bail!("orchestrator HTTP did not become ready at {}", health)
}

async fn fetch_nodes(cfg: &FleetConfig) -> Result<Vec<SimNode>> {
    let client = reqwest::Client::new();
    let mut after = String::new();
    let mut nodes = Vec::new();
    loop {
        let mut url = format!(
            "{}/v1/dev/sim/nodes?limit=50",
            cfg.shared.http_base.trim_end_matches('/')
        );
        if !after.is_empty() {
            url.push_str("&after=");
            url.push_str(&urlencoding(&after));
        }
        if !cfg.location_type.is_empty() {
            url.push_str("&type=");
            url.push_str(&urlencoding(&cfg.location_type));
        }
        let response = client
            .get(&url)
            .header("x-agent-bootstrap-token", &cfg.shared.bootstrap_token)
            .send()
            .await
            .context("list sim nodes")?;
        if !response.status().is_success() {
            anyhow::bail!("sim node list failed: {}", response.status());
        }
        let page: SimPage = response.json().await.context("decode sim nodes")?;
        let page_len = page.items.len();
        nodes.extend(page.items);
        if cfg.max_nodes > 0 && nodes.len() >= cfg.max_nodes {
            nodes.truncate(cfg.max_nodes);
            break;
        }
        match page.next_after.filter(|v| !v.is_empty()) {
            Some(next) if page_len > 0 => after = next,
            _ => break,
        }
    }
    Ok(nodes)
}

async fn connect_pool(cfg: &FleetConfig) -> Result<Vec<Channel>> {
    let mut channels = Vec::with_capacity(cfg.channels);
    for _ in 0..cfg.channels {
        let channel = Channel::from_shared(cfg.shared.grpc_endpoint.clone())
            .context("grpc endpoint")?
            .http2_keep_alive_interval(Duration::from_secs(20))
            .keep_alive_timeout(Duration::from_secs(10))
            .http2_adaptive_window(true)
            .connect()
            .await
            .context("grpc connect")?;
        channels.push(channel);
    }
    Ok(channels)
}

fn identity_from_node(node: SimNode, fault_rate: f64) -> AgentIdentity {
    AgentIdentity {
        node_id: node.node_id,
        location_id: node.location_id,
        printers: node
            .printers
            .into_iter()
            .map(|printer| PrinterSpec {
                inject_fault: should_fault(&printer.id, fault_rate),
                id: printer.id,
                name: printer.name,
                model: printer.model,
                queue_name: printer.queue_name.unwrap_or_default(),
                capabilities: printer.capabilities.unwrap_or_default(),
            })
            .collect(),
    }
}

fn should_fault(printer_id: &str, rate: f64) -> bool {
    if rate <= 0.0 {
        return false;
    }
    let mut hash: u64 = 1469598103934665603;
    for byte in printer_id.bytes() {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(1099511628211);
    }
    (hash % 10_000) as f64 / 10_000.0 < rate
}

fn urlencoding(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for byte in value.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(byte as char);
            }
            _ => out.push_str(&format!("%{byte:02X}")),
        }
    }
    out
}
