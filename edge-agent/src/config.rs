use anyhow::{bail, Result};
use std::env;
use std::time::Duration;

#[derive(Clone, Debug)]
pub struct SharedConfig {
    pub grpc_endpoint: String,
    pub http_base: String,
    pub bootstrap_token: String,
    pub agent_version: String,
    pub print_delay: Duration,
    pub heartbeat: Duration,
}

#[derive(Clone, Debug)]
pub struct SingleAgentConfig {
    pub shared: SharedConfig,
    pub node_id: String,
    pub location_id: String,
    pub printer_id: String,
    pub printer_name: String,
    pub printer_model: String,
    pub queue_name: String,
    pub inject_fault: bool,
}

#[derive(Clone, Debug)]
pub struct FleetConfig {
    pub shared: SharedConfig,
    pub max_nodes: usize,
    pub location_type: String,
    pub channels: usize,
    pub connect_concurrency: usize,
    pub ramp_gap: Duration,
    pub fault_rate: f64,
}

#[derive(Clone, Debug)]
pub enum RuntimeMode {
    Single(SingleAgentConfig),
    Fleet(FleetConfig),
}

impl RuntimeMode {
    pub fn from_env() -> Result<Self> {
        let shared = SharedConfig::from_env()?;
        if truthy("FLEET_MODE") {
            return Ok(Self::Fleet(FleetConfig::from_env(shared)?));
        }
        Ok(Self::Single(SingleAgentConfig::from_env(shared)))
    }
}

impl SharedConfig {
    fn from_env() -> Result<Self> {
        Ok(Self {
            grpc_endpoint: env::var("GRPC_ENDPOINT")
                .unwrap_or_else(|_| "http://127.0.0.1:9090".into()),
            http_base: env::var("ORCHESTRATOR_HTTP")
                .unwrap_or_else(|_| "http://127.0.0.1:8080".into()),
            bootstrap_token: env::var("AGENT_BOOTSTRAP_TOKEN")
                .unwrap_or_else(|_| "dev-agent-bootstrap".into()),
            agent_version: env::var("AGENT_VERSION")
                .unwrap_or_else(|_| "0.1.0-synthetic".into()),
            print_delay: Duration::from_millis(env_u64("SYNTHETIC_PRINT_DELAY_MS", 250)),
            heartbeat: Duration::from_secs(env_u64("HEARTBEAT_SECS", 30)),
        })
    }
}

impl SingleAgentConfig {
    fn from_env(shared: SharedConfig) -> Self {
        Self {
            shared,
            node_id: env::var("NODE_ID").unwrap_or_else(|_| "node-H00001".into()),
            location_id: env::var("LOCATION_ID").unwrap_or_else(|_| "H00001".into()),
            printer_id: env::var("PRINTER_ID").unwrap_or_else(|_| "H00001-lsr-01".into()),
            printer_name: env::var("PRINTER_NAME").unwrap_or_else(|_| "Laser 01".into()),
            printer_model: env::var("PRINTER_MODEL")
                .unwrap_or_else(|_| "Lexmark XC9445".into()),
            queue_name: env::var("QUEUE_NAME").unwrap_or_else(|_| "HO-LSR-01".into()),
            inject_fault: truthy("SYNTHETIC_INJECT_FAULT"),
        }
    }
}

impl FleetConfig {
    fn from_env(shared: SharedConfig) -> Result<Self> {
        let fault_rate = env::var("FLEET_FAULT_RATE")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(0.015);
        if !(0.0..=1.0).contains(&fault_rate) {
            bail!("FLEET_FAULT_RATE must be between 0 and 1");
        }
        Ok(Self {
            shared,
            max_nodes: env_usize("FLEET_MAX_NODES", 0),
            location_type: env::var("FLEET_TYPE").unwrap_or_default(),
            channels: env_usize("FLEET_CHANNELS", 64).max(1),
            connect_concurrency: env_usize("FLEET_CONNECT_CONCURRENCY", 24).max(1),
            ramp_gap: Duration::from_millis(env_u64("FLEET_RAMP_GAP_MS", 20)),
            fault_rate,
        })
    }
}

fn truthy(key: &str) -> bool {
    env::var(key)
        .map(|v| v == "1" || v.eq_ignore_ascii_case("true"))
        .unwrap_or(false)
}

fn env_u64(key: &str, fallback: u64) -> u64 {
    env::var(key)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(fallback)
}

fn env_usize(key: &str, fallback: usize) -> usize {
    env::var(key)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(fallback)
}
