use crate::breaker::{BreakerState, CircuitBreaker};
use crate::config::SharedConfig;
use edge_ai::{Playbook, PlaybookHint, Snapshot};
use crate::printer::{PrintRequest, PrinterBackend, ShopFloor};
use crate::print::v1::edge_agent_client::EdgeAgentClient;
use edge_ai::{
    Node as EdgeAi, Observation, Session, Step, PHASE_NOTICED, PHASE_REMEDIATING,
};
use crate::print::v1::{
    agent_to_control, control_to_agent, AgentToControl, CircuitBreakerState, Heartbeat, JobState,
    PrinterInventory, RegisterRequest, ReportBreakersRequest, ReportJobRequest,
    WatchJobsRequest,
};
use anyhow::{Context, Result};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::{Mutex, Semaphore};
use tokio::time::{sleep, timeout};
use tonic::metadata::MetadataValue;
use tonic::transport::Channel;
use tonic::{Request, Streaming};

#[derive(Clone, Debug)]
pub struct PrinterSpec {
    pub id: String,
    pub name: String,
    pub model: String,
    pub queue_name: String,
    pub capabilities: Vec<String>,
    pub inject_fault: bool,
}

#[derive(Clone, Debug)]
pub struct AgentIdentity {
    pub node_id: String,
    pub location_id: String,
    pub printers: Vec<PrinterSpec>,
}

pub async fn run_agent(
    channel: Channel,
    shared: SharedConfig,
    identity: AgentIdentity,
    backend: impl PrinterBackend + Clone + 'static,
    shop: ShopFloor,
    ai: EdgeAi,
) -> Result<()> {
    let mut client = EdgeAgentClient::new(channel);
    let inventory = current_inventory(&identity, &HashMap::new(), &shop);
    let mut register = Request::new(RegisterRequest {
        node_id: identity.node_id.clone(),
        location_id: identity.location_id.clone(),
        bootstrap_token: shared.bootstrap_token.clone(),
        agent_version: shared.agent_version.clone(),
        printers: inventory,
    });
    attach_metadata(register.metadata_mut(), &shared, &identity)?;
    client
        .register(register)
        .await
        .with_context(|| format!("register {}", identity.node_id))?;
    restore_ai(&identity.node_id, &ai);
    refresh_playbook(&shared, &identity, &ai).await;
    drain_device_commands(&shared, &identity, &shop).await;

    let (tx, rx) = tokio::sync::mpsc::channel(32);
    tx.send(AgentToControl {
        message: Some(agent_to_control::Message::WatchJobs(WatchJobsRequest {
            node_id: identity.node_id.clone(),
        })),
    })
    .await
    .context("watch jobs")?;
    tx.send(AgentToControl {
        message: Some(agent_to_control::Message::Heartbeat(Heartbeat {
            node_id: identity.node_id.clone(),
            printers: current_inventory(&identity, &HashMap::new(), &shop),
        })),
    })
    .await
    .context("initial heartbeat")?;

    let outbound = tokio_stream::wrappers::ReceiverStream::new(rx);
    let mut request = Request::new(outbound);
    attach_metadata(request.metadata_mut(), &shared, &identity)?;
    let mut inbound: Streaming<crate::print::v1::ControlToAgent> =
        client.stream(request).await?.into_inner();

    let breakers = Arc::new(Mutex::new(HashMap::<String, CircuitBreaker>::new()));
    let hb_tx = tx.clone();
    let hb_identity = identity.clone();
    let hb_breakers = breakers.clone();
    let hb_shop = shop.clone();
    let heartbeat = shared.heartbeat;
    tokio::spawn(async move {
        loop {
            let snapshot = {
                let mut guard = hb_breakers.lock().await;
                current_inventory(&hb_identity, &guard_states(&mut guard), &hb_shop)
            };
            let msg = AgentToControl {
                message: Some(agent_to_control::Message::Heartbeat(Heartbeat {
                    node_id: hb_identity.node_id.clone(),
                    printers: snapshot,
                })),
            };
            if hb_tx.send(msg).await.is_err() {
                break;
            }
            sleep(heartbeat).await;
        }
    });

    let cmd_shared = shared.clone();
    let cmd_identity = identity.clone();
    let cmd_shop = shop.clone();
    tokio::spawn(async move {
        loop {
            drain_device_commands(&cmd_shared, &cmd_identity, &cmd_shop).await;
            sleep(Duration::from_secs(8)).await;
        }
    });

    let inflight = Arc::new(Semaphore::new(6));
    loop {
        let next = timeout(Duration::from_secs(45), inbound.message())
            .await
            .context("control stream stalled")?
            .context("stream recv")?;
        let Some(msg) = next else {
            break;
        };
        match msg.message {
            Some(control_to_agent::Message::Job(job)) => {
                let permit = inflight.clone().acquire_owned().await?;
                let identity = identity.clone();
                let backend = backend.clone();
                let breakers = breakers.clone();
                let tx = tx.clone();
                let shop = shop.clone();
                let ai = ai.clone();
                let shared = shared.clone();
                tokio::spawn(async move {
                    let _permit = permit;
                    let job_id = job.job_id.clone();
                    if let Err(err) = handle_job(
                        &identity, &backend, &breakers, &tx, &shop, &ai, &shared, job,
                    )
                    .await
                    {
                        tracing::warn!(job_id = %job_id, error = %err, "job handler failed");
                    }
                });
            }
            Some(control_to_agent::Message::Ack(_)) => {}
            None => {}
        }
    }
    Ok(())
}

fn attach_metadata(
    md: &mut tonic::metadata::MetadataMap,
    shared: &SharedConfig,
    identity: &AgentIdentity,
) -> Result<()> {
    md.insert(
        "x-agent-bootstrap-token",
        MetadataValue::try_from(shared.bootstrap_token.as_str())?,
    );
    md.insert(
        "x-node-id",
        MetadataValue::try_from(identity.node_id.as_str())?,
    );
    Ok(())
}

async fn handle_job(
    identity: &AgentIdentity,
    backend: &impl PrinterBackend,
    breakers: &Arc<Mutex<HashMap<String, CircuitBreaker>>>,
    tx: &tokio::sync::mpsc::Sender<AgentToControl>,
    shop: &ShopFloor,
    ai: &EdgeAi,
    shared: &SharedConfig,
    job: crate::print::v1::JobAssignment,
) -> Result<()> {
    report_job(tx, identity, &job.job_id, JobState::Printing, "").await?;
    let allowed = {
        let mut guard = breakers.lock().await;
        breaker_for(&mut guard, &job.printer_id).allow_request()
    };
    if !allowed {
        report_job(
            tx,
            identity,
            &job.job_id,
            JobState::Failed,
            "circuit breaker open",
        )
        .await?;
        report_breakers(tx, identity, breakers).await?;
        return Ok(());
    }

    let fetch = async {
        let response = reqwest::get(&job.signed_payload_url)
            .await
            .context("download payload")?;
        if !response.status().is_success() {
            anyhow::bail!("payload GET failed: {}", response.status());
        }
        response.bytes().await.context("read payload")
    };

    let payload = match fetch.await {
        Ok(bytes) => bytes.to_vec(),
        Err(err) => {
            report_job(tx, identity, &job.job_id, JobState::Failed, &err.to_string()).await?;
            return Ok(());
        }
    };

    let copies = job.options.as_ref().map(|o| o.copies).unwrap_or(1);
    let duplex = job.options.as_ref().map(|o| o.duplex).unwrap_or(true);
    let paper = job
        .options
        .as_ref()
        .map(|o| o.paper_size.clone())
        .unwrap_or_default();
    let mut obs = Observation {
        printer_id: job.printer_id.clone(),
        symptom: String::new(),
        paper_size: paper.clone(),
        copies: copies.max(0) as u32,
        hour: wall_hour(),
        gap_secs: ai.gap_secs(&job.printer_id),
    };
    if let Some(session) = ai.preempt(obs.clone(), shop) {
        report_ai(shared, identity, &job, &session, false).await;
        persist_ai(&identity.node_id, ai);
    }
    let lemon = identity
        .printers
        .iter()
        .any(|p| p.id == job.printer_id && p.inject_fault);
    let request = PrintRequest {
        job_id: job.job_id.clone(),
        printer_id: job.printer_id.clone(),
        payload: payload.clone(),
        duplex,
        copies,
        lemon,
        paper_size: paper,
        gap_secs: obs.gap_secs,
    };
    let result = backend.submit(request.clone()).await;
    if result.is_ok() {
        {
            let mut guard = breakers.lock().await;
            breaker_for(&mut guard, &job.printer_id).on_success();
        }
        ai.observe(&obs, None);
        persist_ai(&identity.node_id, ai);
        report_job(tx, identity, &job.job_id, JobState::Completed, "").await?;
        report_breakers(tx, identity, breakers).await?;
        return Ok(());
    }

    let symptom = result.as_ref().err().map(|e| e.to_string()).unwrap_or_default();
    let document = {
        let lower = symptom.to_ascii_lowercase();
        lower.contains("malformed") || lower.contains("pdf") || lower.contains("rip")
    };
    if document {
        obs.symptom = symptom.clone();
        let session = ai.handle(obs, shop);
        report_ai(shared, identity, &job, &session, false).await;
        report_job(
            tx,
            identity,
            &job.job_id,
            JobState::Failed,
            "malformed PDF rejected; cleared from queue",
        )
        .await?;
        report_breakers(tx, identity, breakers).await?;
        return Ok(());
    }
    let mut preview = Session {
        fault: symptom.clone(),
        diagnosis: "Local node saw a printer fault.".into(),
        steps: vec![Step {
            kind: edge_ai::StepKind::Saw,
            detail: format!("Saw {symptom} on {}", job.printer_id),
        }],
        actions: Vec::new(),
        recovered: false,
        unrecoverable_confidence: 0.0,
        phase: PHASE_NOTICED,
    };
    report_job(
        tx,
        identity,
        &job.job_id,
        JobState::Failed,
        &format!("AI noticed: {symptom}"),
    )
    .await?;
    report_ai(shared, identity, &job, &preview, false).await;
    sleep(Duration::from_millis(600)).await;
    preview.phase = PHASE_REMEDIATING;
    preview.diagnosis = "Local node is attempting a repair.".into();
    report_job(
        tx,
        identity,
        &job.job_id,
        JobState::Failed,
        &format!("AI remediating: {symptom}"),
    )
    .await?;
    report_ai(shared, identity, &job, &preview, false).await;
    sleep(Duration::from_millis(700)).await;
    obs.symptom = symptom.clone();
    let session = ai.handle(obs, shop);
    persist_ai(&identity.node_id, ai);
    let mut isolated = false;
    if session.recovered {
        match backend.submit(request).await {
            Ok(()) => {
                {
                    let mut guard = breakers.lock().await;
                    breaker_for(&mut guard, &job.printer_id).on_success();
                }
                report_ai(shared, identity, &job, &session, false).await;
                report_job(tx, identity, &job.job_id, JobState::Completed, "").await?;
                report_breakers(tx, identity, breakers).await?;
                return Ok(());
            }
            Err(err) => {
                report_ai(shared, identity, &job, &session, false).await;
                report_job(tx, identity, &job.job_id, JobState::Failed, &err.to_string()).await?;
                report_breakers(tx, identity, breakers).await?;
                return Ok(());
            }
        }
    }
    if session.should_isolate() {
        let mut guard = breakers.lock().await;
        breaker_for(&mut guard, &job.printer_id).isolate();
        isolated = true;
    }
    report_ai(shared, identity, &job, &session, isolated).await;
    let detail = if isolated {
        format!("printer isolated by edge AI: {symptom}")
    } else {
        symptom
    };
    report_job(tx, identity, &job.job_id, JobState::Failed, &detail).await?;
    report_breakers(tx, identity, breakers).await?;
    Ok(())
}

async fn report_job(
    tx: &tokio::sync::mpsc::Sender<AgentToControl>,
    identity: &AgentIdentity,
    job_id: &str,
    state: JobState,
    error: &str,
) -> Result<()> {
    tx.send(AgentToControl {
        message: Some(agent_to_control::Message::JobReport(ReportJobRequest {
            job_id: job_id.to_string(),
            node_id: identity.node_id.clone(),
            state: state.into(),
            error_message: error.to_string(),
        })),
    })
    .await
    .context("send job report")
}

async fn report_breakers(
    tx: &tokio::sync::mpsc::Sender<AgentToControl>,
    identity: &AgentIdentity,
    breakers: &Arc<Mutex<HashMap<String, CircuitBreaker>>>,
) -> Result<()> {
    let reports = {
        let mut guard = breakers.lock().await;
        let states = guard_states(&mut guard);
        identity
            .printers
            .iter()
            .map(|printer| crate::print::v1::PrinterBreaker {
                printer_id: printer.id.clone(),
                state: proto_breaker(states.get(&printer.id).copied().unwrap_or(BreakerState::Closed))
                    .into(),
                reason: String::new(),
            })
            .collect()
    };
    tx.send(AgentToControl {
        message: Some(agent_to_control::Message::Breakers(ReportBreakersRequest {
            node_id: identity.node_id.clone(),
            breakers: reports,
        })),
    })
    .await
    .context("send breaker report")
}

fn breaker_for<'a>(
    breakers: &'a mut HashMap<String, CircuitBreaker>,
    printer_id: &str,
) -> &'a mut CircuitBreaker {
    breakers
        .entry(printer_id.to_string())
        .or_insert_with(|| CircuitBreaker::new(3, Duration::from_secs(15)))
}

fn guard_states(breakers: &mut HashMap<String, CircuitBreaker>) -> HashMap<String, BreakerState> {
    breakers
        .iter_mut()
        .map(|(id, breaker)| (id.clone(), breaker.state()))
        .collect()
}

fn current_inventory(
    identity: &AgentIdentity,
    states: &HashMap<String, BreakerState>,
    shop: &ShopFloor,
) -> Vec<PrinterInventory> {
    identity
        .printers
        .iter()
        .map(|printer| {
            let breaker = states
                .get(&printer.id)
                .copied()
                .unwrap_or(BreakerState::Closed);
            let device = shop.snapshot(&printer.id);
            PrinterInventory {
                printer_id: printer.id.clone(),
                name: printer.name.clone(),
                model: printer.model.clone(),
                queue_name: printer.queue_name.clone(),
                status: device.status.into(),
                circuit_breaker: proto_breaker(breaker).into(),
                capabilities: printer.capabilities.clone(),
                queue_depth: device.queue_depth,
            }
        })
        .collect()
}

async fn report_ai(
    shared: &SharedConfig,
    identity: &AgentIdentity,
    job: &crate::print::v1::JobAssignment,
    session: &Session,
    isolated: bool,
) {
    let url = format!(
        "{}/v1/edge/ai-events",
        shared.http_base.trim_end_matches('/')
    );
    let body = serde_json::json!({
        "nodeId": identity.node_id,
        "printerId": job.printer_id,
        "jobId": job.job_id,
        "fault": session.fault,
        "diagnosis": session.diagnosis,
        "actions": session.actions,
        "steps": session.steps.iter().map(step_line).collect::<Vec<_>>(),
        "recovered": session.recovered,
        "unrecoverableConfidence": session.unrecoverable_confidence,
        "breakerIsolated": isolated,
        "phase": session.phase,
    });
    let client = reqwest::Client::new();
    if let Err(err) = client
        .post(url)
        .header("x-agent-bootstrap-token", &shared.bootstrap_token)
        .json(&body)
        .send()
        .await
    {
        tracing::warn!(error = %err, "failed to report edge AI session");
    }
}

fn step_line(step: &Step) -> String {
    step.detail.clone()
}

fn wall_hour() -> u8 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| ((d.as_secs() / 3600) % 24) as u8)
        .unwrap_or(12)
}

fn memory_path(node_id: &str) -> PathBuf {
    let dir = std::env::var("EDGE_MEMORY_DIR").unwrap_or_else(|_| "/tmp/printforge-edge".into());
    let _ = std::fs::create_dir_all(&dir);
    PathBuf::from(dir).join(format!("{node_id}.json"))
}

fn restore_ai(node_id: &str, ai: &EdgeAi) {
    let Ok(bytes) = std::fs::read(memory_path(node_id)) else {
        return;
    };
    let Ok(snap) = serde_json::from_slice::<Snapshot>(&bytes) else {
        return;
    };
    ai.restore(snap);
}

fn persist_ai(node_id: &str, ai: &EdgeAi) {
    let snap = ai.snapshot();
    if let Ok(bytes) = serde_json::to_vec(&snap) {
        let _ = std::fs::write(memory_path(node_id), bytes);
    }
}

async fn drain_device_commands(shared: &SharedConfig, identity: &AgentIdentity, shop: &ShopFloor) {
    let url = format!(
        "{}/v1/edge/commands?nodeId={}",
        shared.http_base.trim_end_matches('/'),
        identity.node_id
    );
    let client = reqwest::Client::new();
    let Ok(response) = client
        .get(&url)
        .header("x-agent-bootstrap-token", &shared.bootstrap_token)
        .send()
        .await
    else {
        return;
    };
    let Ok(body) = response.json::<serde_json::Value>().await else {
        return;
    };
    let Some(commands) = body.get("commands").and_then(|v| v.as_array()) else {
        return;
    };
    for cmd in commands {
        let Some(id) = cmd.get("id").and_then(|v| v.as_str()) else {
            continue;
        };
        let action = cmd.get("action").and_then(|v| v.as_str()).unwrap_or("");
        let printer_id = cmd.get("printerId").and_then(|v| v.as_str()).unwrap_or("");
        if !printer_id.is_empty() {
            shop.apply_mgmt(printer_id, action);
        }
        let result_url = format!(
            "{}/v1/edge/commands/{}/result",
            shared.http_base.trim_end_matches('/'),
            id
        );
        let _ = client
            .post(result_url)
            .header("x-agent-bootstrap-token", &shared.bootstrap_token)
            .json(&serde_json::json!({
                "status": "applied",
                "result": format!("edge applied {action}")
            }))
            .send()
            .await;
    }
}

async fn refresh_playbook(shared: &SharedConfig, identity: &AgentIdentity, ai: &EdgeAi) {
    let url = format!(
        "{}/v1/edge/playbook?nodeId={}",
        shared.http_base.trim_end_matches('/'),
        identity.node_id
    );
    let client = reqwest::Client::new();
    let Ok(response) = client
        .get(url)
        .header("x-agent-bootstrap-token", &shared.bootstrap_token)
        .send()
        .await
    else {
        return;
    };
    let Ok(body) = response.json::<serde_json::Value>().await else {
        return;
    };
    let hints = body
        .get("hints")
        .and_then(|v| v.as_array())
        .cloned()
        .unwrap_or_default();
    let book = Playbook {
        hints: hints
            .into_iter()
            .filter_map(|hint| {
                Some(PlaybookHint {
                    family: hint.get("family")?.as_str()?.to_string(),
                    prefer_action: hint.get("preferAction")?.as_str()?.to_string(),
                    weight: hint.get("weight").and_then(|w| w.as_f64()).unwrap_or(1.0),
                    accepted: false,
                    reason: String::new(),
                })
            })
            .collect(),
    };
    if !book.hints.is_empty() {
        let applied = ai.apply_playbook(book);
        let accepted = applied.hints.iter().filter(|h| h.accepted).count();
        tracing::info!(
            node_id = %identity.node_id,
            accepted,
            hints = applied.hints.len(),
            "edge playbook applied"
        );
    }
}

fn proto_breaker(state: BreakerState) -> CircuitBreakerState {
    match state {
        BreakerState::Closed => CircuitBreakerState::Closed,
        BreakerState::HalfOpen => CircuitBreakerState::HalfOpen,
        BreakerState::Open => CircuitBreakerState::Open,
    }
}
