use crate::print::v1::PrinterStatus;
use anyhow::{bail, Result};
use edge_ai::{Action, Actuator};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::time::sleep;

#[derive(Clone, Debug)]
pub struct PrintRequest {
    pub job_id: String,
    pub printer_id: String,
    pub payload: Vec<u8>,
    pub duplex: bool,
    pub copies: i32,
    pub lemon: bool,
    pub paper_size: String,
    pub gap_secs: u32,
}

pub trait PrinterBackend: Send + Sync {
    fn submit(
        &self,
        request: PrintRequest,
    ) -> impl std::future::Future<Output = Result<()>> + Send;
}

#[derive(Clone, Debug)]
pub struct DeviceSnapshot {
    pub status: PrinterStatus,
    pub queue_depth: i32,
}

#[derive(Clone, Debug)]
struct DeviceCondition {
    status: PrinterStatus,
    reason: String,
    until: Instant,
    queue: i32,
    thermal_until: Instant,
    media_until: Instant,
    jam_until: Instant,
    radio_until: Instant,
}

/// Shared shop-floor state so heartbeats and print jobs see the same paper jams.
#[derive(Clone)]
pub struct ShopFloor {
    inner: Arc<Mutex<HashMap<String, DeviceCondition>>>,
    fault_rate: f64,
}

impl ShopFloor {
    pub fn new(fault_rate: f64) -> Self {
        Self {
            inner: Arc::new(Mutex::new(HashMap::new())),
            fault_rate,
        }
    }

    pub fn snapshot(&self, printer_id: &str) -> DeviceSnapshot {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        match guard.get_mut(printer_id) {
            Some(cond) if cond.until > Instant::now() => DeviceSnapshot {
                status: cond.status,
                queue_depth: cond.queue.max(0),
            },
            Some(cond) => {
                cond.status = PrinterStatus::Idle;
                cond.reason.clear();
                DeviceSnapshot {
                    status: PrinterStatus::Idle,
                    queue_depth: cond.queue.max(0),
                }
            }
            None => DeviceSnapshot {
                status: PrinterStatus::Idle,
                queue_depth: 0,
            },
        }
    }

    pub fn begin_job(
        &self,
        printer_id: &str,
        lemon: bool,
        paper: &str,
        copies: i32,
        gap_secs: u32,
    ) -> Result<(), String> {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let now = Instant::now();
        let cond = guard.entry(printer_id.to_string()).or_insert(DeviceCondition {
            status: PrinterStatus::Idle,
            reason: String::new(),
            until: now,
            queue: 0,
            thermal_until: now,
            media_until: now,
            jam_until: now,
            radio_until: now,
        });
        if cond.until > now && cond.status != PrinterStatus::Idle && cond.status != PrinterStatus::Printing {
            return Err(cond.reason.clone());
        }
        if let Some(fault) = maybe_fault(
            self.fault_rate,
            lemon,
            printer_id,
            paper,
            copies,
            gap_secs,
            cond,
            now,
        ) {
            cond.status = fault.status;
            cond.reason = fault.reason.clone();
            cond.until = now + fault.hold;
            return Err(fault.reason);
        }
        cond.status = PrinterStatus::Printing;
        cond.reason.clear();
        cond.until = now + Duration::from_secs(8);
        cond.queue = (cond.queue + 1).min(12);
        Ok(())
    }

    pub fn finish_job(&self, printer_id: &str, failed: Option<&str>) {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let now = Instant::now();
        let cond = guard.entry(printer_id.to_string()).or_insert(DeviceCondition {
            status: PrinterStatus::Idle,
            reason: String::new(),
            until: now,
            queue: 0,
            thermal_until: now,
            media_until: now,
            jam_until: now,
            radio_until: now,
        });
        cond.queue = (cond.queue - 1).max(0);
        if let Some(reason) = failed {
            if let Some(fault) = fault_from_reason(reason) {
                cond.status = fault.status;
                cond.reason = fault.reason;
                cond.until = now + fault.hold;
                return;
            }
        }
        if cond.until <= now || cond.status == PrinterStatus::Printing {
            cond.status = PrinterStatus::Idle;
            cond.reason.clear();
        }
    }

    pub fn apply_mgmt(&self, printer_id: &str, action: &str) {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let now = Instant::now();
        let cond = guard.entry(printer_id.to_string()).or_insert(DeviceCondition {
            status: PrinterStatus::Idle,
            reason: String::new(),
            until: now,
            queue: 0,
            thermal_until: now,
            media_until: now,
            jam_until: now,
            radio_until: now,
        });
        match action {
            "reboot" => {
                cond.status = PrinterStatus::Offline;
                cond.reason = "management reboot".into();
                cond.until = now + Duration::from_secs(12);
            }
            "reinstall_driver" => {
                cond.status = PrinterStatus::Error;
                cond.reason = "driver reinstall".into();
                cond.until = now + Duration::from_secs(5);
            }
            _ => {}
        }
    }
}

impl Actuator for ShopFloor {
    fn apply(&self, printer_id: &str, action: Action) -> Result<bool> {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let now = Instant::now();
        let cond = guard.entry(printer_id.to_string()).or_insert(DeviceCondition {
            status: PrinterStatus::Idle,
            reason: String::new(),
            until: now,
            queue: 0,
            thermal_until: now,
            media_until: now,
            jam_until: now,
            radio_until: now,
        });
        match action {
            Action::CoolPrinthead => cond.thermal_until = now + Duration::from_secs(45),
            Action::ReloadMedia => cond.media_until = now + Duration::from_secs(40),
            Action::ClearPaperPath | Action::ResetCutter => {
                cond.jam_until = now + Duration::from_secs(40)
            }
            Action::ReconnectRadio => cond.radio_until = now + Duration::from_secs(30),
            _ => {}
        }
        if cond.until <= now || cond.status == PrinterStatus::Idle {
            cond.status = PrinterStatus::Idle;
            cond.reason.clear();
            return Ok(true);
        }
        if !action_matches(action, &cond.reason) {
            return Ok(false);
        }
        if resists_repair(printer_id, &cond.reason) {
            return Ok(false);
        }
        cond.status = PrinterStatus::Idle;
        cond.reason.clear();
        cond.until = now;
        Ok(true)
    }
}

fn action_matches(action: Action, reason: &str) -> bool {
    let reason = reason.to_ascii_lowercase();
    match action {
        Action::ReloadMedia => {
            reason.contains("paper")
                || reason.contains("tray")
                || reason.contains("stock")
                || reason.contains("media")
                || reason.contains("fanfold")
        }
        Action::ReplaceRibbon => reason.contains("ribbon") || reason.contains("toner"),
        Action::EmptyOutputBin => reason.contains("bin"),
        Action::ClearPaperPath => {
            reason.contains("jam") || reason.contains("fuser") || reason.contains("applicator")
        }
        Action::CoolPrinthead => reason.contains("overheat"),
        Action::ResetCutter => reason.contains("cutter"),
        Action::ReconnectRadio => {
            reason.contains("radio") || reason.contains("wifi") || reason.contains("wi-fi")
        }
        Action::WakeDevice | Action::SoftReset => true,
    }
}

fn resists_repair(printer_id: &str, reason: &str) -> bool {
    let stubborn = mix_unit(printer_id, 11) < 0.16;
    if !stubborn {
        return false;
    }
    let reason = reason.to_ascii_lowercase();
    reason.contains("overheat")
        || reason.contains("not responding")
        || reason.contains("applicator")
        || reason.contains("radio")
        || reason.contains("fuser")
}

struct Fault {
    status: PrinterStatus,
    reason: String,
    hold: Duration,
}

fn maybe_fault(
    base_rate: f64,
    lemon: bool,
    printer_id: &str,
    paper: &str,
    copies: i32,
    gap_secs: u32,
    cond: &DeviceCondition,
    now: Instant,
) -> Option<Fault> {
    let mut rate = if base_rate > 0.0 { base_rate } else { 0.025 };
    if lemon {
        rate = (rate * 4.0).min(0.35);
    }
    let paper = paper.to_ascii_lowercase();
    let label = paper.contains("4x6") || paper.contains("2x1") || paper.contains("label");
    let tabloid = paper.contains("tabloid");
    if gap_secs < 45 {
        rate += 0.07;
    }
    if copies >= 2 && label {
        rate += 0.05;
    }
    if tabloid {
        rate += 0.05;
    }
    let roll = mix_unit(printer_id, 0);
    if roll >= rate {
        return None;
    }
    let fault = pick_fault(printer_id, &paper, copies, gap_secs);
    let reason = fault.reason.to_ascii_lowercase();
    if reason.contains("overheat") && cond.thermal_until > now {
        return None;
    }
    if (reason.contains("stock") || reason.contains("tray") || reason.contains("media") || reason.contains("fanfold"))
        && cond.media_until > now
    {
        return None;
    }
    if (reason.contains("jam") || reason.contains("cutter") || reason.contains("applicator"))
        && cond.jam_until > now
    {
        return None;
    }
    if (reason.contains("radio") || reason.contains("wifi")) && cond.radio_until > now {
        return None;
    }
    Some(fault)
}

fn pick_fault(printer_id: &str, paper: &str, copies: i32, gap_secs: u32) -> Fault {
    let roll = (mix_unit(printer_id, 1) * 100.0) as u32;
    let mobile = printer_id.contains("-mob-");
    let industrial = printer_id.contains("-ind-");
    let label = paper.contains("4x6") || paper.contains("2x1") || paper.contains("label");
    if gap_secs < 45 && (mobile || industrial) && mix_unit(printer_id, 3) < 0.55 {
        return Fault {
            status: PrinterStatus::Error,
            reason: "printhead overheated".into(),
            hold: Duration::from_secs(18),
        };
    }
    if copies >= 2 && label && mix_unit(printer_id, 4) < 0.5 {
        return Fault {
            status: PrinterStatus::PaperOut,
            reason: "label stock empty".into(),
            hold: Duration::from_secs(25),
        };
    }
    if paper.contains("tabloid") && mix_unit(printer_id, 5) < 0.45 {
        return Fault {
            status: PrinterStatus::Error,
            reason: "paper jam in fuser".into(),
            hold: Duration::from_secs(22),
        };
    }
    if mobile {
        return match roll {
            0..=34 => Fault {
                status: PrinterStatus::PaperOut,
                reason: "label stock empty".into(),
                hold: Duration::from_secs(25),
            },
            35..=54 => Fault {
                status: PrinterStatus::Error,
                reason: "ribbon out".into(),
                hold: Duration::from_secs(20),
            },
            55..=74 => Fault {
                status: PrinterStatus::Error,
                reason: "printhead overheated".into(),
                hold: Duration::from_secs(18),
            },
            75..=89 => Fault {
                status: PrinterStatus::Error,
                reason: "cutter jam".into(),
                hold: Duration::from_secs(22),
            },
            _ => Fault {
                status: PrinterStatus::Offline,
                reason: "Wi-Fi radio dropped".into(),
                hold: Duration::from_secs(15),
            },
        };
    }
    if industrial {
        return match roll {
            0..=29 => Fault {
                status: PrinterStatus::PaperOut,
                reason: "fanfold media empty".into(),
                hold: Duration::from_secs(30),
            },
            30..=59 => Fault {
                status: PrinterStatus::Error,
                reason: "applicator jam".into(),
                hold: Duration::from_secs(24),
            },
            60..=84 => Fault {
                status: PrinterStatus::Error,
                reason: "printhead overheated".into(),
                hold: Duration::from_secs(20),
            },
            _ => Fault {
                status: PrinterStatus::Offline,
                reason: "device not responding".into(),
                hold: Duration::from_secs(16),
            },
        };
    }
    match roll {
        0..=39 => Fault {
            status: PrinterStatus::PaperOut,
            reason: "tray 2 empty".into(),
            hold: Duration::from_secs(28),
        },
        40..=64 => Fault {
            status: PrinterStatus::Error,
            reason: "paper jam in fuser".into(),
            hold: Duration::from_secs(22),
        },
        65..=79 => Fault {
            status: PrinterStatus::Error,
            reason: "toner cartridge empty".into(),
            hold: Duration::from_secs(26),
        },
        80..=89 => Fault {
            status: PrinterStatus::Error,
            reason: "output bin full".into(),
            hold: Duration::from_secs(18),
        },
        _ => Fault {
            status: PrinterStatus::Offline,
            reason: "device not responding".into(),
            hold: Duration::from_secs(14),
        },
    }
}

fn fault_from_reason(reason: &str) -> Option<Fault> {
    let lower = reason.to_ascii_lowercase();
    if lower.contains("paper") || lower.contains("tray") || lower.contains("stock") || lower.contains("media") {
        return Some(Fault {
            status: PrinterStatus::PaperOut,
            reason: reason.to_string(),
            hold: Duration::from_secs(20),
        });
    }
    if lower.contains("offline") || lower.contains("radio") || lower.contains("not responding") {
        return Some(Fault {
            status: PrinterStatus::Offline,
            reason: reason.to_string(),
            hold: Duration::from_secs(12),
        });
    }
    if lower.contains("malformed") || lower.contains("circuit breaker") {
        return None;
    }
    Some(Fault {
        status: PrinterStatus::Error,
        reason: reason.to_string(),
        hold: Duration::from_secs(16),
    })
}

#[derive(Clone)]
pub struct SyntheticPrinter {
    delay: Duration,
    shop: ShopFloor,
}

impl SyntheticPrinter {
    pub fn new(delay: Duration, shop: ShopFloor) -> Self {
        Self { delay, shop }
    }
}

impl PrinterBackend for SyntheticPrinter {
    async fn submit(&self, request: PrintRequest) -> Result<()> {
        if !looks_like_pdf(&request.payload) {
            bail!("synthetic RIP rejected malformed PDF");
        }
        if let Err(reason) = self.shop.begin_job(
            &request.printer_id,
            request.lemon,
            &request.paper_size,
            request.copies,
            request.gap_secs,
        ) {
            self.shop.finish_job(&request.printer_id, Some(&reason));
            bail!("{reason}");
        }
        tracing::info!(
            job_id = %request.job_id,
            printer_id = %request.printer_id,
            bytes = request.payload.len(),
            duplex = request.duplex,
            copies = request.copies,
            "synthetic MFP accepted job"
        );
        sleep(self.delay).await;
        self.shop.finish_job(&request.printer_id, None);
        Ok(())
    }
}

/// Placeholder for a future CUPS/Winspool backend. Not used in this slice.
#[allow(dead_code)]
pub struct HardwarePrinter;

impl PrinterBackend for HardwarePrinter {
    async fn submit(&self, _request: PrintRequest) -> Result<()> {
        bail!("hardware CUPS/spooler backend is not enabled; this environment is synthetic")
    }
}

fn looks_like_pdf(payload: &[u8]) -> bool {
    payload.starts_with(b"%PDF") && payload.windows(5).any(|window| window == b"%%EOF")
}

fn mix_unit(printer_id: &str, salt: u64) -> f64 {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(1);
    let mut hash: u64 = 1469598103934665603 ^ salt ^ nanos;
    for byte in printer_id.bytes() {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(1099511628211);
    }
    (hash % 10_000) as f64 / 10_000.0
}
