//! On-edge printer diagnostic node.
//!
//! This crate has no HTTP, gRPC, or orchestrator types. It only sees a local
//! symptom and a local [`Actuator`]. The agent decides what, if anything, to
//! tell the control plane after a session finishes.

mod learn;

pub use learn::{Forecast, Playbook, PlaybookHint, Snapshot};

use anyhow::Result;
use learn::PrinterModel;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

/// Isolate the printer only when the node is this sure it cannot recover it.
pub const ISOLATE_THRESHOLD: f64 = 0.85;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Action {
    ReloadMedia,
    ReplaceRibbon,
    EmptyOutputBin,
    ClearPaperPath,
    CoolPrinthead,
    ResetCutter,
    ReconnectRadio,
    WakeDevice,
    SoftReset,
}

impl Action {
    pub fn label(self) -> &'static str {
        match self {
            Self::ReloadMedia => "reload media / tray",
            Self::ReplaceRibbon => "seat replacement ribbon",
            Self::EmptyOutputBin => "clear output bin",
            Self::ClearPaperPath => "clear paper path",
            Self::CoolPrinthead => "cool printhead and resume",
            Self::ResetCutter => "home cutter assembly",
            Self::ReconnectRadio => "reconnect wireless radio",
            Self::WakeDevice => "wake device over local channel",
            Self::SoftReset => "soft-reset controller",
        }
    }
}

pub trait Actuator: Send + Sync {
    fn apply(&self, printer_id: &str, action: Action) -> Result<bool>;
}

#[derive(Clone, Debug, Default)]
pub struct Observation {
    pub printer_id: String,
    pub symptom: String,
    pub paper_size: String,
    pub copies: u32,
    pub hour: u8,
    pub gap_secs: u32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StepKind {
    Saw,
    Diagnosis,
    Action,
    Outcome,
}

#[derive(Clone, Debug)]
pub struct Step {
    pub kind: StepKind,
    pub detail: String,
}

pub const PHASE_NOTICED: &str = "noticed";
pub const PHASE_REMEDIATING: &str = "remediating";
pub const PHASE_RECOVERED: &str = "recovered";
pub const PHASE_CLEARED: &str = "cleared";
pub const PHASE_FAILED: &str = "failed";
pub const PHASE_PREDICTED: &str = "predicted";

#[derive(Clone, Debug)]
pub struct Session {
    pub fault: String,
    pub diagnosis: String,
    pub steps: Vec<Step>,
    pub actions: Vec<String>,
    pub recovered: bool,
    pub unrecoverable_confidence: f64,
    pub phase: &'static str,
}

impl Session {
    pub fn should_isolate(&self) -> bool {
        !self.recovered && self.unrecoverable_confidence > ISOLATE_THRESHOLD
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) enum Family {
    Document,
    Media,
    Consumable,
    Jam,
    Thermal,
    Connectivity,
    Hardware,
    #[default]
    Unknown,
}

/// Lightweight local node. Shared across printers on one edge, never networked.
#[derive(Clone)]
pub struct Node {
    models: Arc<Mutex<HashMap<String, PrinterModel>>>,
    playbook: Arc<Mutex<learn::Playbook>>,
}

impl Default for Node {
    fn default() -> Self {
        Self::new()
    }
}

impl Node {
    pub fn new() -> Self {
        Self {
            models: Arc::new(Mutex::new(HashMap::new())),
            playbook: Arc::new(Mutex::new(learn::Playbook::default())),
        }
    }

    pub fn forecast(&self, obs: &Observation) -> learn::Forecast {
        let guard = self.models.lock().unwrap_or_else(|e| e.into_inner());
        match guard.get(&obs.printer_id) {
            Some(model) => learn::forecast(model, obs),
            None => learn::Forecast {
                family: Family::Unknown,
                family_label: "unknown".into(),
                risk: 0.0,
                samples: 0,
                should_preempt: false,
            },
        }
    }

    pub fn gap_secs(&self, printer_id: &str) -> u32 {
        let now = unix_now();
        let guard = self.models.lock().unwrap_or_else(|e| e.into_inner());
        match guard.get(printer_id) {
            Some(model) if model.last_unix > 0 => (now - model.last_unix).clamp(0, 86_400) as u32,
            _ => 180,
        }
    }

    pub fn observe(&self, obs: &Observation, family_symptom: Option<&str>) {
        let mut guard = self.models.lock().unwrap_or_else(|e| e.into_inner());
        let model = guard.entry(obs.printer_id.clone()).or_default();
        let family = family_symptom.map(classify).filter(|f| *f != Family::Document);
        learn::observe(model, obs, family);
        model.last_unix = unix_now();
    }

    pub fn apply_playbook(&self, book: learn::Playbook) -> learn::Playbook {
        let models = self.models.lock().unwrap_or_else(|e| e.into_inner()).clone();
        let applied = learn::apply_playbook(book, &models);
        *self.playbook.lock().unwrap_or_else(|e| e.into_inner()) = applied.clone();
        applied
    }

    pub fn snapshot(&self) -> learn::Snapshot {
        let guard = self.models.lock().unwrap_or_else(|e| e.into_inner());
        let mut printers = HashMap::new();
        for (id, model) in guard.iter() {
            printers.insert(id.clone(), learn::to_snap(model));
        }
        learn::Snapshot { printers }
    }

    pub fn restore(&self, snap: learn::Snapshot) {
        let mut guard = self.models.lock().unwrap_or_else(|e| e.into_inner());
        guard.clear();
        for (id, model) in snap.printers {
            guard.insert(id, learn::from_snap(model));
        }
    }

    pub fn preempt(&self, obs: Observation, actuator: &impl Actuator) -> Option<Session> {
        let forecast = self.forecast(&obs);
        if !forecast.should_preempt {
            return None;
        }
        let playbook = self.playbook.lock().unwrap_or_else(|e| e.into_inner()).clone();
        let model = {
            let guard = self.models.lock().unwrap_or_else(|e| e.into_inner());
            guard.get(&obs.printer_id).cloned().unwrap_or_default()
        };
        let plan = learn::preferred_plan(&playbook, &model, forecast.family, &obs.symptom);
        if plan.is_empty() {
            return None;
        }
        let mut session = Session {
            fault: format!("predicted {} risk", forecast.family_label),
            diagnosis: format!(
                "Local Naive Bayes on this edge saw {:.0}% risk after {} jobs ({} / hour {} / gap {}s). Heading it off before print.",
                forecast.risk * 100.0,
                forecast.samples,
                if obs.paper_size.is_empty() { "mixed stock" } else { &obs.paper_size },
                obs.hour,
                obs.gap_secs
            ),
            steps: vec![Step {
                kind: StepKind::Saw,
                detail: format!(
                    "Predicted {} on {} from local print pattern",
                    forecast.family_label, obs.printer_id
                ),
            }],
            actions: Vec::new(),
            recovered: false,
            unrecoverable_confidence: 0.04,
            phase: PHASE_PREDICTED,
        };
        let mut any_ok = false;
        for action in plan {
            session.actions.push(action.label().to_string());
            session.steps.push(Step {
                kind: StepKind::Action,
                detail: format!("Preempt {}", action.label()),
            });
            match actuator.apply(&obs.printer_id, action) {
                Ok(true) => {
                    any_ok = true;
                    remember_action(self, &obs.printer_id, action.label(), true);
                    session.steps.push(Step {
                        kind: StepKind::Outcome,
                        detail: format!("{} applied before the job reached the device", action.label()),
                    });
                }
                Ok(false) => {
                    remember_action(self, &obs.printer_id, action.label(), false);
                    session.steps.push(Step {
                        kind: StepKind::Outcome,
                        detail: format!("{} was skipped by local evidence", action.label()),
                    });
                }
                Err(err) => {
                    session.steps.push(Step {
                        kind: StepKind::Outcome,
                        detail: format!("{} failed: {err}", action.label()),
                    });
                }
            }
        }
        session.recovered = any_ok;
        if any_ok {
            session.steps.push(Step {
                kind: StepKind::Outcome,
                detail: "Pattern headed off. Printer stays in rotation.".into(),
            });
        }
        Some(session)
    }

    pub fn handle(&self, obs: Observation, actuator: &impl Actuator) -> Session {
        let symptom = obs.symptom.trim();
        let family = classify(symptom);
        let fault = display_fault(symptom, family);
        let mut session = Session {
            fault: fault.clone(),
            diagnosis: diagnosis_for(family, symptom),
            steps: Vec::new(),
            actions: Vec::new(),
            recovered: false,
            unrecoverable_confidence: 0.08,
            phase: PHASE_NOTICED,
        };
        session.steps.push(Step {
            kind: StepKind::Saw,
            detail: format!("Saw {} on {}", fault, obs.printer_id),
        });
        session.steps.push(Step {
            kind: StepKind::Diagnosis,
            detail: session.diagnosis.clone(),
        });

        if family == Family::Document {
            session.unrecoverable_confidence = 0.06;
            session.phase = PHASE_CLEARED;
            session.steps.push(Step {
                kind: StepKind::Outcome,
                detail: "Bad document dropped. Queue released. Printer is fine.".into(),
            });
            return session;
        }
        session.phase = PHASE_REMEDIATING;

        let prior_fails = self.prior_fails(&obs.printer_id, family);
        let playbook = self.playbook.lock().unwrap_or_else(|e| e.into_inner()).clone();
        let model = {
            let guard = self.models.lock().unwrap_or_else(|e| e.into_inner());
            guard.get(&obs.printer_id).cloned().unwrap_or_default()
        };
        let plan = learn::preferred_plan(&playbook, &model, family, symptom);
        for action in plan {
            session.actions.push(action.label().to_string());
            session.steps.push(Step {
                kind: StepKind::Action,
                detail: format!("Attempting {}", action.label()),
            });
            match actuator.apply(&obs.printer_id, action) {
                Ok(true) => {
                    session.recovered = true;
                    session.phase = PHASE_RECOVERED;
                    session.unrecoverable_confidence = 0.07;
                    session.steps.push(Step {
                        kind: StepKind::Outcome,
                        detail: format!("{} restored the printer", action.label()),
                    });
                    remember_action(self, &obs.printer_id, action.label(), true);
                    self.remember(&obs.printer_id, family, false);
                    self.observe(&obs, None);
                    return session;
                }
                Ok(false) => {
                    remember_action(self, &obs.printer_id, action.label(), false);
                    session.steps.push(Step {
                        kind: StepKind::Outcome,
                        detail: format!("{} did not clear the fault", action.label()),
                    });
                }
                Err(err) => {
                    session.steps.push(Step {
                        kind: StepKind::Outcome,
                        detail: format!("{} failed: {err}", action.label()),
                    });
                }
            }
        }

        let confidence = confidence_after_fail(family, prior_fails + 1);
        session.unrecoverable_confidence = confidence;
        session.phase = PHASE_FAILED;
        self.observe(&obs, Some(symptom));
        let pct = (confidence * 100.0).round();
        if confidence > ISOLATE_THRESHOLD {
            session.steps.push(Step {
                kind: StepKind::Outcome,
                detail: format!(
                    "Cannot recover this printer ({pct}% confidence). Isolate it."
                ),
            });
        } else {
            session.steps.push(Step {
                kind: StepKind::Outcome,
                detail: format!(
                    "Still below isolate threshold ({pct}% unrecoverable). Leave circuit closed."
                ),
            });
        }
        session
    }

    fn prior_fails(&self, printer_id: &str, family: Family) -> u32 {
        let guard = self.models.lock().unwrap_or_else(|e| e.into_inner());
        match guard.get(printer_id) {
            Some(model) if model.family == family => model.fails,
            _ => 0,
        }
    }

    fn remember(&self, printer_id: &str, family: Family, failed: bool) {
        let mut guard = self.models.lock().unwrap_or_else(|e| e.into_inner());
        let model = guard.entry(printer_id.to_string()).or_default();
        if failed {
            if model.family != family {
                model.family = family;
                model.fails = 0;
            }
            model.fails = model.fails.saturating_add(1);
            return;
        }
        model.fails = 0;
    }
}

fn remember_action(node: &Node, printer_id: &str, label: &str, ok: bool) {
    let mut guard = node.models.lock().unwrap_or_else(|e| e.into_inner());
    let model = guard.entry(printer_id.to_string()).or_default();
    learn::remember_action(model, label, ok);
}

fn unix_now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

pub(crate) fn family_key(family: Family) -> &'static str {
    match family {
        Family::Document => "document",
        Family::Media => "media",
        Family::Consumable => "consumable",
        Family::Jam => "jam",
        Family::Thermal => "thermal",
        Family::Connectivity => "connectivity",
        Family::Hardware => "hardware",
        Family::Unknown => "unknown",
    }
}

pub(crate) fn classify(symptom: &str) -> Family {
    let s = symptom.to_ascii_lowercase();
    if s.contains("malformed") || s.contains("pdf") || s.contains("rip") {
        return Family::Document;
    }
    if s.contains("circuit breaker") {
        return Family::Hardware;
    }
    if s.contains("radio") || s.contains("wifi") || s.contains("wi-fi") {
        return Family::Connectivity;
    }
    if s.contains("not responding") || s.contains("offline") {
        return Family::Hardware;
    }
    if s.contains("overheat") {
        return Family::Thermal;
    }
    if s.contains("jam") || s.contains("cutter") || s.contains("applicator") || s.contains("fuser")
    {
        return Family::Jam;
    }
    if s.contains("ribbon") || s.contains("toner") || s.contains("bin full") {
        return Family::Consumable;
    }
    if s.contains("paper")
        || s.contains("tray")
        || s.contains("stock")
        || s.contains("media")
        || s.contains("fanfold")
    {
        return Family::Media;
    }
    Family::Unknown
}

fn display_fault(symptom: &str, family: Family) -> String {
    let trimmed = symptom.trim();
    if !trimmed.is_empty() {
        return trimmed.to_string();
    }
    match family {
        Family::Document => "malformed document".into(),
        Family::Media => "media empty".into(),
        Family::Consumable => "consumable empty".into(),
        Family::Jam => "mechanical jam".into(),
        Family::Thermal => "printhead overheat".into(),
        Family::Connectivity => "radio drop".into(),
        Family::Hardware => "device not responding".into(),
        Family::Unknown => "unknown printer fault".into(),
    }
}

fn diagnosis_for(family: Family, symptom: &str) -> String {
    match family {
        Family::Document => {
            "RIP rejected the payload. This is a document fault, not a device fault.".into()
        }
        Family::Media => format!("Media path is empty ({symptom}). Reload the local tray or roll."),
        Family::Consumable => {
            format!("A replaceable supply is exhausted ({symptom}). Seat a spare if one is staged.")
        }
        Family::Jam => format!("Mechanical obstruction in the path ({symptom}). Clear and home."),
        Family::Thermal => "Printhead is over temperature. Cool, then retry the local channel.".into(),
        Family::Connectivity => "Wireless radio dropped. Reassociate on the local AP.".into(),
        Family::Hardware => {
            "Controller is not answering. Wake, then soft-reset before isolating.".into()
        }
        Family::Unknown => format!("Unclassified shop-floor fault ({symptom}). Try a soft reset."),
    }
}

pub(crate) fn plan_for(family: Family, symptom: &str) -> Vec<Action> {
    let s = symptom.to_ascii_lowercase();
    match family {
        Family::Document => vec![],
        Family::Media => vec![Action::ReloadMedia, Action::SoftReset],
        Family::Consumable if s.contains("bin") => {
            vec![Action::EmptyOutputBin, Action::SoftReset]
        }
        Family::Consumable => vec![Action::ReplaceRibbon, Action::SoftReset],
        Family::Jam if s.contains("cutter") => {
            vec![Action::ResetCutter, Action::ClearPaperPath]
        }
        Family::Jam => vec![Action::ClearPaperPath, Action::SoftReset],
        Family::Thermal => vec![Action::CoolPrinthead, Action::SoftReset],
        Family::Connectivity => vec![Action::ReconnectRadio, Action::WakeDevice],
        Family::Hardware => vec![Action::WakeDevice, Action::SoftReset],
        Family::Unknown => vec![Action::SoftReset],
    }
}

fn confidence_after_fail(family: Family, fails: u32) -> f64 {
    let (first, second, third) = match family {
        Family::Document => (0.06, 0.06, 0.06),
        Family::Media => (0.48, 0.78, 0.91),
        Family::Consumable => (0.52, 0.80, 0.90),
        Family::Jam => (0.72, 0.88, 0.94),
        Family::Thermal => (0.74, 0.89, 0.95),
        Family::Connectivity => (0.70, 0.88, 0.93),
        Family::Hardware => (0.72, 0.86, 0.98),
        Family::Unknown => (0.62, 0.84, 0.91),
    };
    match fails {
        0 | 1 => first,
        2 => second,
        _ => third,
    }
}
