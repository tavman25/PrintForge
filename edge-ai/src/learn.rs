use crate::{family_key, plan_for, Action, Family, Observation};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

pub const MIN_SAMPLES: u32 = 6;
pub const PREEMPT_THRESHOLD: f64 = 0.20;

const CLASS_N: usize = 8;
const FEAT_N: usize = 4;

#[derive(Clone, Default, Serialize, Deserialize)]
pub struct PlaybookHint {
    pub family: String,
    pub prefer_action: String,
    pub weight: f64,
    #[serde(default)]
    pub accepted: bool,
    #[serde(default)]
    pub reason: String,
}

#[derive(Clone, Default, Serialize, Deserialize)]
pub struct Playbook {
    pub hints: Vec<PlaybookHint>,
}

#[derive(Clone, Default, Serialize, Deserialize)]
pub struct Snapshot {
    pub printers: HashMap<String, PrinterSnap>,
}

#[derive(Clone, Default, Serialize, Deserialize)]
pub struct PrinterSnap {
    pub family: String,
    pub fails: u32,
    pub last_unix: i64,
    pub jobs: u32,
    pub faults: u32,
    pub class_n: [u32; CLASS_N],
    pub bins: HashMap<u8, Bin>,
    pub feat_class: HashMap<u16, [u32; CLASS_N]>,
    pub action_ok: HashMap<String, (u32, u32)>,
}

#[derive(Clone, Default, Serialize, Deserialize)]
pub struct Bin {
    pub jobs: u32,
    pub faults: u32,
    pub family: [u32; CLASS_N],
}

#[derive(Clone, Default)]
pub struct PrinterModel {
    pub family: Family,
    pub fails: u32,
    pub last_unix: i64,
    pub jobs: u32,
    pub faults: u32,
    pub class_n: [u32; CLASS_N],
    pub bins: HashMap<u8, Bin>,
    pub feat_class: HashMap<u16, [u32; CLASS_N]>,
    pub action_ok: HashMap<String, (u32, u32)>,
}

#[derive(Clone, Debug)]
pub struct Forecast {
    pub(crate) family: Family,
    pub family_label: String,
    pub risk: f64,
    pub samples: u32,
    pub should_preempt: bool,
}

pub fn features(obs: &Observation) -> [u8; FEAT_N] {
    [
        hour_bucket(obs.hour),
        paper_bin(&obs.paper_size),
        copies_bin(obs.copies),
        gap_bin(obs.gap_secs),
    ]
}

pub fn feature_key(feats: [u8; FEAT_N]) -> u8 {
    (feats[0] & 0x3) | ((feats[1] & 0x3) << 2) | ((feats[2] & 0x3) << 4) | ((feats[3] & 0x3) << 6)
}

pub fn observe(model: &mut PrinterModel, obs: &Observation, family: Option<Family>) {
    let feats = features(obs);
    let key = feature_key(feats);
    let class = match family {
        None => 0,
        Some(fam) => family_idx(fam),
    };
    model.jobs = model.jobs.saturating_add(1);
    model.class_n[class] = model.class_n[class].saturating_add(1);
    let bin = model.bins.entry(key).or_default();
    bin.jobs = bin.jobs.saturating_add(1);
    bin.family[class] = bin.family[class].saturating_add(1);
    if class != 0 {
        model.faults = model.faults.saturating_add(1);
        bin.faults = bin.faults.saturating_add(1);
        model.family = family.unwrap_or(Family::Unknown);
        model.fails = model.fails.saturating_add(1);
    } else {
        model.fails = 0;
    }
    for (i, bucket) in feats.iter().enumerate() {
        let feat_key = ((i as u16) << 8) | u16::from(*bucket);
        let row = model.feat_class.entry(feat_key).or_insert([0; CLASS_N]);
        row[class] = row[class].saturating_add(1);
    }
}

pub fn remember_action(model: &mut PrinterModel, label: &str, ok: bool) {
    let entry = model.action_ok.entry(label.to_string()).or_insert((0, 0));
    entry.1 = entry.1.saturating_add(1);
    if ok {
        entry.0 = entry.0.saturating_add(1);
    }
}

pub fn forecast(model: &PrinterModel, obs: &Observation) -> Forecast {
    let feats = features(obs);
    let key = feature_key(feats);
    let bin = model.bins.get(&key).cloned().unwrap_or_default();
    let mut risk = 0.0;
    if bin.jobs >= MIN_SAMPLES {
        risk = bin.faults as f64 / bin.jobs as f64;
    }
    let nb = naive_bayes(model, feats);
    if model.jobs >= MIN_SAMPLES {
        let nb_risk = 1.0 - nb[0];
        if nb_risk > risk {
            risk = (risk + nb_risk) / 2.0;
        }
    }
    if model.jobs >= MIN_SAMPLES {
        risk = risk.max(model.faults as f64 / model.jobs as f64);
    }
    if model.fails >= 1 && obs.gap_secs < 90 {
        risk = risk.max(0.26);
    }
    let family = if model.fails >= 1 {
        model.family
    } else {
        argmax_family(&bin.family, &nb)
    };
    let should = (bin.jobs >= MIN_SAMPLES && risk >= PREEMPT_THRESHOLD)
        || (model.jobs >= MIN_SAMPLES && risk >= PREEMPT_THRESHOLD)
        || (model.fails >= 1 && obs.gap_secs < 90 && family != Family::Unknown && family != Family::Document);
    Forecast {
        family,
        family_label: family_key(family).into(),
        risk,
        samples: model.jobs.max(bin.jobs),
        should_preempt: should && family != Family::Document && family != Family::Unknown,
    }
}

pub fn preferred_plan(playbook: &Playbook, model: &PrinterModel, family: Family, symptom: &str) -> Vec<Action> {
    let mut plan = plan_for(family, symptom);
    let key = family_key(family);
    let Some(hint) = playbook
        .hints
        .iter()
        .find(|h| h.accepted && h.family == key)
    else {
        return plan;
    };
    if let Some(idx) = plan.iter().position(|a| a.label() == hint.prefer_action) {
        let preferred = plan.remove(idx);
        plan.insert(0, preferred);
    }
    let _ = model;
    plan
}

pub fn apply_playbook(playbook: Playbook, models: &HashMap<String, PrinterModel>) -> Playbook {
    let mut out = playbook;
    for hint in &mut out.hints {
        let mut ok = 0;
        let mut n = 0;
        for model in models.values() {
            if let Some((good, total)) = model.action_ok.get(&hint.prefer_action) {
                ok += *good;
                n += *total;
            }
        }
        if n >= 5 && (ok as f64 / n as f64) < 0.25 {
            hint.accepted = false;
            hint.reason = format!(
                "ignored: local evidence {ok}/{n} for {}",
                hint.prefer_action
            );
        } else {
            hint.accepted = true;
            hint.reason = if n == 0 {
                "accepted: no local contradiction yet".into()
            } else {
                format!("accepted: local evidence {ok}/{n}")
            };
        }
    }
    out
}

pub fn to_snap(model: &PrinterModel) -> PrinterSnap {
    PrinterSnap {
        family: family_key(model.family).into(),
        fails: model.fails,
        last_unix: model.last_unix,
        jobs: model.jobs,
        faults: model.faults,
        class_n: model.class_n,
        bins: model.bins.clone(),
        feat_class: model.feat_class.clone(),
        action_ok: model.action_ok.clone(),
    }
}

pub fn from_snap(snap: PrinterSnap) -> PrinterModel {
    PrinterModel {
        family: family_from_key(&snap.family),
        fails: snap.fails,
        last_unix: snap.last_unix,
        jobs: snap.jobs,
        faults: snap.faults,
        class_n: snap.class_n,
        bins: snap.bins,
        feat_class: snap.feat_class,
        action_ok: snap.action_ok,
    }
}

fn naive_bayes(model: &PrinterModel, feats: [u8; FEAT_N]) -> [f64; CLASS_N] {
    let total: u32 = model.class_n.iter().sum::<u32>() + CLASS_N as u32;
    let mut scores = [0.0; CLASS_N];
    let mut sum = 0.0;
    for c in 0..CLASS_N {
        let mut p = (model.class_n[c] + 1) as f64 / total as f64;
        for (i, bucket) in feats.iter().enumerate() {
            let feat_key = ((i as u16) << 8) | u16::from(*bucket);
            let row = model.feat_class.get(&feat_key).copied().unwrap_or([0; CLASS_N]);
            let denom = model.class_n[c] + 4;
            p *= (row[c] + 1) as f64 / denom as f64;
        }
        scores[c] = p;
        sum += p;
    }
    if sum > 0.0 {
        for score in &mut scores {
            *score /= sum;
        }
    }
    scores
}

fn argmax_family(bin: &[u32; CLASS_N], nb: &[f64; CLASS_N]) -> Family {
    let mut best = 1;
    let mut best_v = -1.0;
    for i in 1..CLASS_N {
        let v = bin[i] as f64 + nb[i] * 10.0;
        if v > best_v {
            best_v = v;
            best = i;
        }
    }
    idx_family(best)
}

fn family_from_key(s: &str) -> Family {
    match s {
        "media" => Family::Media,
        "consumable" => Family::Consumable,
        "jam" => Family::Jam,
        "thermal" => Family::Thermal,
        "connectivity" => Family::Connectivity,
        "hardware" => Family::Hardware,
        "document" => Family::Document,
        _ => Family::Unknown,
    }
}

fn family_idx(family: Family) -> usize {
    match family {
        Family::Document => 0,
        Family::Media => 1,
        Family::Consumable => 2,
        Family::Jam => 3,
        Family::Thermal => 4,
        Family::Connectivity => 5,
        Family::Hardware => 6,
        Family::Unknown => 7,
    }
}

fn idx_family(i: usize) -> Family {
    match i {
        1 => Family::Media,
        2 => Family::Consumable,
        3 => Family::Jam,
        4 => Family::Thermal,
        5 => Family::Connectivity,
        6 => Family::Hardware,
        _ => Family::Unknown,
    }
}

fn hour_bucket(hour: u8) -> u8 {
    match hour {
        0..=5 => 0,
        6..=11 => 1,
        12..=17 => 2,
        _ => 3,
    }
}

fn paper_bin(paper: &str) -> u8 {
    let s = paper.to_ascii_lowercase();
    if s.contains("4x6") || s.contains("2x1") || s.contains("label") {
        0
    } else if s.contains("tabloid") {
        1
    } else if s.contains("letter") || s.contains("a4") {
        2
    } else {
        3
    }
}

fn copies_bin(copies: u32) -> u8 {
    match copies {
        0 | 1 => 0,
        2 | 3 => 1,
        _ => 2,
    }
}

fn gap_bin(gap: u32) -> u8 {
    if gap < 45 {
        0
    } else if gap > 480 {
        2
    } else {
        1
    }
}
