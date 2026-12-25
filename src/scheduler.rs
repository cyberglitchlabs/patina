//! The tiered refresh scheduler: decides which provider windows are due,
//! fetches them through the ONE shared fetch layer, and merges every clean
//! response into the master guide.
//!
//! Its two jobs, in order of importance:
//!
//! 1. **Be a good neighbor.** Never cause a request that is not needed:
//!    a window is only asked for when its data is old enough (tiering,
//!    below), the "last success" of every window is stored so a restart does
//!    not re-fetch everything, and all the hard limits (daily budget,
//!    backoff, circuit breaker, bad-window memory, raw cache) live in the
//!    fetch layer, which the scheduler simply asks. The scheduler never
//!    builds its own HTTP client.
//! 2. **Never make the served guide worse.** Only a successful, cleanly
//!    parsed response reaches the master guide (the `ingest` module, which
//!    plans and stores the merge). A failed fetch, a skipped fetch or a
//!    response that could not be parsed changes no slot at all.
//!
//! **Windows.** Guide data is fetched in 6-hour windows aligned to the UTC
//! 6-hour grid (00:00, 06:00, 12:00, 18:00 UTC), from the window containing
//! "now" up to `now + horizon_days`.
//!
//! **Tiering (spec 4.13).** A window starting within the next 24 hours is
//! due when its last success is 3 hours old (or it never succeeded); a later
//! window when it is 24 hours old (`ledger::is_due` has the full rule).
//! Nearer windows go first, so a short budget is spent on the data that
//! matters most. A window that failed stays due and is asked for again at
//! most once per tick; whether a request is actually sent is up to the
//! fetch layer (backoff, circuit, budget).
//!
//! **One window, step by step.** For every due window, nearest first:
//! skip it if its lineup is in a bad-window hold; ask the fetch layer;
//! sort the outcome (`ledger::classify`); hand a usable answer to
//! `ingest::WindowIngest` (channels, timeline check, then a merge per listed
//! channel); record the quality check; ask the window ledger what it all means
//! (`ledger::decide`); then apply that decision: provider reliability,
//! window state, tick counters, the lineup's streak and hold, and logs. All
//! the RULES live in `ledger` (pure, table-tested); this module only does
//! the I/O.
//!
//! **One task.** The scheduler runs as a single task and handles windows and
//! channels one after the other. That matters: `Store::apply_merge` does not
//! detect that the data changed since a plan was computed, so the steps
//! load -> plan -> apply for a channel (all inside `Ingest::channel`) must
//! never interleave with another plan for the same channel. Doing everything
//! sequentially guarantees it, and `WindowIngest::window` takes `&mut self`.
//!
//! **Hindsight accuracy** is `WindowIngest`'s business: it is collected as
//! merges are stored and written in one batch when the tick finishes.

use jiff::{SignedDuration, Timestamp};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::AtomicU64;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio_util::sync::CancellationToken;

use crate::channels::align::align;
use crate::clock::Clock;
use crate::config::{LineupCfg, MAX_HORIZON_DAYS, Weights};
use crate::disagree::{self, GuideCheck};
use crate::fetch::FetchLayer;
use crate::ingest::{WindowIngest, WindowIngested};
use crate::ledger::{
    self, Attempt, Classified, Decision, LineupRun, Reliability, SavedWindow, Tally, WindowWrite,
};
use crate::metrics::Metrics;
use crate::model::{ChannelId, Observation, ProviderId, canonical_id};
use crate::provider::{Delivery, ParsedWindow, ProviderChannel};
use crate::score::TimelineReport;
use crate::store::{Store, WindowState};

/// Length of one fetch window (the only `timespan` proven to work).
pub const WINDOW: SignedDuration = SignedDuration::from_hours(6);

/// The key a snapshot guide's state and raw responses are stored under, in
/// place of a window start. Far in the future, so the janitor (which drops
/// state of windows that are long over) keeps it.
pub fn snapshot_key() -> Timestamp {
    Timestamp::from_second(253_370_764_800).expect("year 9999 is in range")
}

/// A provider the scheduler drives, and the lineups configured for it.
#[derive(Debug, Clone)]
pub struct ProviderRef {
    pub id: ProviderId,
    pub lineups: Vec<LineupCfg>,
}

/// Everything the scheduler needs. The fetch layer is shared (one per
/// process, built in `main`).
pub struct SchedulerDeps {
    pub store: Arc<dyn Store>,
    pub fetch: Arc<FetchLayer>,
    pub providers: Vec<ProviderRef>,
    pub horizon_days: u32,
    pub weights: Weights,
    /// Pause between two ticks in `run` (60 s in production).
    pub tick_interval: Duration,
    /// Shared with the XMLTV feed cache: bumped after every successful
    /// `apply_merge`, so a fresh merge is visible in the feeds at once
    /// instead of after the cache's TTL. `None` when no feeds are served.
    pub feed_generation: Option<Arc<AtomicU64>>,
}

/// Why windows were not fetched in a tick, by reason.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SkipCounts {
    /// Today's request budget is used up (no request sent).
    pub budget_exhausted: usize,
    /// The circuit breaker is open (no request sent).
    pub circuit_open: usize,
    /// Backing off (no request sent), or the provider answered 429 just
    /// now (a request was sent; counted once as a reliability failure).
    pub rate_limited: usize,
    /// The window answered HTTP 400 recently (no request sent).
    pub known_bad_window: usize,
    /// The window answered HTTP 400 just now.
    pub bad_window: usize,
    /// Not asked: its lineup is in a bad-window hold after repeated 400s
    /// (`ledger::BAD_WINDOW_HOLD`).
    pub halted: usize,
    /// The store failed at one of the fetch layer's gates, so no request
    /// was sent (fail closed). Not held against the provider.
    pub store_unavailable: usize,
}

/// What one tick did.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct TickReport {
    /// Windows that were due (and so asked for, unless halted or cancelled).
    pub windows_due: usize,
    /// Fresh responses from the provider.
    pub fetched: usize,
    /// Answers served from the raw cache (no request sent).
    pub from_cache: usize,
    pub skipped: SkipCounts,
    /// Requests that failed (5xx, 403, timeout, redirect, ...) or whose
    /// body could not be parsed.
    pub failed: usize,
    /// The part of `failed` that were parse failures.
    pub parse_failed: usize,
    pub slots_inserted: usize,
    pub slots_updated: usize,
    pub slots_removed: usize,
    /// Distinct channels listed by this tick's successful responses.
    pub channels_seen: usize,
    /// Channels whose merge failed in the store (logged; retried later).
    pub merge_errors: usize,
    /// Lineups whose sweep stopped after repeated HTTP 400s (a bad-window
    /// hold started in this tick).
    pub lineup_halted_bad_windows: Vec<(ProviderId, String)>,
    /// Gap/overlap check of the last successful response.
    pub last_integrity: Option<TimelineReport>,
    /// The tick stopped early because shutdown was requested.
    pub cancelled: bool,
}

impl TickReport {
    /// Add one window to the counter the ledger named.
    fn count(&mut self, tally: Tally) {
        match tally {
            Tally::Fetched => self.fetched += 1,
            Tally::FromCache => self.from_cache += 1,
            Tally::BudgetExhausted => self.skipped.budget_exhausted += 1,
            Tally::CircuitOpen => self.skipped.circuit_open += 1,
            Tally::RateLimited => self.skipped.rate_limited += 1,
            Tally::KnownBadWindow => self.skipped.known_bad_window += 1,
            Tally::BadWindow => self.skipped.bad_window += 1,
            Tally::StoreUnavailable => self.skipped.store_unavailable += 1,
            Tally::Halted => self.skipped.halted += 1,
            Tally::Failed => self.failed += 1,
            Tally::ParseFailed => {
                self.failed += 1;
                self.parse_failed += 1;
            }
        }
    }
}

/// The latest response-quality check per provider, for `/status`.
#[derive(Debug, Clone, PartialEq)]
pub struct ResponseQuality {
    pub lineup: String,
    pub window_start: Timestamp,
    pub checked_at: Timestamp,
    pub integrity: TimelineReport,
    /// False when the gaps or overlaps exceeded the limits (then it was
    /// counted as a reliability failure).
    pub acceptable: bool,
}

pub struct Scheduler {
    store: Arc<dyn Store>,
    fetch: Arc<FetchLayer>,
    providers: Vec<ProviderRef>,
    horizon_days: u32,
    weights: Weights,
    tick_interval: Duration,
    feed_generation: Option<Arc<AtomicU64>>,
    clock: Arc<dyn Clock>,
    /// Shared with the HTTP status handler (see [`SchedulerStatus`]).
    status: Arc<SchedulerStatus>,
    /// Counters for `/metrics`; `None` in tests that do not need them.
    metrics: Option<Arc<Metrics>>,
    /// See [`Scheduler::with_companions`].
    companions: Option<HashMap<String, HashSet<String>>>,
    /// See [`Scheduler::with_exclusive_channels`].
    exclusive: HashMap<ProviderId, Vec<String>>,
}

/// What the scheduler has observed, shared (behind an `Arc`) with the HTTP
/// status handler, because `Scheduler::run` consumes the scheduler itself.
/// One plain mutex around all of it, held only briefly and never across
/// `.await`, so [`snapshot`](Self::snapshot) shows one moment.
#[derive(Default)]
pub struct SchedulerStatus {
    inner: Mutex<Observed>,
}

#[derive(Default)]
struct Observed {
    quality: BTreeMap<ProviderId, ResponseQuality>,
    last_tick: Option<(Timestamp, TickReport)>,
    /// Each lineup's 400-streak and bad-window hold, keyed by (provider,
    /// lineup name). Kept in memory only, on purpose: after a restart the
    /// hold is gone, which costs at most the 3 requests that set it again
    /// (`ledger::BAD_WINDOW_STREAK_LIMIT`). Here (not on `Scheduler`) so
    /// `/status` can show the active holds.
    lineups: BTreeMap<(ProviderId, String), LineupRun>,
    guide_check: Option<GuideCheck>,
}

/// What `/status` shows of the scheduler, all read at the same moment.
#[derive(Debug, Clone, PartialEq)]
pub struct StatusSnapshot {
    /// The latest response-quality check for each provider.
    pub quality: BTreeMap<ProviderId, ResponseQuality>,
    /// When the latest finished tick ended and what it did; `None` before
    /// the first tick finished.
    pub last_tick: Option<(Timestamp, TickReport)>,
    /// The bad-window holds active at the snapshot time: per provider,
    /// (lineup name, hold end), in lineup-name order. Ended holds are left
    /// out even before the next tick forgets them.
    pub holds: BTreeMap<ProviderId, Vec<(String, Timestamp)>>,
    /// The latest comparison of the providers' guides; `None` while there
    /// are no two guides to compare.
    pub guide_check: Option<GuideCheck>,
}

impl SchedulerStatus {
    /// The lock, also after a panic elsewhere poisoned it: the data is plain
    /// values, so `/status` keeps working instead of panicking forever.
    fn state(&self) -> std::sync::MutexGuard<'_, Observed> {
        self.inner.lock().unwrap_or_else(|e| {
            tracing::warn!("scheduler status lock was poisoned by a panic; carrying on");
            e.into_inner()
        })
    }

    /// Everything `/status` shows of the scheduler, as of `now`.
    pub fn snapshot(&self, now: Timestamp) -> StatusSnapshot {
        let st = self.state();
        let mut holds: BTreeMap<ProviderId, Vec<(String, Timestamp)>> = BTreeMap::new();
        for ((provider, lineup), run) in &st.lineups {
            if let Some(until) = run.held_until(now) {
                holds
                    .entry(provider.clone())
                    .or_default()
                    .push((lineup.clone(), until));
            }
        }
        StatusSnapshot {
            quality: st.quality.clone(),
            last_tick: st.last_tick.clone(),
            holds,
            guide_check: st.guide_check.clone(),
        }
    }

    /// Remember a provider's latest response-quality check.
    fn record_quality(&self, provider: ProviderId, quality: ResponseQuality) {
        self.state().quality.insert(provider, quality);
    }

    /// Remember that a tick finished at `at` and what it did.
    fn record_tick(&self, at: Timestamp, report: TickReport) {
        self.state().last_tick = Some((at, report));
    }

    /// One lineup's streak and hold (the default when it has none).
    fn lineup(&self, key: &(ProviderId, String)) -> LineupRun {
        self.state().lineups.get(key).copied().unwrap_or_default()
    }

    fn set_lineup(&self, key: (ProviderId, String), run: LineupRun) {
        let mut st = self.state();
        if run == LineupRun::default() {
            st.lineups.remove(&key); // nothing to remember
        } else {
            st.lineups.insert(key, run);
        }
    }

    /// Begin a tick: streaks restart at 0, ended holds are forgotten (see
    /// `LineupRun::start_tick`). Holds that are still on stay, also when
    /// the tick is cancelled.
    fn start_tick(&self, now: Timestamp) {
        let mut st = self.state();
        for run in st.lineups.values_mut() {
            *run = run.start_tick(now);
        }
        st.lineups.retain(|_, run| *run != LineupRun::default());
    }
}

/// From the first start to the last end of a response: what a snapshot
/// covered. Empty (at `now`) when it holds no programmes.
fn span(observations: &[Observation], now: Timestamp) -> std::ops::Range<Timestamp> {
    let start = observations.iter().map(|o| o.start).min().unwrap_or(now);
    let end = observations.iter().map(|o| o.end).max().unwrap_or(start);
    start..end
}

/// Start of the 6-hour grid window containing `t`.
pub fn window_floor(t: Timestamp) -> Timestamp {
    let len = WINDOW.as_secs();
    // div_euclid rounds towards minus infinity, also for times before 1970.
    let start = crate::clock::floor_second(t).div_euclid(len) * len;
    Timestamp::from_second(start).expect("grid start is in range")
}

/// `now + horizon_days`, without any chance of a panic: the config already
/// limits the value to `MAX_HORIZON_DAYS`, but this clamps it again and
/// saturates at the latest representable time, so no value can crash a
/// tick or a feed request.
pub fn horizon_end(now: Timestamp, horizon_days: u32) -> Timestamp {
    let days = horizon_days.min(MAX_HORIZON_DAYS);
    now.checked_add(SignedDuration::from_hours(24 * i64::from(days)))
        .unwrap_or(Timestamp::MAX)
}

/// Every window of the horizon: from the one containing `now`, while the
/// window starts before `now + horizon_days`, in time order.
pub fn horizon_windows(now: Timestamp, horizon_days: u32) -> Vec<Timestamp> {
    let end = horizon_end(now, horizon_days);
    let mut out = Vec::new();
    let mut w = window_floor(now);
    while w < end {
        out.push(w);
        // Stop at the end of representable time instead of panicking.
        match w.checked_add(WINDOW) {
            Ok(next) => w = next,
            Err(_) => break,
        }
    }
    out
}

impl Scheduler {
    pub fn new(deps: SchedulerDeps, clock: Arc<dyn Clock>) -> Self {
        Scheduler {
            store: deps.store,
            fetch: deps.fetch,
            providers: deps.providers,
            horizon_days: deps.horizon_days,
            weights: deps.weights,
            tick_interval: deps.tick_interval,
            feed_generation: deps.feed_generation,
            clock,
            status: Arc::new(SchedulerStatus::default()),
            metrics: None,
            companions: None,
            exclusive: HashMap::new(),
        }
    }

    /// Count dropped events in `metrics` from now on.
    pub fn with_metrics(mut self, metrics: Arc<Metrics>) -> Self {
        self.metrics = Some(metrics);
        self
    }

    /// Which lineups share a source with each lineup. A provider that
    /// borrows channel ids then only borrows from those, never from a lineup
    /// of some other place. Without this, from every lineup.
    pub fn with_companions(mut self, companions: HashMap<String, HashSet<String>>) -> Self {
        self.companions = Some(companions);
        self
    }

    /// Channel numbers that only the given (borrowing) provider may list.
    pub fn with_exclusive_channels(mut self, exclusive: HashMap<ProviderId, Vec<String>>) -> Self {
        self.exclusive = exclusive;
        self
    }

    /// A handle for `/status` that stays valid after `run` consumes `self`.
    pub fn status_handle(&self) -> Arc<SchedulerStatus> {
        self.status.clone()
    }

    /// The latest response-quality check for each provider.
    pub fn response_quality(&self) -> BTreeMap<ProviderId, ResponseQuality> {
        self.status.state().quality.clone()
    }

    /// One full pass: decide which windows are due, fetch, parse, merge.
    pub async fn tick(&self) -> TickReport {
        self.tick_until(None).await
    }

    /// Tick, then wait `tick_interval`, until `shutdown` is cancelled. A tick
    /// is never started after cancellation. A running tick checks for
    /// cancellation only between windows, so a window's merges are always
    /// finished (never cancelled half-way through applying a plan).
    pub async fn run(self, shutdown: CancellationToken) {
        let interval =
            SignedDuration::try_from(self.tick_interval).unwrap_or(SignedDuration::from_secs(60));
        loop {
            if shutdown.is_cancelled() {
                break;
            }
            let r = self.tick_until(Some(&shutdown)).await;
            if r.fetched + r.failed > 0 {
                tracing::info!(report = ?r, "scheduler tick");
            } else {
                tracing::debug!(report = ?r, "scheduler tick");
            }
            let next = self.clock.now() + interval;
            // Abandoning the wait is safe: dropping a sleep loses nothing.
            tokio::select! {
                _ = shutdown.cancelled() => break,
                _ = self.clock.sleep_until(next) => {}
            }
        }
        tracing::info!("scheduler stopped");
    }

    async fn tick_until(&self, shutdown: Option<&CancellationToken>) -> TickReport {
        let mut report = TickReport::default();
        let now = self.clock.now();

        // Window ingest: scoring inputs are loaded once per tick, and the
        // hindsight bookkeeping is written once at the end.
        let mut ingest = WindowIngest::begin(
            self.store.clone(),
            &self.weights,
            self.feed_generation.clone(),
        )
        .await
        // A provider that borrows channel ids is also a fallback: its
        // listings only fill what the others leave empty.
        .with_fallbacks(
            self.providers
                .iter()
                .filter(|p| self.fetch.borrows_channel_ids(&p.id))
                .map(|p| p.id.clone())
                .collect(),
        );

        // Which windows are due, for every provider lineup.
        let due = self.due_windows(now).await;
        report.windows_due = due.len();

        self.status.start_tick(now);

        for (w, pi, li) in due {
            // Only between windows: a window's merges always finish.
            if shutdown.is_some_and(|t| t.is_cancelled()) {
                report.cancelled = true;
                break;
            }
            let p = &self.providers[pi];
            let lineup = &p.lineups[li];
            let key = (p.id.clone(), lineup.name.clone());
            let run = self.status.lineup(&key);
            if run.held_until(self.clock.now()).is_some() {
                report.count(Tally::Halted);
                continue;
            }

            let outcome = self.fetch.fetch(&p.id, lineup, w).await;
            let now = self.clock.now();
            let attempt = match ledger::classify(outcome) {
                Classified::Settled(attempt) => attempt,
                Classified::Usable { mut parsed, fresh } => {
                    if fresh && let Some(m) = &self.metrics {
                        // Only fresh responses: a cached answer was counted
                        // when it was fetched, and would be counted again.
                        m.dropped(&parsed.dropped);
                    }
                    let covered = match self.fetch.delivery(&p.id) {
                        Delivery::Windows => w..w + WINDOW,
                        Delivery::Snapshot => span(&parsed.observations, now),
                    };
                    let ready = async {
                        self.align_channels(&p.id, &lineup.name, &mut parsed)
                            .await?;
                        self.owners(&p.id, &parsed).await
                    };
                    let done = match ready.await {
                        Ok(owners) => {
                            ingest.set_owners(owners);
                            ingest
                                .window(&p.id, &lineup.name, covered.clone(), &parsed, now)
                                .await
                        }
                        // Without the other providers' channels the ids would
                        // be wrong, so nothing is stored; retried later.
                        Err(e) => {
                            tracing::warn!(provider = %p.id.0, error = %format!("{e:#}"), "cannot read provider channels; not storing this response");
                            WindowIngested::default()
                        }
                    };
                    report.slots_inserted += done.stats.inserted;
                    report.slots_updated += done.stats.updated;
                    report.slots_removed += done.stats.removed;
                    report.merge_errors += done.merge_errors;
                    if let Some(integrity) = done.integrity {
                        self.record_quality(p, lineup, covered.start, now, integrity, &mut report);
                    }
                    let (integrity, stored) = (done.integrity, done.stored);
                    Attempt::Answered {
                        fresh,
                        integrity,
                        stored,
                    }
                }
            };
            let decision = ledger::decide(run, &attempt, now);
            self.apply(p, lineup, w, now, decision, &mut report).await;
        }

        report.channels_seen = ingest.finish().await;
        self.status.record_tick(self.clock.now(), report.clone());
        // Also on the first tick after a start, when nothing may be due.
        let unchecked = self.status.state().guide_check.is_none();
        if !report.cancelled && (report.fetched > 0 || unchecked) {
            self.check_guides().await;
        }
        report
    }

    /// Compare the stored guides of every provider that borrows channel ids
    /// with those of the authoritative ones (see `disagree`), and warn about
    /// channels that newly disagree. Reads only the store: no requests.
    async fn check_guides(&self) {
        let now = self.clock.now();
        let mut check = None;
        for p in &self.providers {
            if !self.fetch.borrows_channel_ids(&p.id)
                || self.fetch.delivery(&p.id) != Delivery::Snapshot
            {
                continue;
            }
            for lineup in &p.lineups {
                match self.check_lineup(&p.id, lineup, now).await {
                    Ok(None) => {}
                    Ok(Some((compared, channels))) => {
                        let all = check.get_or_insert_with(|| GuideCheck {
                            checked_at: now,
                            channels_compared: 0,
                            channels: Vec::new(),
                        });
                        all.channels_compared += compared;
                        all.channels.extend(channels);
                    }
                    Err(e) => {
                        tracing::warn!(provider = %p.id.0, error = %format!("{e:#}"), "cannot compare the guides");
                        return;
                    }
                }
            }
        }
        let before = std::mem::replace(&mut self.status.state().guide_check, check.clone());
        let known: HashSet<&ChannelId> = before
            .iter()
            .flat_map(GuideCheck::open)
            .map(|c| &c.id)
            .collect();
        let new: Vec<&str> = check
            .iter()
            .flat_map(GuideCheck::open)
            .filter(|c| !known.contains(&c.id))
            .map(|c| c.number.as_str())
            .collect();
        if !new.is_empty() {
            tracing::warn!(
                channels = %new.join(", "),
                "the guide providers never agree on these channels, so one of them may be wrong; /status shows what each lists"
            );
        }
    }

    /// `None` when this lineup has no recent guide to compare.
    async fn check_lineup(
        &self,
        provider: &ProviderId,
        lineup: &LineupCfg,
        now: Timestamp,
    ) -> anyhow::Result<Option<(usize, Vec<disagree::Disagreement>)>> {
        let stored = self
            .fetch
            .stored(provider, lineup, snapshot_key(), disagree::MAX_AGE)
            .await;
        let Some(mut guide) = stored else {
            return Ok(None);
        };
        self.align_channels(provider, &lineup.name, &mut guide)
            .await?;
        let owners = self.owners(provider, &guide).await?;
        // The part of the guide the other providers may have windows for.
        let covered = span(&guide.observations, now);
        let from = covered.start.max(now - WINDOW * 8);
        let until = covered.end.min(horizon_end(now, self.horizon_days));

        let (mut compared, mut channels) = (0, Vec::new());
        for (id, lineups) in self.reference_lineups(&lineup.name) {
            let mut reference = Vec::new();
            for l in lineups {
                let mut w = window_floor(from);
                while w < until {
                    if let Some(parsed) = self.fetch.stored(id, l, w, disagree::MAX_AGE).await {
                        reference.extend(parsed.observations);
                    }
                    w += WINDOW;
                }
            }
            let (n, found) = disagree::compare(&guide, &reference, now);
            compared += n;
            channels.extend(found);
        }
        for c in &mut channels {
            c.exclusive_to = owners.get(&c.id).cloned();
        }
        Ok(Some((compared, channels)))
    }

    /// Give a borrowing provider's channels the ids of the authoritative
    /// providers' channels. A no-op for authoritative providers.
    async fn align_channels(
        &self,
        provider: &ProviderId,
        lineup: &str,
        parsed: &mut ParsedWindow,
    ) -> anyhow::Result<()> {
        if !self.fetch.borrows_channel_ids(provider) {
            return Ok(());
        }
        let reference = self.reference_channels(lineup).await?;
        let exclusive = self.exclusive.get(provider).map(Vec::as_slice);
        align(parsed, &reference, exclusive.unwrap_or_default());
        Ok(())
    }

    /// The authoritative providers' channels for one borrowing lineup.
    async fn reference_channels(&self, lineup: &str) -> anyhow::Result<Vec<ProviderChannel>> {
        let mut reference = Vec::new();
        for (id, lineups) in self.reference_lineups(lineup) {
            for l in lineups {
                reference.extend(self.store.provider_channels_list(id, &l.name).await?);
            }
        }
        Ok(reference)
    }

    /// The authoritative providers, each with its lineups that share a
    /// source with one borrowing lineup.
    fn reference_lineups(&self, lineup: &str) -> Vec<(&ProviderId, Vec<&LineupCfg>)> {
        let shared = |l: &&LineupCfg| {
            self.companions
                .as_ref()
                .is_none_or(|c| c.get(lineup).is_some_and(|s| s.contains(&l.name)))
        };
        self.providers
            .iter()
            .filter(|p| !self.fetch.borrows_channel_ids(&p.id))
            .map(|p| (&p.id, p.lineups.iter().filter(shared).collect()))
            .collect()
    }

    /// The stations that only one provider may list: those at its exclusive
    /// numbers, once it has listed that number itself (so a number it does
    /// not carry never loses its guide). `provider`'s response is `parsed`,
    /// which is not stored yet.
    async fn owners(
        &self,
        provider: &ProviderId,
        parsed: &ParsedWindow,
    ) -> anyhow::Result<HashMap<ChannelId, ProviderId>> {
        let mut owners = HashMap::new();
        for p in &self.providers {
            let Some(numbers) = self.exclusive.get(&p.id) else {
                continue;
            };
            for l in &p.lineups {
                let mut own = self.store.provider_channels_list(&p.id, &l.name).await?;
                if &p.id == provider {
                    own.extend(parsed.channels.iter().cloned());
                }
                for r in self.reference_channels(&l.name).await? {
                    let number = r.number.trim();
                    if numbers.iter().any(|n| n.trim() == number)
                        && own.iter().any(|c| c.number.trim() == number)
                    {
                        owners.insert(canonical_id(&r.call_sign), p.id.clone());
                    }
                }
            }
        }
        Ok(owners)
    }

    /// Carry out what the ledger decided for one window: the lineup's
    /// streak and hold, the tick counters, the provider's reliability and
    /// the window's stored state. Store errors are logged, never fatal.
    async fn apply(
        &self,
        p: &ProviderRef,
        lineup: &LineupCfg,
        window_start: Timestamp,
        now: Timestamp,
        d: Decision,
        report: &mut TickReport,
    ) {
        self.status
            .set_lineup((p.id.clone(), lineup.name.clone()), d.lineup);
        report.count(d.tally);
        if let Some(until) = d.hold_started {
            // Logged once per hold: while it lasts, this lineup's windows
            // are skipped before they reach the fetch layer.
            tracing::warn!(
                provider = %p.id.0,
                lineup = %lineup.name,
                bad_windows = d.lineup.streak,
                until = %until,
                "provider rejected several windows in a row; leaving this lineup alone until the hold ends"
            );
            report
                .lineup_halted_bad_windows
                .push((p.id.clone(), lineup.name.clone()));
        }
        match d.reliability {
            Reliability::Nothing => {}
            Reliability::Success => self.record_reliability(&p.id, true, now).await,
            Reliability::Failure => self.record_reliability(&p.id, false, now).await,
        }
        self.write_window(&p.id, lineup, window_start, &d.window, now)
            .await;
    }

    /// Due windows of every provider lineup, nearest first, as
    /// (window start, provider index, lineup index).
    async fn due_windows(&self, now: Timestamp) -> Vec<(Timestamp, usize, usize)> {
        let windows = horizon_windows(now, self.horizon_days);
        let (Some(&first), Some(&last)) = (windows.first(), windows.last()) else {
            return Vec::new();
        };
        let mut due = Vec::new();
        for (pi, p) in self.providers.iter().enumerate() {
            let delivery = self.fetch.delivery(&p.id);
            for (li, lineup) in p.lineups.iter().enumerate() {
                if delivery == Delivery::Snapshot {
                    if self.snapshot_due(p, lineup, now).await {
                        due.push((snapshot_key(), pi, li));
                    }
                    continue;
                }
                let states = match self
                    .store
                    .window_state_range(&p.id, &lineup.name, first, last + WINDOW)
                    .await
                {
                    Ok(s) => s,
                    Err(e) => {
                        // Without the saved state fresh windows cannot be told
                        // from stale ones; fetching all of them could become
                        // a request storm, so this lineup waits a tick.
                        tracing::warn!(provider = %p.id.0, lineup = %lineup.name, error = %format!("{e:#}"), "cannot read window state; not fetching this lineup");
                        continue;
                    }
                };
                let mut by_start: HashMap<Timestamp, WindowState> = HashMap::new();
                for mut st in states {
                    // Times in the future mean the clock jumped backwards
                    // (or was wrong when they were written): store them
                    // clamped to now (see `ledger::clamp_future`).
                    st = self.clamp_saved(p, lineup, st, now).await;
                    by_start.insert(st.window_start, st);
                }
                for &w in &windows {
                    if ledger::is_due(w, now, by_start.get(&w)) {
                        due.push((w, pi, li));
                    }
                }
            }
        }
        // Nearest first; the sort is stable, so provider/lineup order holds.
        // A snapshot sorts with the current window, after it for a provider
        // that borrows channel ids: on a first start the providers it borrows
        // from have then stored their channels already.
        let current = window_floor(now);
        due.sort_by_key(|&(w, pi, _)| {
            let borrows = self.fetch.borrows_channel_ids(&self.providers[pi].id);
            (if w == snapshot_key() { current } else { w }, borrows)
        });
        due
    }

    /// Whether a snapshot provider's lineup is due. A state that cannot be
    /// read means "not now", as for windows.
    async fn snapshot_due(&self, p: &ProviderRef, lineup: &LineupCfg, now: Timestamp) -> bool {
        match self
            .store
            .window_state_get(&p.id, &lineup.name, snapshot_key())
            .await
        {
            Ok(None) => true,
            Ok(Some(st)) => {
                let st = self.clamp_saved(p, lineup, st, now).await;
                ledger::is_snapshot_due(now, Some(&st))
            }
            Err(e) => {
                tracing::warn!(provider = %p.id.0, lineup = %lineup.name, error = %format!("{e:#}"), "cannot read window state; not fetching this lineup");
                false
            }
        }
    }

    /// Times in the future mean the clock jumped backwards (or was wrong
    /// when they were written): store them clamped to now (see
    /// `ledger::clamp_future`).
    async fn clamp_saved(
        &self,
        p: &ProviderRef,
        lineup: &LineupCfg,
        st: WindowState,
        now: Timestamp,
    ) -> WindowState {
        let Some(fixed) = ledger::clamp_future(&st, now) else {
            return st;
        };
        tracing::warn!(provider = %p.id.0, lineup = %lineup.name, window = %st.window_start, "window state lies in the future; treating it as now");
        if let Err(e) = self
            .store
            .window_state_put(&p.id, &lineup.name, &fixed)
            .await
        {
            tracing::warn!(provider = %p.id.0, error = %format!("{e:#}"), "cannot save window state");
        }
        fixed
    }

    /// Remember the response's gap/overlap check for `/status`. Gaps or
    /// overlaps beyond the limits count against the provider's reliability
    /// (the ledger records that); the data is merged either way.
    fn record_quality(
        &self,
        p: &ProviderRef,
        lineup: &LineupCfg,
        window_start: Timestamp,
        now: Timestamp,
        integrity: TimelineReport,
        report: &mut TickReport,
    ) {
        let acceptable = ledger::acceptable(&integrity);
        tracing::debug!(provider = %p.id.0, lineup = %lineup.name, window = %window_start, ?integrity, acceptable, "response timeline check");
        self.status.record_quality(
            p.id.clone(),
            ResponseQuality {
                lineup: lineup.name.clone(),
                window_start,
                checked_at: now,
                integrity,
                acceptable,
            },
        );
        report.last_integrity = Some(integrity);
    }

    async fn record_reliability(&self, provider: &ProviderId, success: bool, at: Timestamp) {
        if let Err(e) = self
            .store
            .provider_reliability_record(provider, success, at)
            .await
        {
            tracing::warn!(provider = %provider.0, error = %format!("{e:#}"), "cannot record reliability");
        }
    }

    /// Store the window row the ledger asked for. Reads the saved state
    /// first only when the row needs it (a failure keeps the previous last
    /// success); if that read fails, nothing is written.
    async fn write_window(
        &self,
        provider: &ProviderId,
        lineup: &LineupCfg,
        window_start: Timestamp,
        write: &WindowWrite,
        now: Timestamp,
    ) {
        // Holds the row read from the store, so `saved` can borrow it.
        let read: Option<WindowState>;
        let saved = if !write.needs_saved_state() {
            SavedWindow::Absent // not looked at by `row`
        } else {
            match self
                .store
                .window_state_get(provider, &lineup.name, window_start)
                .await
            {
                Ok(row) => {
                    read = row;
                    read.as_ref()
                        .map_or(SavedWindow::Absent, SavedWindow::Present)
                }
                Err(e) => {
                    tracing::warn!(provider = %provider.0, lineup = %lineup.name, window = %window_start, error = %format!("{e:#}"), "cannot read window state; not updating it");
                    SavedWindow::Unreadable
                }
            }
        };
        let Some(row) = write.row(window_start, saved, now) else {
            return;
        };
        if let Err(e) = self
            .store
            .window_state_put(provider, &lineup.name, &row)
            .await
        {
            tracing::warn!(provider = %provider.0, error = %format!("{e:#}"), "cannot save window state");
        }
    }
}

#[cfg(test)]
mod status_tests {
    use super::*;
    use crate::ledger::BAD_WINDOW_HOLD;

    fn at(h: i8) -> Timestamp {
        jiff::civil::datetime(2026, 11, 1, h, 0, 0, 0)
            .in_tz("UTC")
            .unwrap()
            .timestamp()
    }

    fn quality(checked_at: Timestamp) -> ResponseQuality {
        ResponseQuality {
            lineup: "ota".into(),
            window_start: checked_at,
            checked_at,
            integrity: TimelineReport::default(),
            acceptable: true,
        }
    }

    fn held(until: Timestamp) -> LineupRun {
        LineupRun {
            streak: 3,
            hold_until: Some(until),
        }
    }

    fn key(provider: &str, lineup: &str) -> (ProviderId, String) {
        (ProviderId(provider.into()), lineup.into())
    }

    #[test]
    fn a_fresh_status_has_nothing_to_show() {
        let snap = SchedulerStatus::default().snapshot(at(12));
        assert!(snap.quality.is_empty() && snap.last_tick.is_none() && snap.holds.is_empty());
    }

    #[test]
    fn the_snapshot_carries_the_recorded_tick_and_quality_together() {
        let status = SchedulerStatus::default();
        let report = TickReport {
            fetched: 2,
            ..TickReport::default()
        };
        status.record_quality(ProviderId("a".into()), quality(at(11)));
        status.record_tick(at(12), report.clone());

        let snap = status.snapshot(at(12));
        assert_eq!(snap.last_tick, Some((at(12), report)));
        assert_eq!(snap.quality[&ProviderId("a".into())], quality(at(11)));
    }

    #[test]
    fn holds_list_active_ones_per_provider_in_lineup_name_order() {
        let status = SchedulerStatus::default();
        let until = at(12) + BAD_WINDOW_HOLD;
        status.set_lineup(key("a", "zzz"), held(until));
        status.set_lineup(key("a", "ota"), held(until));
        status.set_lineup(key("b", "ota"), held(at(11)));

        let holds = status.snapshot(at(12)).holds;
        let names: Vec<_> = holds[&ProviderId("a".into())]
            .iter()
            .map(|(lineup, _)| lineup.as_str())
            .collect();
        assert_eq!(names, ["ota", "zzz"]);
        assert!(
            !holds.contains_key(&ProviderId("b".into())),
            "an ended hold is left out"
        );
    }

    #[test]
    fn starting_a_tick_keeps_active_holds_and_forgets_ended_ones() {
        let status = SchedulerStatus::default();
        status.set_lineup(key("a", "live"), held(at(12) + BAD_WINDOW_HOLD));
        status.set_lineup(key("a", "over"), held(at(11)));

        status.start_tick(at(12));

        let holds = status.snapshot(at(12)).holds;
        assert_eq!(holds[&ProviderId("a".into())].len(), 1);
        assert_eq!(
            status.lineup(&key("a", "live")).streak,
            0,
            "streak restarts"
        );
        assert_eq!(status.lineup(&key("a", "over")), LineupRun::default());
    }
}
