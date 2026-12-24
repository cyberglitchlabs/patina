//! Master-guide ingest: how one provider's clean response gets into the
//! master guide.
//!
//! **The scheduler's interface is [`WindowIngest`]**: created once per tick,
//! fed one parsed window at a time, finished at the end of the tick. It
//! stores the response's channels ([`store_channels`]), checks its timeline,
//! and merges each listed channel with [`Ingest::channel`], and it owns the
//! tick's scoring inputs and hindsight-accuracy bookkeeping.
//!
//! [`Ingest::channel`] is the lower-level per-channel merge. It stays public
//! because tests drive it with a stub scorer and read the score-history rows
//! and hindsight samples it returns; production code goes through
//! [`WindowIngest`]. Given ONE provider's successful response for ONE channel,
//! it loads every stored slot the response could touch, plans the merge
//! (`merge::plan_merge`), applies it in one transaction, writes score history
//! for the slots it inserted or updated, and returns an [`Ingested`] outcome:
//! the counts, whether anything was stored, the score-history rows written and
//! the hindsight samples this response yields.
//!
//! What the caller does NOT need to know (it all lives here):
//!
//! * **The range rule.** The planner is only correct if it sees every slot
//!   the response could touch: the window plus every incoming programme's
//!   span (`existing_range`).
//! * **Slot ids.** Score history needs the id of every inserted slot;
//!   `Store::apply_merge` returns them (`MergeApplied`), so nothing is read
//!   back.
//! * **Matching.** Hindsight (spec 8.5) compares a provider's earlier
//!   listing of a slot with its later one. Which stored slot a new listing
//!   is "the same slot" as is the planner's answer (`MergePlan::matches`);
//!   there is no second matching rule here.
//!
//! **Fail closed.** Any store error returns `Err` and the outcome is lost
//! with it: no samples (a merge that was not stored must not count), no
//! feed-cache bump. The transaction in `apply_merge` means the guide is
//! unchanged. The caller treats the channel as a failed merge.
//!
//! **One at a time.** `Store::apply_merge` does not notice that the data
//! changed after the plan was computed. Callers must therefore never run
//! two `Ingest::channel` calls for the same channel at the same time.
//! [`WindowIngest::window`] takes `&mut self`, so the compiler enforces that
//! for everything that goes through it.

use jiff::{SignedDuration, Timestamp};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use anyhow::{Context, Result};

use crate::config::Weights;
use crate::merge::{
    Coverage, MergeStats, PlanMatch, Scorer, SlotFields, SlotWithObservations, plan_merge,
};
use crate::model::{
    CanonicalChannel, ChannelId, Observation, ProviderId, SlotId, canonical_channel,
};
use crate::provider::{ParsedWindow, ProviderChannel};
use crate::score::{
    AccuracySnapshot, TimelineReport, WeightedScorer, hindsight_sample, next_accuracy_row,
    timeline_integrity,
};
use crate::store::{AccuracyRow, ScoreHistoryRow, Store};

/// A hindsight sample is only taken when the stored observation is at least
/// this much older than the new one: comparing two fetches minutes apart
/// measures nothing (and the same data merged twice in one tick, from two
/// overlapping windows, must not count twice).
pub const HINDSIGHT_MIN_AGE: SignedDuration = SignedDuration::from_hours(1);

/// Further ahead than any provider lists.
const OWNED_HORIZON: SignedDuration = SignedDuration::from_hours(24 * 30);

/// Store the provider's channel list of one response (keyed by its own
/// channel ids, for matching and overrides) and the canonical channels its
/// slots will refer to. Returns the ids of the canonical channels the
/// response listed: exactly the channels that may then be ingested.
pub async fn store_channels(
    store: &dyn Store,
    provider: &ProviderId,
    lineup: &str,
    channels: &[ProviderChannel],
    now: Timestamp,
) -> Result<BTreeSet<ChannelId>> {
    store
        .provider_channels_upsert(provider, lineup, channels, now)
        .await
        .context("cannot store provider channels")?;
    let canonical: Vec<CanonicalChannel> = channels.iter().map(canonical_channel).collect();
    store
        .upsert_channels(&canonical)
        .await
        .context("cannot store canonical channels")?;
    Ok(canonical.into_iter().map(|c| c.id).collect())
}

/// One provider's SUCCESSFUL response (HTTP 200, parsed without error) for
/// one channel the response listed. A failed, skipped or unparseable
/// response, or a channel the response did not list, is never ingested:
/// it says nothing, so nothing may change.
#[derive(Debug, Clone)]
pub struct ChannelResponse<'a> {
    pub provider: &'a ProviderId,
    pub channel: &'a ChannelId,
    /// The time window the request asked for and the response answered.
    pub window: Range<Timestamp>,
    /// The response's programmes for this channel, each with its own
    /// `fetched_at`. May be empty (a listed channel with no programmes):
    /// then nothing changes.
    pub observations: &'a [Observation],
}

/// What ingesting one channel response did. Only returned when everything
/// was stored (or there was nothing to store).
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Ingested {
    /// What the merge changed (all zero when nothing changed).
    pub stats: MergeStats,
    /// True when a plan was written to the store (and the feed cache was
    /// told). False when the response changed nothing.
    pub applied: bool,
    /// Hindsight samples (spec 8.5), in the order of the response's
    /// observations. The caller folds them into the running averages; they
    /// are only handed out once the merge is stored, so a merge that fails
    /// and is retried can never count the same sample twice.
    pub samples: Vec<f64>,
    /// The score-history rows written: one per inserted or updated slot,
    /// none for unchanged ones. Empty when writing them failed (history is
    /// for later analysis only, so that is logged, not an error).
    pub history: Vec<ScoreHistoryRow>,
}

/// Everything ingest needs besides the response itself.
pub struct Ingest<'a> {
    pub store: &'a dyn Store,
    /// Ranks the observations. In production a `score::WeightedScorer` over
    /// the accuracy snapshot loaded once per tick.
    pub scorer: &'a (dyn Scorer + Sync),
    /// Shared with the XMLTV feed cache: bumped right after every
    /// successful apply, so a fresh merge is visible in the feeds at once
    /// instead of after the cache's TTL. `None` when no feeds are served.
    pub feed_generation: Option<&'a AtomicU64>,
}

impl Ingest<'_> {
    /// Merge one channel response into the master guide: load -> plan ->
    /// apply -> history, and the hindsight samples. See the module docs.
    /// `now` is the planning time (aired slots, `end <= now`, never change).
    pub async fn channel(&self, response: ChannelResponse<'_>, now: Timestamp) -> Result<Ingested> {
        let incoming = response.observations;
        if incoming.is_empty() {
            // Listed with no programmes: the plan would be empty (absence
            // changes nothing), so skip the reads.
            return Ok(Ingested::default());
        }
        let coverage = Coverage {
            provider: response.provider.clone(),
            channel: response.channel.clone(),
            window: response.window,
            // Only listed channels are ever ingested.
            channel_present: true,
        };

        let (mut from, mut to) = existing_range(&coverage, incoming);
        // A channel's owner also clears what others stored before its first
        // programme and beyond its last, everything that has not aired.
        if self.scorer.owns(&coverage.provider, &coverage.channel) {
            from = from.min(now);
            to = to.max(now + OWNED_HORIZON);
        }
        let existing = self
            .store
            .slots_with_observations(&coverage.channel, from, to)
            .await?;
        let plan = plan_merge(&existing, incoming, &coverage, self.scorer, now);

        // Computed now, but only handed out below, after the plan is stored.
        let samples = hindsight(&existing, &plan.matches, incoming, &coverage.provider, now);
        if plan.is_empty() {
            return Ok(Ingested {
                samples,
                ..Ingested::default()
            });
        }

        // Score history for every slot this plan updates, then (once the
        // store has given them ids) every slot it inserts.
        let row = |slot: SlotId, f: &SlotFields| ScoreHistoryRow {
            slot,
            provider: f.winner.clone(),
            channel: coverage.channel.clone(),
            scored_at: now,
            score: f.score,
            breakdown: f.breakdown.clone(),
        };
        let mut history: Vec<ScoreHistoryRow> =
            plan.updates.iter().map(|(id, f)| row(*id, f)).collect();
        let inserts: Vec<SlotFields> = plan.inserts.iter().map(|n| n.fields.clone()).collect();

        let applied = self.store.apply_merge(plan).await?;
        // Tell the feed cache its rendered bytes are out of date.
        if let Some(generation) = self.feed_generation {
            generation.fetch_add(1, Ordering::SeqCst);
        }
        // `inserted_ids[i]` is the id of `inserts[i]` (same order).
        history.extend(
            inserts
                .iter()
                .zip(&applied.inserted_ids)
                .map(|(f, id)| row(*id, f)),
        );
        if let Err(e) = self.store.score_history_append(&history).await {
            // History is for later analysis; losing a batch is not worth
            // failing the window (the merge itself is stored).
            tracing::warn!(channel = %coverage.channel.0, error = %format!("{e:#}"), "cannot store score history");
            history.clear();
        }
        Ok(Ingested {
            stats: applied.stats,
            applied: true,
            samples,
            history,
        })
    }
}

/// What ingesting one provider window did. See [`WindowIngest::window`].
#[derive(Debug, Clone, Default, PartialEq)]
pub struct WindowIngested {
    /// The response's gap/overlap check. `None` when the response's channels
    /// could not be stored, so the check was never reached.
    pub integrity: Option<TimelineReport>,
    /// True when every listed channel was stored (or had nothing to store).
    /// False when the channels could not be stored (then `integrity` is
    /// `None` and no merge was tried) and when any merge failed (then
    /// `integrity` is `Some`).
    pub stored: bool,
    /// What the merges changed, summed over the window's channels.
    pub stats: MergeStats,
    /// Channels whose merge failed in the store (logged; retried later).
    pub merge_errors: usize,
}

/// Window ingest: one tick's worth of putting provider windows into the master
/// guide. Created once per tick with [`WindowIngest::begin`], fed one clean
/// window at a time with [`WindowIngest::window`], and closed with
/// [`WindowIngest::finish`].
///
/// It owns the tick's scoring inputs (loaded once) and the hindsight-accuracy
/// bookkeeping: averages are updated in memory as merges are stored and
/// written in one batch by `finish`. Callers see none of that, only the
/// outcome of each window.
///
/// `window` takes `&mut self`, so two windows can never be ingested at the
/// same time, which `Store::apply_merge` relies on (see [`Ingest`]).
#[must_use = "call `finish` at the end of the tick, or the hindsight averages are lost"]
pub struct WindowIngest {
    store: Arc<dyn Store>,
    feed_generation: Option<Arc<AtomicU64>>,
    /// Built once per tick over the accuracy/reliability rows loaded in
    /// `begin` (not per slot or per channel).
    scorer: WeightedScorer,
    /// Hindsight averages, updated in memory during the tick; `dirty` says
    /// which rows `finish` has to write.
    accuracy: BTreeMap<(ProviderId, ChannelId), AccuracyRow>,
    dirty: BTreeSet<(ProviderId, ChannelId)>,
    /// False when the stored averages could not be read: no hindsight is
    /// kept this tick, so fresh averages never replace stored ones.
    accuracy_loaded: bool,
    channels_seen: BTreeSet<ChannelId>,
}

impl WindowIngest {
    /// Load the scoring inputs. If a table cannot be read the scorer uses
    /// neutral values for it (each table falls back on its own); merging
    /// still works. If the accuracy table cannot be read, this tick also
    /// keeps no hindsight, so the stored averages are never overwritten.
    pub async fn begin(
        store: Arc<dyn Store>,
        weights: &Weights,
        feed_generation: Option<Arc<AtomicU64>>,
    ) -> Self {
        let (acc_rows, accuracy_loaded) = match store.provider_accuracy_load_all().await {
            Ok(rows) => (rows, true),
            Err(e) => {
                tracing::warn!(error = %format!("{e:#}"), "cannot load accuracy; using neutral values and keeping stored averages");
                (Vec::new(), false)
            }
        };
        let rel_rows = store
            .provider_reliability_load_all()
            .await
            .unwrap_or_else(|e| {
                tracing::warn!(error = %format!("{e:#}"), "cannot load reliability; using neutral values");
                Vec::new()
            });
        let snapshot = AccuracySnapshot::from_rows(&acc_rows, &rel_rows);
        WindowIngest {
            store,
            feed_generation,
            scorer: WeightedScorer::new(weights.clone(), Arc::new(snapshot)),
            accuracy: acc_rows
                .into_iter()
                .map(|r| ((r.provider.clone(), r.channel.clone()), r))
                .collect(),
            dirty: BTreeSet::new(),
            accuracy_loaded,
            channels_seen: BTreeSet::new(),
        }
    }

    /// The providers that only fill gaps next to the others (see `merge`).
    pub fn with_fallbacks(mut self, fallbacks: HashSet<ProviderId>) -> Self {
        self.scorer = self.scorer.with_fallbacks(fallbacks);
        self
    }

    /// The channels only one provider may list (see `merge`).
    pub fn set_owners(&mut self, owners: HashMap<ChannelId, ProviderId>) {
        self.scorer.set_owners(owners);
    }

    /// Put one clean response into the master guide, in this order: store
    /// the channels it lists, check its timeline, then merge each listed
    /// channel, one after the other. Channels the response does not list get
    /// no coverage. A merge that fails leaves the master unchanged for that
    /// channel and the others carry on; only a stored merge feeds hindsight.
    ///
    /// What the check and the stored flag mean for the provider's
    /// reliability and the window's state is the ledger's call.
    pub async fn window(
        &mut self,
        provider: &ProviderId,
        lineup: &str,
        window: Range<Timestamp>,
        parsed: &ParsedWindow,
        now: Timestamp,
    ) -> WindowIngested {
        let mut out = WindowIngested::default();

        // (1) Channels: the provider's own list (for matching and overrides)
        // and the canonical channels that slots refer to.
        let listed = match store_channels(
            self.store.as_ref(),
            provider,
            lineup,
            &parsed.channels,
            now,
        )
        .await
        {
            Ok(listed) => listed,
            Err(e) => {
                tracing::warn!(provider = %provider.0, error = %format!("{e:#}"), "cannot store channels");
                return out;
            }
        };

        // (2) Response quality, once per response. Gaps or overlaps beyond
        // the limits count against the provider's reliability, but the data
        // is still merged: holes are not contradictions, and the merge never
        // lets a response make the guide worse.
        out.integrity = Some(timeline_integrity(&parsed.observations));

        // (3) Merge, channel by channel. Only channels this response lists
        // are ingested: channels seen in earlier responses but absent from
        // this one get no coverage.
        let mut by_channel: BTreeMap<ChannelId, Vec<Observation>> = BTreeMap::new();
        for o in &parsed.observations {
            by_channel
                .entry(o.channel.clone())
                .or_default()
                .push(o.clone());
        }
        out.stored = true;
        for channel in listed {
            self.channels_seen.insert(channel.clone());
            let incoming = by_channel.remove(&channel).unwrap_or_default();
            let guide = Ingest {
                store: self.store.as_ref(),
                scorer: &self.scorer,
                feed_generation: self.feed_generation.as_deref(),
            };
            let response = ChannelResponse {
                provider,
                channel: &channel,
                window: window.clone(),
                observations: &incoming,
            };
            match guide.channel(response, now).await {
                Ok(done) => {
                    // The merge is stored: now the hindsight samples count.
                    self.commit_samples(provider, &channel, &done.samples, now);
                    out.stats.inserted += done.stats.inserted;
                    out.stats.updated += done.stats.updated;
                    out.stats.removed += done.stats.removed;
                    out.stats.unchanged += done.stats.unchanged;
                }
                Err(e) => {
                    tracing::warn!(provider = %provider.0, channel = %channel.0, error = %format!("{e:#}"), "merge failed; master unchanged for this channel");
                    out.merge_errors += 1;
                    out.stored = false;
                }
            }
        }
        out
    }

    /// Write the hindsight averages changed during the tick (one write per
    /// provider and channel), unless the stored averages could not be read
    /// in `begin`. Returns how many distinct channels the tick's
    /// responses listed.
    pub async fn finish(self) -> usize {
        if !self.accuracy_loaded {
            tracing::warn!("stored accuracy could not be read; this tick's hindsight is not saved");
            return self.channels_seen.len();
        }
        for key in &self.dirty {
            if let Some(row) = self.accuracy.get(key)
                && let Err(e) = self.store.provider_accuracy_upsert(row).await
            {
                tracing::warn!(provider = %key.0.0, channel = %key.1.0, error = %format!("{e:#}"), "cannot store hindsight accuracy");
            }
        }
        self.channels_seen.len()
    }

    /// Fold one channel's hindsight samples into the in-memory averages.
    /// Called only with the samples of a successful `Ingest::channel`.
    fn commit_samples(
        &mut self,
        provider: &ProviderId,
        channel: &ChannelId,
        samples: &[f64],
        now: Timestamp,
    ) {
        if !self.accuracy_loaded {
            return;
        }
        let key = (provider.clone(), channel.clone());
        for &sample in samples {
            let row = next_accuracy_row(self.accuracy.get(&key), provider, channel, sample, now);
            self.accuracy.insert(key.clone(), row);
            self.dirty.insert(key.clone());
        }
    }
}

/// The time range `slots_with_observations` must be asked for before
/// planning: everything the window or any incoming observation touches. The
/// plan is only correct if every slot that could match is passed in.
fn existing_range(coverage: &Coverage, incoming: &[Observation]) -> (Timestamp, Timestamp) {
    let mut from = coverage.window.start;
    let mut to = coverage.window.end;
    for o in incoming {
        from = from.min(o.start);
        to = to.max(o.end);
    }
    (from, to)
}

/// Hindsight samples (spec 8.5): the same provider's earlier listing of a
/// slot compared with this later one, closer to air time. For every
/// incoming observation the planner matched to an existing slot (each slot
/// takes at most one, so each is used once): only when the slot has not
/// started yet (`start > now`), the provider has a stored observation of
/// it, and that one is at least `HINDSIGHT_MIN_AGE` older. In incoming
/// order. The new listing is the one exactly as the provider sent it.
fn hindsight(
    existing: &[SlotWithObservations],
    matches: &[PlanMatch],
    incoming: &[Observation],
    provider: &ProviderId,
    now: Timestamp,
) -> Vec<f64> {
    matches
        .iter()
        .filter_map(|m| {
            let slot = existing.iter().find(|s| s.slot.id == m.slot)?;
            if slot.slot.start <= now {
                return None; // on air or over: nothing left to forecast
            }
            let stored = slot
                .observations
                .iter()
                .find(|o| &o.observation.provider == provider)?;
            let new = &incoming[m.incoming];
            (new.fetched_at - stored.observation.fetched_at >= HINDSIGHT_MIN_AGE)
                .then(|| hindsight_sample(&stored.observation, new))
        })
        .collect()
}
