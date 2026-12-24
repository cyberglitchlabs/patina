---
status: accepted
---

# The HDHomeRun guide is a daily snapshot that borrows Gracenote's channel ids

The second provider is SiliconDust's XMLTV API, chosen because it is free for HDHomeRun owners and documented. It differs from Gracenote in two ways that the design has to absorb.

**It answers with everything at once.** A provider says how it delivers (`Delivery::Windows` or `Delivery::Snapshot`). A snapshot has one stored state per lineup, under a fixed key in the year 9999 so the janitor's "windows long over" rule never drops it, and is due 20 to 28 hours after its last success. Slicing one download into six-hour windows was rejected: each window would charge the budget for a request that was never sent.

**It names stations its own way.** The master guide is keyed by an id made from the call sign, so before ingest a channel whose call sign Gracenote does not know takes the call sign of the Gracenote channel with the same number. Call sign goes first because the two disagree about some numbers. Only lineups that share a source are compared. Feeds list Gracenote's channels first and add only the numbers it lacks. Keying the merge on channel number instead was rejected: ids are persisted and Jellyfin's mappings hang off them (ADR 0001).

## Consequences

SiliconDust's data is reported to come from Gracenote too, so the cross-provider agreement signal stays at weight 0 and unconnected: two copies agreeing proves little.

Renaming depends on Gracenote's stored channel list, which the janitor drops after 30 days unseen. After an outage that long, HDHomeRun channels go back to their own names, and Jellyfin may need mapping again.

The XMLTV parser needs `roxmltree` at run time, not only in tests.
