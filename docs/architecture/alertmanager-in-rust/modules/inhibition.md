# Inhibition

## Responsibility

Decides whether an alert (the target) is muted because another alert (the source) is firing.

## Interface

```rust
pub struct Inhibitor;
impl Inhibitor {
    pub fn new(rules: Vec<InhibitRule>) -> Inhibitor;
    /// Adds or updates a possible source.
    pub fn observe(&self, alert: &Arc<Alert>);
    /// Removes alerts, unless a newer revision has been observed.
    pub fn remove(&self, alerts: &[Arc<Alert>]);
    /// The source that inhibits this alert, if any.
    pub fn inhibited_by(&self, target: &LabelSet, now: DateTime<Utc>) -> Option<Fingerprint>;
}
```

## Interactions

- Dispatch prepares source edits before taking the group lock, then applies them with the corresponding membership updates. Each flush pins the source index under that same lock. API and metrics reads also pin the index while holding the publication lock. Replacing one source with another in that batch leaves no gap in inhibition.
- Each alert query, metrics scrape and notification flush uses one snapshot of all source indexes for the entire suppression evaluation.
- Reload builds a new `Inhibitor` and seeds it with inherited firing alerts.

## Behavior

### Rule

A rule inhibits target T through source S if all of this is true:

1. S is firing at `now`.
2. S and T are different alerts.
3. The rule's expression is true for (source = S, target = T).
4. The expression is not true with the roles swapped.

Condition 4 prevents two alerts from muting each other so that nobody is notified. The original has the same protection for alerts that match both sides of a rule. Example: the rule `source.labels.cluster == target.labels.cluster` alone holds in both directions, so it never inhibits anything.

Cycles across several rules, or of three or more alerts, are not detected. The original does not detect them across rules either.

A source counts even if it is silenced or inhibited itself. Time intervals do not affect it. Because a missing label is equal to an empty one, `source.labels.cluster == target.labels.cluster` is true if neither alert has that label, like `equal` in the original. Add `has(source.labels.cluster)` to exclude this.

### Finding a source quickly

Each rule has an index of its possible sources: a map from the values of the join labels to a set of alerts ordered by fingerprint.

- `observe` puts an alert into the index of each rule whose source-only part is true for it. An entry is replaced only by a higher `revision`.
- `inhibited_by` goes through the rules in order. It checks the target-only part, looks up the entries for the target's join label values, and checks the entire forward expression and then condition 4 for each. The full check enforces one CEL budget across all conjuncts. It returns the first match.

A rule without join labels has a single entry list and compares the target with every possible source. At about half a microsecond per comparison, 1000 sources cost about half a millisecond per target. `config` warns about such rules.

The inhibitor evaluates source filters before taking a single write lock to apply all edits. A reader briefly holds the read lock to clone the snapshot handle. When an older snapshot is still in use, updates copy only affected indexes and buckets. Readers release the lock before evaluating targets or awaiting silence data. A runtime error in any part counts as false, except in condition 4: if the swapped expression fails, the source does not inhibit.
