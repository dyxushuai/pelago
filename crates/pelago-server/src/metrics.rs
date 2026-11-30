//! Prometheus text exposition format (`0.0.4`) renderer for [`NodeMetrics`].

use std::fmt::Write;

use pelago_node::NodeMetrics;

/// Standard Prometheus text exposition format 0.0.4 media type.
pub(crate) const PROMETHEUS_CONTENT_TYPE: &str = "text/plain; version=0.0.4; charset=utf-8";

fn write_gauge(out: &mut String, name: &str, help: &str, val: impl std::fmt::Display) {
    let _ = writeln!(out, "# HELP {name} {help}");
    let _ = writeln!(out, "# TYPE {name} gauge");
    let _ = writeln!(out, "{name} {val}");
}

fn write_counter(out: &mut String, name: &str, help: &str, val: u64) {
    let _ = writeln!(out, "# HELP {name} {help}");
    let _ = writeln!(out, "# TYPE {name} counter");
    let _ = writeln!(out, "{name} {val}");
}

/// Renders `m` in Prometheus text exposition format (`0.0.4`).
#[must_use]
pub(crate) fn render_prometheus(m: &NodeMetrics) -> String {
    let mut out = String::with_capacity(8192);

    let _ = writeln!(out, "# HELP pelago_node_info Static cluster and member identifiers.");
    let _ = writeln!(out, "# TYPE pelago_node_info gauge");
    let _ = writeln!(
        out,
        "pelago_node_info{{cluster_id=\"{:016x}\",member_id=\"{:016x}\"}} 1",
        m.cluster_id, m.member_id
    );
    let _ = writeln!(
        out,
        "# HELP pelago_node_leader_info Current preferred consensus leader ID (0000000000000000 when fenced or unknown)."
    );
    let _ = writeln!(out, "# TYPE pelago_node_leader_info gauge");
    let _ = writeln!(out, "pelago_node_leader_info{{leader_id=\"{:016x}\"}} 1", m.leader_id);

    write_gauge(
        &mut out,
        "pelago_node_is_leader",
        "1 if this node is currently the preferred consensus leader and not fenced, else 0.",
        u8::from(m.is_leader),
    );
    write_gauge(
        &mut out,
        "pelago_node_is_learner",
        "1 if this node is currently a non-voting learner/observer, else 0.",
        u8::from(m.is_learner),
    );
    write_gauge(
        &mut out,
        "pelago_node_fenced",
        "1 if this node fenced itself after a storage failure, else 0.",
        u8::from(m.fenced),
    );
    write_gauge(
        &mut out,
        "pelago_node_members",
        "Number of voting members in the active consensus epoch.",
        m.member_count,
    );
    write_gauge(
        &mut out,
        "pelago_node_pending_writes",
        "In-flight write proposals awaiting consensus commit.",
        m.pending_writes,
    );
    write_gauge(
        &mut out,
        "pelago_node_pending_reads",
        "In-flight linearizable read barriers awaiting quorum.",
        m.pending_reads,
    );

    write_gauge(&mut out, "pelago_mvcc_revision", "Current global MVCC revision.", m.revision);
    write_gauge(
        &mut out,
        "pelago_mvcc_compacted_revision",
        "Highest compacted MVCC revision (0 if never compacted).",
        m.compacted_revision,
    );
    write_gauge(
        &mut out,
        "pelago_mvcc_db_size_bytes",
        "Approximate in-memory MVCC storage size in bytes.",
        m.db_size_bytes,
    );
    write_gauge(
        &mut out,
        "pelago_mvcc_quota_backend_bytes",
        "Configured MVCC backend quota in bytes (0 if disabled).",
        m.quota_backend_bytes,
    );
    write_gauge(
        &mut out,
        "pelago_mvcc_active_leases",
        "Number of currently active MVCC leases.",
        m.active_leases,
    );
    write_gauge(
        &mut out,
        "pelago_mvcc_active_alarms",
        "Number of active alarms (replicated plus local fencing).",
        m.active_alarms,
    );
    write_gauge(
        &mut out,
        "pelago_mvcc_nospace_alarm",
        "1 if a NOSPACE alarm is currently active, else 0.",
        u8::from(m.nospace_alarm),
    );
    write_gauge(
        &mut out,
        "pelago_watch_active_watchers",
        "Number of active watch subscriptions across all streams.",
        m.active_watches,
    );

    let c = &m.consensus;
    write_gauge(
        &mut out,
        "pelago_consensus_commit_index",
        "Consensus commit index (decided slot count).",
        m.commit_index,
    );
    write_gauge(
        &mut out,
        "pelago_consensus_applied_index",
        "Highest applied consensus slot count.",
        m.applied_index,
    );
    write_gauge(
        &mut out,
        "pelago_consensus_epoch",
        "Membership epoch in force at the applied prefix.",
        c.epoch,
    );
    write_gauge(
        &mut out,
        "pelago_consensus_leader_position",
        "This replica's position in the active leader order (0 means preferred leader).",
        c.leader_position,
    );
    write_gauge(
        &mut out,
        "pelago_consensus_in_flight_slots",
        "Active adaptive pipeline in-flight slot limit.",
        c.in_flight_slots,
    );
    write_gauge(
        &mut out,
        "pelago_consensus_retained_slots",
        "Decided slots currently retained in consensus memory.",
        c.retained_slots,
    );
    write_gauge(
        &mut out,
        "pelago_consensus_live_registers",
        "Active recorder registers held in consensus memory.",
        c.live_registers,
    );

    write_counter(
        &mut out,
        "pelago_consensus_slots_decided_total",
        "Total slots learned as decided by this replica.",
        c.slots_decided,
    );
    write_counter(
        &mut out,
        "pelago_consensus_fast_path_decisions_total",
        "Total decisions reached by this replica's proposers on the leader fast path.",
        c.fast_path_decisions,
    );
    write_counter(
        &mut out,
        "pelago_consensus_retransmits_total",
        "Total consensus record-request retransmissions.",
        c.retransmits,
    );
    write_counter(
        &mut out,
        "pelago_consensus_catch_up_retries_total",
        "Total bulk catch-up retries.",
        c.catch_up_retries,
    );
    write_counter(
        &mut out,
        "pelago_consensus_forwarded_total",
        "Total entry batches forwarded to the preferred leader.",
        c.forwarded,
    );
    write_counter(
        &mut out,
        "pelago_consensus_hedged_total",
        "Total own entries proposed directly via hedging.",
        c.hedged,
    );
    write_counter(
        &mut out,
        "pelago_consensus_hedges_at_bound_total",
        "Total hedges triggered at the 4 * hedge_max bound.",
        c.hedges_at_bound,
    );
    write_counter(
        &mut out,
        "pelago_consensus_forward_resends_total",
        "Total unacknowledged forward resends.",
        c.forward_resends,
    );
    write_counter(
        &mut out,
        "pelago_consensus_forward_resent_bytes_total",
        "Total bytes resent across forward resends.",
        c.forward_resent_bytes,
    );
    write_counter(
        &mut out,
        "pelago_consensus_stepped_aside_total",
        "Total times this replica stepped aside due to slow local disk persistence.",
        c.stepped_aside,
    );
    write_counter(
        &mut out,
        "pelago_consensus_suspicions_total",
        "Total times this replica suspected its forwarding target of being silent.",
        c.suspicions,
    );
    write_counter(
        &mut out,
        "pelago_consensus_placement_moves_total",
        "Total leader-order placement moves proposed by this replica.",
        c.placement_moves,
    );
    write_counter(
        &mut out,
        "pelago_consensus_data_sent_total",
        "Total decoupled data batches sent by this replica as origin.",
        c.data_sent,
    );
    write_counter(
        &mut out,
        "pelago_consensus_fetches_total",
        "Total decoupled content fetches issued by this replica.",
        c.fetches,
    );
    write_counter(
        &mut out,
        "pelago_consensus_fetch_retries_total",
        "Total content fetch retries.",
        c.fetch_retries,
    );
    write_counter(
        &mut out,
        "pelago_consensus_fetches_served_total",
        "Total content fetches served to peers.",
        c.fetches_served,
    );
    write_counter(
        &mut out,
        "pelago_consensus_parked_requests_total",
        "Total record requests parked waiting for referenced content.",
        c.parked_requests,
    );
    write_counter(
        &mut out,
        "pelago_consensus_pipeline_adjustments_total",
        "Total times the online pipeline tuner changed in_flight_slots.",
        c.pipeline_adjustments,
    );
    write_counter(
        &mut out,
        "pelago_consensus_messages_rejected_total",
        "Total invalid or non-member peer messages rejected.",
        c.messages_rejected,
    );
    write_counter(
        &mut out,
        "pelago_consensus_corrupt_batches_total",
        "Total decided batches whose entries failed to decode.",
        c.corrupt_batches,
    );

    out
}

#[cfg(test)]
mod tests {
    use std::collections::{HashMap, HashSet};

    use pelago_node::{ConsensusMetrics, NodeMetrics};

    use super::render_prometheus;

    #[test]
    fn renders_valid_unique_prometheus_exposition() {
        let mut consensus = ConsensusMetrics::default();
        consensus.messages_rejected = 1;
        consensus.retransmits = 2;
        consensus.catch_up_retries = 3;
        consensus.slots_decided = 4;
        consensus.fast_path_decisions = 5;
        consensus.corrupt_batches = 6;
        consensus.forwarded = 7;
        consensus.hedged = 8;
        consensus.hedges_at_bound = 9;
        consensus.forward_resends = 10;
        consensus.forward_resent_bytes = (1u64 << 63) + 11;
        consensus.stepped_aside = 12;
        consensus.retained_slots = 13;
        consensus.live_registers = 14;
        consensus.suspicions = 15;
        consensus.placement_moves = 16;
        consensus.epoch = 17;
        consensus.leader_position = 18;
        consensus.data_sent = 19;
        consensus.fetches = 20;
        consensus.fetch_retries = 21;
        consensus.fetches_served = 22;
        consensus.parked_requests = 23;
        consensus.in_flight_slots = 24;
        consensus.pipeline_adjustments = 25;

        let sample = NodeMetrics {
            cluster_id: 0x0123_4567_89ab_cdef,
            member_id: 0xfedc_ba98_7654_3210,
            leader_id: 0x0000_0000_0000_0007,
            is_leader: true,
            is_learner: false,
            fenced: false,
            member_count: 3,
            revision: 42,
            compacted_revision: 10,
            db_size_bytes: 8192,
            quota_backend_bytes: 4_294_967_296,
            active_leases: 2,
            active_watches: 5,
            active_alarms: 0,
            nospace_alarm: false,
            pending_writes: 1,
            pending_reads: 0,
            commit_index: 41,
            applied_index: 41,
            consensus,
        };

        let body = render_prometheus(&sample);
        assert!(body.ends_with('\n'), "exposition must end with trailing newline");

        let mut helps = HashSet::new();
        let mut types = HashMap::new();
        let mut samples = HashSet::new();

        for line in body.lines() {
            if let Some(rest) = line.strip_prefix("# HELP ") {
                let name = rest.split_whitespace().next().expect("metric name");
                assert!(helps.insert(name.to_owned()), "duplicate HELP for {name}");
            } else if let Some(rest) = line.strip_prefix("# TYPE ") {
                let mut parts = rest.split_whitespace();
                let name = parts.next().expect("metric name");
                let kind = parts.next().expect("metric type");
                assert!(matches!(kind, "gauge" | "counter"), "unexpected type {kind}");
                if kind == "counter" {
                    assert!(name.ends_with("_total"), "counter {name} must end with _total");
                } else {
                    assert!(!name.ends_with("_total"), "gauge {name} must not end with _total");
                }
                assert!(
                    types.insert(name.to_owned(), kind.to_owned()).is_none(),
                    "duplicate TYPE for {name}"
                );
            } else {
                assert!(!line.is_empty(), "unexpected blank line");
                let (lhs, val) = line.rsplit_once(' ').expect("metric value separator");
                let parsed: f64 = val.parse().expect("numeric Prometheus float value");
                assert!(parsed.is_finite(), "metric value must be finite: {line}");
                let name = lhs.split('{').next().expect("sample metric name");
                assert!(samples.insert(name.to_owned()), "duplicate sample for {name}");
            }
        }

        let type_names: HashSet<String> = types.keys().cloned().collect();
        assert_eq!(helps, type_names);
        assert_eq!(type_names, samples);
        assert!(body.contains(
            "pelago_node_info{cluster_id=\"0123456789abcdef\",member_id=\"fedcba9876543210\"} 1\n"
        ));
        assert!(body.contains("pelago_node_leader_info{leader_id=\"0000000000000007\"} 1\n"));
        assert!(body.contains("pelago_mvcc_revision 42\n"));
        assert!(body.contains("pelago_watch_active_watchers 5\n"));
        assert!(body.contains("pelago_mvcc_active_leases 2\n"));
        assert!(body.contains("pelago_consensus_forward_resent_bytes_total 9223372036854775819\n"));
        assert!(body.contains("pelago_consensus_pipeline_adjustments_total 25\n"));
    }
}
