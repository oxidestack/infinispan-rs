//! Topology commands taken off the wire between two real Infinispan 15.0.19.Final nodes while the second one joined
//! a cache (tests/vectors/java_pair_topology.hex, `upstream-tools/generate-topology-vectors.sh --capture`). Each
//! label carries what the receiving Java node read: the command class and, for a topology, its phase.

mod common;

use common::*;
use infinispan::topology::commands::TopologyCommand;

#[test]
fn a_java_pair_s_commands_decode_with_javas_phase_and_reencode_byte_for_byte() {
    let mut phases = Vec::new();
    for l in vector_lines("java_pair_topology.hex") {
        let (label, java) = (l[0].as_str(), unhex(&l[1]));
        let command = TopologyCommand::from_bytes(&java).unwrap_or_else(|e| panic!("{label}: {e}"));
        let (class, phase) = match &command {
            TopologyCommand::RebalanceStart { fields, .. } => ("RebalanceStartCommand", Some(fields.phase.name())),
            TopologyCommand::TopologyUpdate { fields, .. } => ("TopologyUpdateCommand", Some(fields.phase.name())),
            TopologyCommand::TopologyUpdateStable { .. } => ("TopologyUpdateStableCommand", None),
            TopologyCommand::RebalanceStatusRequest { .. } => ("RebalanceStatusRequestCommand", None),
            TopologyCommand::RebalancePhaseConfirm { .. } => ("RebalancePhaseConfirmCommand", None),
            other => panic!("{label}: decoded as {other:?}"),
        };
        let expected = match phase {
            Some(p) => format!("{class}:{p}"),
            None => class.to_string(),
        };
        assert_eq!(expected, label);
        phases.extend(phase);
        assert_eq!(hex(&command.to_bytes()), l[1], "{label}");
    }
    assert_eq!(phases, ["READ_OLD_WRITE_ALL", "READ_ALL_WRITE_ALL", "READ_NEW_WRITE_ALL", "NO_REBALANCE"]);
}
