//! `TopologyInfo` (core 15.0.19.Final, `distribution/topologyaware/TopologyInfo.java`): the
//! site, rack and machine tree of a cache's members and each node's expected share of segments; and
//! the state `TopologyAwareSyncConsistentHashFactory.Builder` adds to the base builder.

use super::address::{Address, CapacityFactors};

/// One location of the tree (`TopologyInfo.Location` and its subclasses), in an arena.
struct Location {
    parent: u32,
    total_capacity: f32,
    expected_owned: f32,
    /// Sites under the cluster, racks under a site, machines under a rack, nodes under a machine.
    children: Vec<u32>,
    /// The id the parent's map is keyed by; a member's index for a node.
    id: Id,
}

#[derive(PartialEq)]
enum Id {
    Name(Option<Box<[u8]>>),
    Node(u32),
}

const CLUSTER: u32 = 0;

/// The tree, sorted by descending capacity at every level.
struct Tree {
    locations: Vec<Location>,
}

impl Tree {
    fn child(&mut self, parent: u32, id: Option<&[u8]>) -> u32 {
        let found = self.locations[parent as usize].children.iter().copied().find(|&c| {
            matches!(&self.locations[c as usize].id, Id::Name(n) if n.as_deref() == id)
        });
        found.unwrap_or_else(|| self.add(parent, Id::Name(id.map(Into::into))))
    }

    fn add(&mut self, parent: u32, id: Id) -> u32 {
        let new = self.locations.len() as u32;
        self.locations.push(Location { parent, total_capacity: 0.0, expected_owned: 0.0, children: Vec::new(), id });
        self.locations[parent as usize].children.push(new);
        new
    }

    fn capacity(&self, l: u32) -> f32 {
        self.locations[l as usize].total_capacity
    }

    /// `Collections.sort` on `Location.compareTo`: stable, descending capacity.
    fn sort_by_capacity(&self, locations: &mut [u32]) {
        locations.sort_by(|&a, &b| self.capacity(b).total_cmp(&self.capacity(a)));
    }

    /// `getChildren()`: a node is its own child (`Node.getChildren`).
    fn children_of(&self, l: u32) -> &[u32] {
        &self.locations[l as usize].children
    }

    fn is_node(&self, l: u32) -> bool {
        matches!(self.locations[l as usize].id, Id::Node(_))
    }
}

/// The result of building `TopologyInfo`: per level, each member's location index, and each
/// member's expected owned segments.
pub struct TopologyInfo {
    /// Distinct sites, racks and machines.
    pub counts: [usize; 3],
    /// Per member (as given), its site, rack and machine index; `None` for a zero-capacity member.
    pub indices: Vec<Option<[u32; 3]>>,
    /// Per member (as given), `getExpectedOwnedSegments`.
    pub expected_owned: Vec<f32>,
}

/// A member's site, rack and machine ids, as `JGroupsTopologyAwareAddress` reads them.
type Ids<'a> = [Option<&'a [u8]>; 3];

impl TopologyInfo {
    /// `new TopologyInfo(numSegments, numOwners, members, capacityFactors)`. An error for a member that is
    /// not topology aware (Java: `ClassCastException`) or when no member has capacity.
    pub fn new(
        num_segments: i32,
        num_owners: i32,
        members: &[Address],
        capacity_factors: Option<&CapacityFactors>,
    ) -> Result<TopologyInfo, String> {
        let ids = members
            .iter()
            .map(|m| m.topology_ids().ok_or_else(|| format!("{m:?} is not a topology aware address")))
            .collect::<Result<Vec<_>, _>>()?;
        let cf: Vec<f32> =
            members.iter().map(|m| capacity_factors.map_or(1.0, |c| c.get(m).unwrap_or(0.0))).collect();
        Self::from_ids(num_segments, num_owners, &ids, &cf)
    }

    fn from_ids(num_segments: i32, num_owners: i32, ids: &[Ids], cf: &[f32]) -> Result<TopologyInfo, String> {
        let num_owners = num_owners.min(ids.len() as i32);
        let mut tree = Tree {
            locations: vec![Location {
                parent: CLUSTER,
                total_capacity: 0.0,
                expected_owned: 0.0,
                children: Vec::new(),
                id: Id::Name(None),
            }],
        };
        for (i, (member, &capacity)) in ids.iter().zip(cf).enumerate() {
            if capacity != 0.0 {
                let site = tree.child(CLUSTER, member[0]);
                let rack = tree.child(site, member[1]);
                let machine = tree.child(rack, member[2]);
                let node = tree.add(machine, Id::Node(i as u32));
                for l in [CLUSTER, site, rack, machine, node] {
                    tree.locations[l as usize].total_capacity += capacity;
                }
            }
        }
        if tree.capacity(CLUSTER) == 0.0 {
            return Err("At least one node should have non-zero capacity".into());
        }

        // Sort every level and number the locations in tree order.
        let mut indices = vec![None; ids.len()];
        let (mut racks, mut machines) = (0u32, 0u32);
        let mut sites = std::mem::take(&mut tree.locations[CLUSTER as usize].children);
        tree.sort_by_capacity(&mut sites);
        for (site_index, &site) in sites.iter().enumerate() {
            let mut site_racks = std::mem::take(&mut tree.locations[site as usize].children);
            tree.sort_by_capacity(&mut site_racks);
            for &rack in &site_racks {
                let mut rack_machines = std::mem::take(&mut tree.locations[rack as usize].children);
                tree.sort_by_capacity(&mut rack_machines);
                for &machine in &rack_machines {
                    let mut nodes = std::mem::take(&mut tree.locations[machine as usize].children);
                    tree.sort_by_capacity(&mut nodes);
                    for &node in &nodes {
                        if let Id::Node(member) = tree.locations[node as usize].id {
                            indices[member as usize] = Some([site_index as u32, racks, machines]);
                        }
                    }
                    tree.locations[machine as usize].children = nodes;
                    machines += 1;
                }
                tree.locations[rack as usize].children = rack_machines;
                racks += 1;
            }
            tree.locations[site as usize].children = site_racks;
        }
        let counts = [sites.len(), racks as usize, machines as usize];
        tree.locations[CLUSTER as usize].children = sites.clone();

        // computeExpectedSegments: only the owned part is read by the factory.
        let total_capacity = tree.capacity(CLUSTER);
        split_expected_owned(&mut tree, num_segments, &sites, (num_segments * num_owners) as f32, total_capacity);
        let mut expected_owned = vec![0f32; ids.len()];
        for l in &tree.locations {
            if let Id::Node(member) = l.id {
                expected_owned[member as usize] = l.expected_owned;
            }
        }
        Ok(TopologyInfo { counts, indices, expected_owned })
    }
}

/// `splitExpectedOwnedSegments` (`:179-248`); `locations` are sorted by descending capacity.
fn split_expected_owned(tree: &mut Tree, num_segments: i32, locations: &[u32], total_owned: f32, total_capacity: f32) {
    let mut remaining_capacity = total_capacity;
    let mut remaining_owned = total_owned;
    let mut remaining: Vec<u32> = locations.to_vec();
    // First pass: locations with too little capacity, from the smallest.
    let min_owned = num_segments as f32;
    let mut at = remaining.len();
    while at > 0 {
        at -= 1;
        let location = remaining[at];
        if remaining_owned < (num_segments * remaining.len() as i32) as f32 {
            break;
        }
        let capacity = tree.capacity(location);
        let location_owned = remaining_owned * capacity / remaining_capacity;
        if location_owned > min_owned {
            break;
        }
        split_location(tree, num_segments, location, min_owned);
        remaining_capacity -= capacity;
        remaining_owned -= tree.locations[location as usize].expected_owned;
        remaining.remove(at);
    }
    // Second pass: locations with too much capacity, from the largest.
    while !remaining.is_empty() {
        let location = remaining[0];
        let max_owned = max_owned(num_segments, remaining_owned, remaining.len() as i32);
        let capacity = tree.capacity(location);
        let location_owned = remaining_owned * capacity / remaining_capacity;
        if location_owned < max_owned {
            break;
        }
        split_location(tree, num_segments, location, max_owned);
        remaining_capacity -= capacity;
        remaining_owned -= max_owned;
        remaining.remove(0);
    }
    if remaining.is_empty() {
        return;
    }
    // Third pass: split between the children, or by capacity alone.
    if ((remaining.len() as i32 * num_segments) as f32) < remaining_owned {
        let mut children = Vec::with_capacity(remaining.len() * 2);
        for &l in &remaining {
            if tree.is_node(l) {
                children.push(l);
            } else {
                children.extend_from_slice(tree.children_of(l));
            }
        }
        tree.sort_by_capacity(&mut children);
        split_between(tree, num_segments, &children, remaining_owned, remaining_capacity);
    } else {
        let fraction = remaining_owned / remaining_capacity;
        for &location in &remaining {
            let owned = tree.capacity(location) * fraction;
            split_location(tree, num_segments, location, owned);
        }
    }
}

fn max_owned(num_segments: i32, remaining_owned: f32, locations: i32) -> f32 {
    if remaining_owned < num_segments as f32 {
        remaining_owned
    } else if remaining_owned < (num_segments * locations) as f32 {
        num_segments as f32
    } else {
        remaining_owned - (num_segments * (locations - 1)) as f32
    }
}

/// `splitExpectedOwnedSegments2(location.getChildren(), owned, location.totalCapacity)`.
fn split_location(tree: &mut Tree, num_segments: i32, location: u32, owned: f32) {
    let capacity = tree.capacity(location);
    if tree.is_node(location) {
        // A node's children are the node itself, so this is `addOwnedSegments`.
        add_owned(tree, location, owned);
        return;
    }
    let children = tree.children_of(location).to_vec();
    split_between(tree, num_segments, &children, owned, capacity);
}

/// `splitExpectedOwnedSegments2`.
fn split_between(tree: &mut Tree, num_segments: i32, locations: &[u32], owned: f32, capacity: f32) {
    if let [only] = locations
        && tree.is_node(*only)
    {
        add_owned(tree, *only, owned);
    } else {
        split_expected_owned(tree, num_segments, locations, owned, capacity);
    }
}

/// `Node.addOwnedSegments`: the node and every location above it, so that each sum rounds as Java's does.
fn add_owned(tree: &mut Tree, node: u32, owned: f32) {
    let mut at = node;
    loop {
        let location = &mut tree.locations[at as usize];
        location.expected_owned += owned;
        if at == CLUSTER {
            break;
        }
        at = location.parent;
    }
}

/// What `TopologyAwareSyncConsistentHashFactory.Builder` keeps beside the base builder's state.
pub(crate) struct Placement {
    counts: [usize; 3],
    /// Per node (the builder's sorted members): its site, rack and machine index.
    lookup: Vec<[u32; 3]>,
    /// Per segment, `actual_num_owners` slots of the assigned owners' indices.
    owners: Vec<[u32; 3]>,
    width: usize,
    /// The sorted members' ids and capacity factors, for `computeExpectedSegments`.
    ids: Vec<[Option<Box<[u8]>>; 3]>,
    capacities: Vec<f32>,
}

impl Placement {
    /// The builder's constructor: the topology of all `members`, looked up for the sorted ones.
    pub(crate) fn new(
        num_segments: usize,
        actual_num_owners: usize,
        members: &[Address],
        sorted_members: &[Address],
        capacity_factors: Option<&CapacityFactors>,
    ) -> Result<Placement, String> {
        let info = TopologyInfo::new(num_segments as i32, actual_num_owners as i32, members, capacity_factors)?;
        let mut lookup = Vec::with_capacity(sorted_members.len());
        let mut ids = Vec::with_capacity(sorted_members.len());
        let mut capacities = Vec::with_capacity(sorted_members.len());
        for node in sorted_members {
            let at = members.iter().position(|m| m == node).expect("a sorted member is a member");
            lookup.push(info.indices[at].expect("a sorted member has capacity"));
            let node_ids = node.topology_ids().expect("checked by TopologyInfo");
            ids.push(node_ids.map(|id| id.map(Box::from)));
            capacities.push(capacity_factors.map_or(1.0, |c| c.get(node).unwrap_or(0.0)));
        }
        Ok(Placement {
            counts: info.counts,
            lookup,
            owners: vec![[0; 3]; num_segments * actual_num_owners],
            width: actual_num_owners,
            ids,
            capacities,
        })
    }

    /// `computeExpectedSegments`' ideal shares: a new `TopologyInfo` over the sorted members.
    pub(crate) fn expected_owned(&self, num_segments: i32, expected_owners: i32) -> Vec<f32> {
        let ids: Vec<Ids> = self.ids.iter().map(|i| [i[0].as_deref(), i[1].as_deref(), i[2].as_deref()]).collect();
        TopologyInfo::from_ids(num_segments, expected_owners, &ids, &self.capacities)
            .expect("the sorted members have capacity")
            .expected_owned
    }

    pub(crate) fn assigned(&mut self, segment: usize, owner_position: usize, node: usize) {
        self.owners[segment * self.width + owner_position] = self.lookup[node];
    }

    /// `nodeCanOwnSegment`; `None` where the base rule (a node owns a segment once) decides.
    pub(crate) fn can_own(&self, segment: usize, owner_position: usize, node: usize) -> Option<bool> {
        if owner_position == 0 {
            return Some(true);
        }
        // The first level with more locations than owners so far must not repeat.
        let level = (0..3).find(|&level| owner_position < self.counts[level])?;
        let owners = &self.owners[segment * self.width..][..owner_position];
        Some(!owners.iter().any(|o| o[level] == self.lookup[node][level]))
    }
}
