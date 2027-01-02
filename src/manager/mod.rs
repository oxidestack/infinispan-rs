//! The part of `EmbeddedCacheManager` that runs code on the members of the cluster: [`ClusterExecutor`]
//! (`manager/ClusterExecutor.java` and `manager/impl/*ClusterExecutor.java`, core 15.0.19.Final), the two commands it
//! sends ([`commands`]) and what a submitted operation sees of the node it runs on ([`CacheManager`]).
//!
//! Java ships an object that runs itself; here the operation is a message of the application's
//! [`Schema`] registered as a [`ManagerFunction`](crate::marshall::schema::ManagerFunction) or a
//! [`Runnable`](crate::marshall::schema::Runnable) on the members that receive it.

pub mod cluster_executor;
pub mod commands;

use std::any::{Any, TypeId};
use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, Mutex, PoisonError};

use crate::ch::address::Address;
use crate::marshall::schema::Schema;
use jgroups::wire::address::Address as JAddress;

pub use cluster_executor::{ClusterExecutor, CommandTransport, Submission};

type Components = HashMap<TypeId, Arc<dyn Any + Send + Sync>>;

/// The `EmbeddedCacheManager` a submitted operation is given: its address, the application's schema and the
/// components the application registered, which stand for `GlobalComponentRegistry.componentOf`.
pub struct CacheManager {
    address: Option<Address>,
    schema: Arc<Schema>,
    components: Mutex<Components>,
}

impl fmt::Debug for CacheManager {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CacheManager").field("address", &self.address).finish_non_exhaustive()
    }
}

impl CacheManager {
    /// A manager at `address` (`None` when it is not clustered) whose types are `schema`'s.
    pub fn new(address: Option<Address>, schema: Arc<Schema>) -> Arc<Self> {
        Arc::new(Self { address, schema, components: Mutex::default() })
    }

    /// `getAddress()`: `None` when the manager is not clustered.
    pub fn address(&self) -> Option<&Address> {
        self.address.as_ref()
    }

    /// The types this node reads.
    pub fn schema(&self) -> &Schema {
        &self.schema
    }

    /// Makes `component` what [`component`](Self::component) answers for its type.
    pub fn register_component<T: Any + Send + Sync>(&self, component: Arc<T>) {
        self.components.lock().unwrap_or_else(PoisonError::into_inner).insert(TypeId::of::<T>(), component);
    }

    /// `GlobalComponentRegistry.componentOf(manager, T.class)`: the registered component of type `T`, if any.
    pub fn component<T: Any + Send + Sync>(&self) -> Option<Arc<T>> {
        let found = self.components.lock().unwrap_or_else(PoisonError::into_inner).get(&TypeId::of::<T>()).cloned();
        found.and_then(|c| c.downcast().ok())
    }
}

/// The site, rack and machine a member's address carries (`JGroupsTopologyAwareAddress`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TopologyInfo<'a> {
    site: Option<&'a [u8]>,
    rack: Option<&'a [u8]>,
    machine: Option<&'a [u8]>,
}

impl<'a> TopologyInfo<'a> {
    /// What `address` carries; all `None` for an address without the entries.
    pub fn of(address: &'a Address) -> Self {
        let entry = |key: &str| match address {
            Address::JGroups(a @ JAddress::ExtendedUuid { .. }) => a.get(key),
            _ => None,
        };
        Self { site: entry("site-id"), rack: entry("rack-id"), machine: entry("machine-id") }
    }

    /// `TransportConfiguration.hasTopologyInfo()`.
    pub fn is_present(&self) -> bool {
        self.site.is_some() || self.rack.is_some() || self.machine.is_some()
    }
}

/// `ClusterExecutionPolicy`: which members, by where they are, a submission may go to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClusterExecutionPolicy {
    /// Any member.
    All,
    /// Members on this node's machine.
    SameMachine,
    /// Members on another machine.
    DifferentMachine,
    /// Members on this node's rack.
    SameRack,
    /// Members on another rack.
    DifferentRack,
    /// Members on this node's site.
    SameSite,
    /// Members on another site.
    DifferentSite,
}

impl ClusterExecutionPolicy {
    /// `include(thisAddress, otherAddress)`.
    pub fn include(self, this: TopologyInfo<'_>, other: TopologyInfo<'_>) -> bool {
        let site = this.site == other.site;
        let rack = site && this.rack == other.rack;
        let machine = rack && this.machine == other.machine;
        match self {
            Self::All => true,
            Self::SameMachine => machine,
            Self::DifferentMachine => !machine,
            Self::SameRack => rack,
            Self::DifferentRack => !rack,
            Self::SameSite => site,
            Self::DifferentSite => !site,
        }
    }
}
