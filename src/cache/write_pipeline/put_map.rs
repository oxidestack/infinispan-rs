//! `PutMapCommand`, a `putAll`. The originator splits the entries by primary owner and sends each owner its share; the
//! owner applies it and passes it on: in a `DIST_SYNC` cache as one `PutMapBackupWriteCommand` per segment, acked to the
//! originator segment by segment (`TriangleDistributionInterceptor.visitPutMapCommand`), in a `REPL_SYNC` one as a
//! forwarded copy the owner waits for (`NonTxDistributionInterceptor.handleReadWriteManyCommand`).

use super::*;

type Entries = Vec<(CacheObject, CacheObject)>;

/// The single-key write of one entry of `map`, which is how it is applied to the container and announced.
fn entry_command(map: &PutMap, key: CacheObject, value: CacheObject, segment: i32) -> WriteCommand {
    WriteCommand::Put(PutKeyValue {
        key,
        value,
        segment,
        metadata: map.metadata,
        value_matcher: ValueMatcher::MatchAlways,
        invocation_id: map.invocation_id.clone(),
        flags: map.flags,
        put_if_absent: false,
        return_entry: false,
        topology_id: map.topology_id,
        internal_metadata: None,
    })
}

fn subset(map: &PutMap, entries: Entries, forwarded: bool) -> PutMap {
    let internal_metadata = Vec::new();
    PutMap { entries, metadata: map.metadata, forwarded, flags: map.flags, invocation_id: map.invocation_id.clone(), topology_id: map.topology_id, internal_metadata }
}

/// A primary owner's share, applied and passed on but not committed: its keys stay locked until it is.
struct Staged {
    previous: Entries,
    mutations: Vec<Mutation>,
    /// The write owners of each segment written, as they were when the share was applied.
    owners: Vec<(i32, Vec<Address>)>,
    _locks: Vec<KeyLockGuard>,
}

/// What the entries of one primary owner are, each with its segment.
struct Share {
    primary: Address,
    entries: Vec<(i32, CacheObject, CacheObject)>,
}

impl CacheEngine {
    /// Runs a `putAll` issued on this node and returns the previous value of each key (`null` for none), or nothing
    /// under `IGNORE_RETURN_VALUES`.
    pub(crate) async fn execute_put_map(self: &Arc<Self>, mut map: PutMap) -> Result<Entries, CacheError> {
        let deadline = tokio::time::Instant::now() + self.cfg.remote_timeout;
        let mut topology = self.current_topology()?;
        let error = loop {
            map.topology_id = topology.topology_id;
            if let Some(h) = self.execute_hook() {
                h.before_write(&self.address(), &WriteCommand::PutMap(map.clone())).await;
            }
            let attempt = if map.flags & flags::CACHE_MODE_LOCAL != 0 { self.apply_entries_here(&map, true).map_err(Attempt::Fail) } else { self.put_map_on_originator(&map, &topology).await };
            match attempt {
                Ok(previous) => return Ok(previous),
                Err(Attempt::Fail(e)) => break e,
                Err(Attempt::Retry) => {
                    map.flags |= flags::COMMAND_RETRY;
                    topology = match self.await_retry_topology(topology.topology_id, deadline).await.and_then(|()| self.current_topology()) {
                        Ok(t) => t,
                        Err(e) => break e,
                    };
                }
            }
        };
        // `FAIL_SILENTLY`, as [`CacheEngine::execute`] takes it: nothing is returned in place of the error
        if map.flags & flags::FAIL_SILENTLY == 0 {
            return Err(error);
        }
        log::trace!("Exception while executing code, failing silently: {error}");
        Ok(Vec::new())
    }

    /// Applies every entry to this node alone.
    fn apply_entries_here(&self, map: &PutMap, origin_local: bool) -> Result<Entries, CacheError> {
        let mut previous = Vec::new();
        for (key, value) in &map.entries {
            let command = entry_command(map, key.clone(), value.clone(), self.segment_of(key)?);
            let p = self.perform(&command, origin_local)?;
            self.commit(p.mutation, origin_local);
            if map.flags & flags::IGNORE_RETURN_VALUES == 0 {
                previous.push((key.clone(), p.value));
            }
        }
        Ok(previous)
    }

    async fn put_map_on_originator(self: &Arc<Self>, map: &PutMap, topology: &CacheTopology) -> Result<Entries, Attempt> {
        let me = self.address();
        let mut shares: Vec<Share> = Vec::new();
        let mut acks: Vec<(Address, Option<i32>)> = Vec::new();
        // the segments already counted, so an entry costs one lookup and no search of the acks
        let mut seen = vec![false; self.cfg.num_segments as usize];
        for (key, value) in &map.entries {
            let segment = self.segment_of(key).map_err(Attempt::Fail)?;
            let dist = self.distribution(topology, segment).map_err(Attempt::Fail)?;
            if self.is_distributed() && !std::mem::replace(&mut seen[segment as usize], true) {
                acks.extend(dist.write_owners.iter().filter(|o| **o != dist.primary).map(|o| (o.clone(), Some(segment))));
            }
            let entry = (segment, key.clone(), value.clone());
            match shares.iter_mut().find(|s| s.primary == dist.primary) {
                Some(share) => share.entries.push(entry),
                None => shares.push(Share { primary: dist.primary, entries: vec![entry] }),
            }
        }
        let wait = (!acks.is_empty()).then(|| self.acks.register(map.invocation_id.id, map.topology_id, acks));
        if self.topology_id() != Some(map.topology_id) {
            return Err(Attempt::Retry);
        }
        // the other owners first, all at once, then this node's own share
        let mut remote = tokio::task::JoinSet::new();
        let mut local = None;
        for share in shares {
            if share.primary == me {
                local = Some(share);
                continue;
            }
            let entries = share.entries.into_iter().map(|(_, k, v)| (k, v)).collect();
            let request = CacheRpcCommand::single(&self.cfg.name, WriteCommand::PutMap(subset(map, entries, false))).to_bytes();
            remote.spawn(self.transport.invoke(&share.primary, request, self.cfg.remote_timeout));
        }
        // Java commits the originator's own share, and keeps its keys locked, until every other share and every
        // backup answered: a command that fails or is retried has not written them, so the retry reports their old
        // values. The other primaries commit as they answer.
        let mut staged = match local {
            Some(share) => Some(self.stage_map_on_primary(map, share.entries, true, topology).await?),
            None => None,
        };
        let mut previous = staged.as_mut().map(|s| std::mem::take(&mut s.previous)).unwrap_or_default();
        while let Some(answer) = remote.join_next().await {
            let answer = answer.map_err(|e| Attempt::Fail(CacheError::Remote(e.to_string())))?;
            previous.extend(self.map_answer(answer)?);
        }
        if let Some(wait) = wait {
            self.await_acks(wait).await?;
        }
        if let Some(staged) = staged {
            self.commit_map(map, staged, true).await?;
        }
        Ok(previous)
    }

    /// What a primary owner answered to its share.
    fn map_answer(&self, answer: RpcResult) -> Result<Entries, Attempt> {
        match answer {
            Ok(None) | Ok(Some(Response::Successful(None))) => Ok(Vec::new()),
            Ok(Some(Response::Successful(Some(v)))) => match *v {
                ResponseValue::Map(previous) => Ok(previous),
                other => Err(Attempt::Fail(CacheError::Remote(format!("unexpected response value {other:?}")))),
            },
            Ok(Some(other)) => response_to_outcome(other).map(|_| Vec::new()),
            Err(RemoteError::Suspect(_)) => Err(Attempt::Retry),
            Err(RemoteError::Timeout) => Err(Attempt::Fail(CacheError::Timeout(format!("ISPN000476: Timed out waiting for responses for request from {}", self.address_string())))),
            Err(RemoteError::Other(m)) => Err(Attempt::Fail(CacheError::Remote(m))),
        }
    }

    /// The primary owner's part up to the commit: lock the keys, apply them and pass them on to the backups.
    async fn stage_map_on_primary(
        self: &Arc<Self>,
        map: &PutMap,
        mut entries: Vec<(i32, CacheObject, CacheObject)>,
        origin_local: bool,
        topology: &CacheTopology,
    ) -> Result<Staged, Attempt> {
        self.check_topology_at_start(map.flags, map.topology_id, topology.topology_id)?;
        let mut guards = Vec::new();
        if map.flags & flags::SKIP_LOCKING == 0 {
            let timeout = if map.flags & flags::ZERO_LOCK_ACQUISITION_TIMEOUT != 0 { Duration::ZERO } else { self.cfg.lock_acquisition_timeout };
            let requestor = requestor(&map.invocation_id);
            // in one order everywhere, so two batches never wait for each other
            let mut keys: Vec<(Vec<u8>, &CacheObject)> = entries.iter().map(|(_, k, _)| (key_bytes(k), k)).collect();
            keys.sort_by(|a, b| a.0.cmp(&b.0));
            keys.dedup_by(|a, b| a.0 == b.0);
            for (bytes, key) in &keys {
                guards.push(self.locks.lock(bytes, &display_key(key), &requestor, timeout).await.map_err(|e| Attempt::Fail(CacheError::Timeout(e.message)))?);
            }
        }
        // by segment, once: each backup write takes its segment's run
        entries.sort_by_key(|(segment, _, _)| *segment);
        let mut mutations = Vec::with_capacity(entries.len());
        let mut previous = Vec::new();
        for (segment, key, value) in &entries {
            let command = entry_command(map, key.clone(), value.clone(), *segment);
            let p = self.perform(&command, origin_local).map_err(Attempt::Fail)?;
            if map.flags & flags::IGNORE_RETURN_VALUES == 0 {
                previous.push((key.clone(), p.value));
            }
            mutations.extend(p.mutation);
        }
        let mut owners = Vec::new();
        for run in entries.chunk_by(|a, b| a.0 == b.0) {
            let segment = run[0].0;
            let write_owners = self.distribution(topology, segment).map_err(Attempt::Fail)?.write_owners;
            if self.is_distributed() {
                self.send_map_to_backups(map, run, &write_owners)?;
            }
            owners.push((segment, write_owners));
        }
        if !self.is_distributed() && !map.forwarded && owners.iter().any(|(_, o)| o.len() > 1) {
            let all = entries.iter().map(|(_, k, v)| (k.clone(), v.clone())).collect();
            let mut copy = subset(map, all, true);
            copy.flags |= flags::IGNORE_RETURN_VALUES | flags::BACKUP_WRITE;
            self.invoke_backups(WriteCommand::PutMap(copy)).await?;
        }
        Ok(Staged { previous, mutations, owners, _locks: guards })
    }

    /// Commits a staged share, unless one of its segments gained an owner meanwhile, and unlocks its keys.
    async fn commit_map(&self, map: &PutMap, staged: Staged, origin_local: bool) -> Result<(), Attempt> {
        self.run_map_hook(map, origin_local).await;
        if staged.owners.iter().any(|(segment, start)| self.gained_owner(map.topology_id, *segment, start)) {
            return Err(Attempt::Retry);
        }
        for mutation in staged.mutations {
            self.commit(Some(mutation), origin_local);
        }
        Ok(())
    }

    /// `sendToBackups` for many keys: the entries of one segment, numbered in its order.
    fn send_map_to_backups(&self, map: &PutMap, run: &[(i32, CacheObject, CacheObject)], owners: &[Address]) -> Result<(), Attempt> {
        if owners.len() < 2 {
            return Ok(());
        }
        let segment = run[0].0;
        let sequence = self.order.next(segment as usize, map.topology_id).map_err(|OutdatedTopology| Attempt::Retry)?;
        let share = run.iter().map(|(_, k, v)| (k.clone(), v.clone())).collect();
        let backup = BackupWrite::from_put_map(map, segment, sequence, share);
        let request = CacheRpcCommand { cache_name: self.cfg.name.clone(), payload: CacheRpcPayload::BackupWrite(backup) }.to_bytes();
        let me = self.address();
        for target in owners.iter().filter(|o| **o != me) {
            self.transport.send(target, request.clone());
        }
        Ok(())
    }

    async fn run_map_hook(&self, map: &PutMap, origin_local: bool) {
        if self.hook.lock().unwrap().is_some() {
            self.run_hook(&WriteCommand::PutMap(map.clone()), origin_local).await;
        }
    }

    /// A `putAll` another node sent: a primary owner's share, or a `REPL_SYNC` primary's copy for this backup.
    pub(super) async fn handle_remote_put_map(self: &Arc<Self>, map: &PutMap, topology: &CacheTopology) -> Option<Response> {
        let mut entries = Vec::with_capacity(map.entries.len());
        let me = self.address();
        let mut mine = true;
        for (key, value) in &map.entries {
            let dist = match self.segment_of(key).and_then(|s| self.distribution(topology, s).map(|d| (s, d))) {
                Ok(d) => d,
                Err(e) => return Some(exception_response(&e)),
            };
            let (segment, dist) = dist;
            if map.forwarded {
                // BaseDistributionInterceptor: a node that is no owner of a key (no capacity) does not write it
                if !dist.write_owners.contains(&me) {
                    continue;
                }
            } else {
                mine &= dist.primary == me;
            }
            entries.push((segment, key.clone(), value.clone()));
        }
        let outcome = if map.forwarded {
            match self.check_topology_at_start(map.flags, map.topology_id, topology.topology_id) {
                Err(e) => Err(e),
                Ok(()) => self.apply_backup_entries(map, entries, topology).await.map(|()| Vec::new()),
            }
        } else if mine {
            match self.stage_map_on_primary(map, entries, false, topology).await {
                Ok(mut staged) => {
                    let previous = std::mem::take(&mut staged.previous);
                    self.commit_map(map, staged, false).await.map(|()| previous)
                }
                Err(e) => Err(e),
            }
        } else {
            Err(Attempt::Retry)
        };
        match outcome {
            Err(Attempt::Retry) => Some(Response::exception(ExceptionKind::OutdatedTopology { retry_same_topology: false }, None)),
            Err(Attempt::Fail(e)) => Some(exception_response(&e)),
            Ok(previous) => (map.flags & flags::IGNORE_RETURN_VALUES == 0).then(|| Response::Successful(Some(Box::new(ResponseValue::Map(previous))))),
        }
    }

    /// A backup owner's part: apply, then commit unless the segment gained an owner meanwhile.
    pub(super) async fn apply_backup_entries(&self, map: &PutMap, entries: Vec<(i32, CacheObject, CacheObject)>, topology: &CacheTopology) -> Result<(), Attempt> {
        let mut staged = Vec::with_capacity(entries.len());
        let mut owners: Vec<(i32, Vec<Address>)> = Vec::new();
        for (segment, key, value) in entries {
            if !owners.iter().any(|(s, _)| *s == segment) {
                owners.push((segment, self.distribution(topology, segment).map_err(Attempt::Fail)?.write_owners));
            }
            let command = entry_command(map, key, value, segment);
            staged.push(self.perform(&command, false).map_err(Attempt::Fail)?.mutation);
        }
        self.run_map_hook(map, false).await;
        if owners.iter().any(|(segment, start)| self.gained_owner(map.topology_id, *segment, start)) {
            return Err(Attempt::Retry);
        }
        for mutation in staged {
            self.commit(mutation, false);
        }
        Ok(())
    }
}
