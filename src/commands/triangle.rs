//! The commands of the triangle write path of a `DIST_SYNC` cache: the primary owner's `BackupWriteCommand`s to the
//! backup owners (`commands/triangle/`, 15.0.19.Final) and the backups' acks to the originator
//! (`commands/write/BackupAckCommand.java`). A backup write is a `CacheRpcCommand`; an ack has a frame of its own
//! (`marshall/exts/TriangleAckExternalizer.java`: externalizer 114, the command id, the cache name, the fields).
//! None of them is answered. The vectors in `tests/vectors/dist_triangle.hex` pin the bytes.
//!
//! Only the backups of the commands this port has are here: `COMPUTE_IF_ABSENT` and the functional forms are refused
//! as unknown.

use super::compute_function::BiFunctionMapper;
use super::metadata::Metadata;
use super::object::CacheObject;
use super::write::*;
use crate::marshall::error::{Error, Result};
use crate::marshall::marshall_util::{marshall_enum_ordinal, unmarshall_enum_ordinal};
use crate::protostream::persistence::PrivateMetadata;
use crate::topology::throwable::Throwable;
use crate::topology::wire::{ObjectInput, ObjectOutput};

/// `SingleKeyBackupWriteCommand.COMMAND_ID`.
pub const SINGLE_KEY_BACKUP_WRITE_COMMAND_ID: u8 = 76;
/// `PutMapBackupWriteCommand.COMMAND_ID`.
pub const PUT_MAP_BACKUP_WRITE_COMMAND_ID: u8 = 78;
/// `BackupNoopCommand.COMMAND_ID`.
pub const BACKUP_NOOP_COMMAND_ID: u8 = 81;
/// `BackupMultiKeyAckCommand.COMMAND_ID`.
pub const BACKUP_MULTI_KEY_ACK_COMMAND_ID: u8 = 41;
/// `ExceptionAckCommand.COMMAND_ID`.
pub const EXCEPTION_ACK_COMMAND_ID: u8 = 42;

/// What a backup owner applies (`SingleKeyBackupWriteCommand.Operation`, or a `BackupNoopCommand`).
#[allow(missing_docs)] // the fields are the command's own: key, value, metadata, function
#[derive(Debug, Clone, PartialEq)]
#[allow(clippy::large_enum_variant)] // short-lived value, never stored in bulk
pub enum BackupOperation {
    /// `BackupNoopCommand`: nothing to apply, only the sequence number to consume.
    Noop,
    /// `WRITE`.
    Write { key: CacheObject, value: CacheObject, metadata: Option<Metadata>, internal_metadata: Option<PrivateMetadata> },
    /// `REMOVE`.
    Remove { key: CacheObject, internal_metadata: Option<PrivateMetadata> },
    /// `REMOVE_EXPIRED`.
    RemoveExpired { key: CacheObject, value: CacheObject, internal_metadata: Option<PrivateMetadata> },
    /// `REPLACE`.
    Replace { key: CacheObject, value: CacheObject, metadata: Option<Metadata>, internal_metadata: Option<PrivateMetadata> },
    /// `PutMapBackupWriteCommand`: the entries of one segment of a `putAll`.
    PutMap { entries: Vec<(CacheObject, CacheObject)>, metadata: Option<Metadata>, internal_metadata: Vec<(CacheObject, Option<PrivateMetadata>)> },
    /// `COMPUTE` or `COMPUTE_IF_PRESENT`: the backup runs the function itself.
    Compute { key: CacheObject, function: BiFunctionMapper, if_present: bool, metadata: Option<Metadata>, internal_metadata: Option<PrivateMetadata> },
}

/// A primary owner's copy of a write to the backup owners, ordered per segment by `sequence`.
#[derive(Debug, Clone, PartialEq)]
pub struct BackupWrite {
    /// The write's id: its originator is where the ack goes.
    pub invocation_id: CommandInvocationId,
    /// The topology the write runs under.
    pub topology_id: i32,
    /// The write's `Flag` bits.
    pub flags: i64,
    /// The position among the backup writes of the segment in this topology, from 1.
    pub sequence: i64,
    /// The key's segment.
    pub segment: i32,
    /// What to apply.
    pub operation: BackupOperation,
}

impl BackupWrite {
    /// `PutMapBackupWriteCommand`: the backup form of `command`'s entries `entries`, all of `segment`.
    pub fn from_put_map(command: &PutMap, segment: i32, sequence: i64, entries: Vec<(CacheObject, CacheObject)>) -> Self {
        let internal_metadata = entries.iter().map(|(key, _)| (key.clone(), None)).collect();
        Self {
            invocation_id: command.invocation_id.clone(),
            topology_id: command.topology_id,
            flags: command.flags,
            sequence,
            segment,
            operation: BackupOperation::PutMap { entries, metadata: command.metadata, internal_metadata },
        }
    }

    /// `TriangleFunctionsUtil.backupFrom`: the backup form of the single-key `command` at `sequence`; `None` for a clear,
    /// which is broadcast by its originator, and for a `putAll` ([`Self::from_put_map`]).
    pub fn from_command(command: &WriteCommand, sequence: i64) -> Option<Self> {
        let operation = match command {
            WriteCommand::Put(c) => BackupOperation::Write { key: c.key.clone(), value: c.value.clone(), metadata: c.metadata, internal_metadata: c.internal_metadata },
            WriteCommand::Remove(c) => BackupOperation::Remove { key: c.key.clone(), internal_metadata: c.internal_metadata },
            WriteCommand::RemoveExpired(c) => BackupOperation::RemoveExpired { key: c.key.clone(), value: c.value.clone(), internal_metadata: c.internal_metadata },
            WriteCommand::Replace(c) => BackupOperation::Replace { key: c.key.clone(), value: c.new_value.clone(), metadata: c.metadata, internal_metadata: c.internal_metadata },
            WriteCommand::Compute(c) => BackupOperation::Compute { key: c.key.clone(), function: c.function.clone(), if_present: c.compute_if_present, metadata: c.metadata, internal_metadata: c.internal_metadata },
            WriteCommand::Clear(_) | WriteCommand::PutMap(_) => return None,
        };
        Some(Self {
            invocation_id: command.invocation_id()?.clone(),
            topology_id: command.topology_id(),
            flags: command.flags(),
            sequence,
            segment: command.segment()?,
            operation,
        })
    }

    /// `createWriteCommand` with what `BackupWriteCommand.invokeAsync` adds: `SKIP_LOCKING | BACKUP_WRITE` and
    /// `MATCH_ALWAYS`. `None` for a no-op.
    pub fn to_command(&self) -> Option<WriteCommand> {
        let flags = self.flags | flags::SKIP_LOCKING | flags::BACKUP_WRITE;
        let (segment, topology_id) = (self.segment, self.topology_id);
        let invocation_id = self.invocation_id.clone();
        Some(match &self.operation {
            BackupOperation::Noop => return None,
            BackupOperation::PutMap { entries, metadata, internal_metadata } => WriteCommand::PutMap(PutMap {
                entries: entries.clone(), metadata: *metadata, forwarded: true, flags, invocation_id, topology_id,
                internal_metadata: internal_metadata.clone(),
            }),
            BackupOperation::Write { key, value, metadata, internal_metadata } => WriteCommand::Put(PutKeyValue {
                key: key.clone(), value: value.clone(), segment, metadata: *metadata, value_matcher: ValueMatcher::MatchAlways,
                invocation_id, flags, put_if_absent: false, return_entry: false, topology_id, internal_metadata: *internal_metadata,
            }),
            BackupOperation::Remove { key, internal_metadata } => WriteCommand::Remove(Remove {
                key: key.clone(), value: CacheObject::Null, return_entry: false, segment, metadata: None, flags,
                value_matcher: ValueMatcher::MatchAlways, invocation_id, topology_id, internal_metadata: *internal_metadata,
            }),
            BackupOperation::RemoveExpired { key, value, internal_metadata } => WriteCommand::RemoveExpired(RemoveExpired {
                key: key.clone(), value: value.clone(), lifespan: None, max_idle: false, segment, flags, invocation_id, topology_id,
                internal_metadata: *internal_metadata,
            }),
            BackupOperation::Replace { key, value, metadata, internal_metadata } => WriteCommand::Replace(Replace {
                key: key.clone(), old_value: CacheObject::Null, new_value: value.clone(), return_entry: false, segment, metadata: *metadata,
                value_matcher: ValueMatcher::MatchAlways, flags, invocation_id, topology_id, internal_metadata: *internal_metadata,
            }),
            BackupOperation::Compute { key, function, if_present, metadata, internal_metadata } => WriteCommand::Compute(Compute {
                key: key.clone(), compute_if_present: *if_present, function: function.clone(), segment, metadata: *metadata,
                invocation_id, flags, topology_id, internal_metadata: *internal_metadata,
            }),
        })
    }

    pub(crate) fn command_id(&self) -> u8 {
        match self.operation {
            BackupOperation::Noop => BACKUP_NOOP_COMMAND_ID,
            BackupOperation::PutMap { .. } => PUT_MAP_BACKUP_WRITE_COMMAND_ID,
            _ => SINGLE_KEY_BACKUP_WRITE_COMMAND_ID,
        }
    }

    /// `writeBase` and `SingleKeyBackupWriteCommand.writeTo`.
    pub(crate) fn write(&self, o: &mut ObjectOutput) {
        o.write_invocation_id(&self.invocation_id);
        o.w.write_int(self.topology_id);
        o.w.write_long(self.flags);
        o.w.write_long(self.sequence);
        o.w.write_int(self.segment);
        let (ordinal, key, internal) = match &self.operation {
            BackupOperation::Noop => return,
            BackupOperation::PutMap { entries, metadata, internal_metadata } => {
                o.write_map(entries);
                o.write_metadata(metadata.as_ref());
                o.write_internal_metadata_map(internal_metadata);
                return;
            }
            BackupOperation::Write { key, internal_metadata, .. } => (0, key, internal_metadata),
            BackupOperation::Remove { key, internal_metadata } => (1, key, internal_metadata),
            BackupOperation::RemoveExpired { key, internal_metadata, .. } => (2, key, internal_metadata),
            BackupOperation::Replace { key, internal_metadata, .. } => (3, key, internal_metadata),
            BackupOperation::Compute { key, if_present, internal_metadata, .. } => (if *if_present { 5 } else { 4 }, key, internal_metadata),
        };
        marshall_enum_ordinal(&mut o.w, Some(ordinal));
        o.write_cache_object(key);
        o.write_private_metadata(internal.as_ref());
        match &self.operation {
            BackupOperation::Write { value, metadata, .. } | BackupOperation::Replace { value, metadata, .. } => {
                o.write_metadata(metadata.as_ref());
                o.write_cache_object(value);
            }
            BackupOperation::Compute { function, metadata, .. } => {
                o.write_metadata(metadata.as_ref());
                o.write_bi_function_mapper(function);
            }
            BackupOperation::RemoveExpired { value, .. } => o.write_cache_object(value),
            BackupOperation::Noop | BackupOperation::Remove { .. } | BackupOperation::PutMap { .. } => {}
        }
    }

    pub(crate) fn read(i: &mut ObjectInput, command_id: u8) -> Result<Self> {
        let invocation_id = i.read_invocation_id()?;
        let topology_id = i.r.read_int()?;
        let flags = i.r.read_long()?;
        let sequence = i.r.read_long()?;
        let segment = i.r.read_int()?;
        let operation = if command_id == BACKUP_NOOP_COMMAND_ID {
            BackupOperation::Noop
        } else if command_id == PUT_MAP_BACKUP_WRITE_COMMAND_ID {
            let entries = i.read_map()?;
            let metadata = i.read_metadata()?;
            BackupOperation::PutMap { entries, metadata, internal_metadata: i.read_internal_metadata_map()? }
        } else {
            let ordinal = unmarshall_enum_ordinal(&mut i.r)?.ok_or_else(|| Error::Malformed("null backup operation".into()))?;
            if ordinal > 5 {
                return Err(Error::UnknownTag { what: "backup operation ordinal", value: ordinal.into() });
            }
            let key = i.read_cache_object()?;
            let internal_metadata = i.read_private_metadata()?;
            match ordinal {
                0 => {
                    let metadata = i.read_metadata()?;
                    BackupOperation::Write { key, value: i.read_cache_object()?, metadata, internal_metadata }
                }
                1 => BackupOperation::Remove { key, internal_metadata },
                2 => BackupOperation::RemoveExpired { key, value: i.read_cache_object()?, internal_metadata },
                3 => {
                    let metadata = i.read_metadata()?;
                    BackupOperation::Replace { key, value: i.read_cache_object()?, metadata, internal_metadata }
                }
                _ => {
                    let metadata = i.read_metadata()?;
                    let function = i.read_bi_function_mapper()?;
                    BackupOperation::Compute { key, function, if_present: ordinal == 5, metadata, internal_metadata }
                }
            }
        };
        Ok(Self { invocation_id, topology_id, flags, sequence, segment, operation })
    }
}

/// What an ack tells the originator.
#[derive(Debug, Clone, PartialEq)]
pub enum AckResult {
    /// `BackupMultiKeyAckCommand`: the sender applied the write of the segment.
    Applied {
        /// The segment written.
        segment: i32,
    },
    /// `ExceptionAckCommand`: the write failed on the sender.
    Failed(Box<Throwable>),
}

/// A backup owner's ack of a write, sent to the write's originator.
#[derive(Debug, Clone, PartialEq)]
pub struct Ack {
    /// The invocation id's counter, which names the write on its originator.
    pub id: i64,
    /// The topology the write ran under.
    pub topology_id: i32,
    /// Applied or failed.
    pub result: AckResult,
}

impl Ack {
    pub(crate) fn command_id(&self) -> u8 {
        match self.result {
            AckResult::Applied { .. } => BACKUP_MULTI_KEY_ACK_COMMAND_ID,
            AckResult::Failed(_) => EXCEPTION_ACK_COMMAND_ID,
        }
    }

    pub(crate) fn write(&self, o: &mut ObjectOutput) {
        o.w.write_long(self.id);
        match &self.result {
            AckResult::Applied { segment } => {
                o.w.write_int(self.topology_id);
                o.w.write_int(*segment);
            }
            AckResult::Failed(t) => {
                o.write_throwable(t);
                o.w.write_int(self.topology_id);
            }
        }
    }

    pub(crate) fn read(i: &mut ObjectInput, command_id: u8) -> Result<Self> {
        let id = i.r.read_long()?;
        match command_id {
            BACKUP_MULTI_KEY_ACK_COMMAND_ID => {
                let topology_id = i.r.read_int()?;
                Ok(Self { id, topology_id, result: AckResult::Applied { segment: i.r.read_int()? } })
            }
            EXCEPTION_ACK_COMMAND_ID => {
                let t = i.read_throwable()?;
                Ok(Self { id, topology_id: i.r.read_int()?, result: AckResult::Failed(Box::new(t)) })
            }
            other => Err(Error::UnknownTag { what: "ack command id", value: other.into() }),
        }
    }
}
