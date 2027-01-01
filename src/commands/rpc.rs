//! `CacheRpcCommand`s as `CacheRpcCommandExternalizer` frames them (`marshall/exts/CacheRpcCommandExternalizer.java:139-160`):
//! `ID_INTERNAL`, externalizer id 36, the core-command byte, the `short` command id, the cache name as a
//! `ByteString` (length byte + UTF-8), then the command's parameters. A data write travels inside a
//! `SingleRpcCommand` (id 1, `commands/remote/SingleRpcCommand.java:50-57`: `writeObject(command)`).

use super::object::{CacheObject, UserValue};
use super::stream::{self, StreamCommand};
use super::triangle::{self, Ack, BackupOperation, BackupWrite};
use crate::marshall::marshall_util::{marshall_size, unmarshall_size};
use crate::statetransfer::chunk::StateChunk;
use crate::statetransfer::int_set::IntSet;
use super::write::{WriteCommand, flags};
use crate::marshall::error::{Error, Result};
use crate::topology::wire::{ObjectInput, ObjectOutput};

/// The externalizer id of `CacheRpcCommandExternalizer`, which frames every cache command.
pub const ID_CACHE_RPC_COMMAND: u8 = 36;
/// `SingleRpcCommand.COMMAND_ID`: a write command sent to the owners.
pub const SINGLE_RPC_COMMAND_ID: u8 = 1;
/// `ClusteredGetCommand.COMMAND_ID`.
pub const CLUSTERED_GET_COMMAND_ID: u8 = 16;
/// `StateResponseCommand.COMMAND_ID`.
pub const STATE_RESPONSE_COMMAND_ID: u8 = 20;
/// `StateTransferStartCommand.COMMAND_ID`.
pub const STATE_TRANSFER_START_COMMAND_ID: u8 = 116;
/// `StateTransferCancelCommand.COMMAND_ID`.
pub const STATE_TRANSFER_CANCEL_COMMAND_ID: u8 = 117;

/// `TriangleAckExternalizer`'s id, which frames the two acks of the triangle write path.
pub const ID_TRIANGLE_ACK: u8 = 114;

/// `ByteString.MAX_LENGTH`: the longest cache name in UTF-8 bytes, since a command carries it behind one length byte.
pub const MAX_CACHE_NAME_LEN: usize = 255;

const CACHE_NAME_TOO_LONG: &str = "ByteString must be less than 256 bytes";

/// `ByteString.fromString`, which a cache's start goes through: refuses a name no command could carry.
pub fn check_cache_name(name: &str) -> Result<()> {
    if name.len() > MAX_CACHE_NAME_LEN {
        return Err(Error::Malformed(CACHE_NAME_TOO_LONG.into()));
    }
    Ok(())
}

/// `StateTransferStartCommand` / `StateTransferCancelCommand` (`commands/statetransfer/
/// AbstractStateTransferCommand.java:55-68`): the segments, then the topology id.
#[derive(Debug, Clone, PartialEq)]
pub struct StateTransferSegments {
    /// The topology the transfer belongs to.
    pub topology_id: i32,
    /// The segments to start or cancel.
    pub segments: IntSet,
}

/// `StateResponseCommand` (`commands/statetransfer/StateResponseCommand.java`, 15.0.19.Final): the chunks as a collection, `applyState`, then the topology id.
#[derive(Debug, Clone, PartialEq)]
pub struct StateResponse {
    /// The topology the state belongs to.
    pub topology_id: i32,
    /// The entries, a chunk per segment.
    pub chunks: Vec<StateChunk>,
    /// Whether the receiver applies the state to its data container.
    pub apply_state: bool,
}

/// `ClusteredGetCommand` (`commands/remote/ClusteredGetCommand.java:57-145`).
#[derive(Debug, Clone, PartialEq)]
pub struct ClusteredGet {
    /// The key read.
    pub key: CacheObject,
    /// The key's segment, if known.
    pub segment: Option<i32>,
    /// `Flag` bits, the [`crate::commands::write::flags`] constants.
    pub flags: i64,
    /// Whether the read is issued by a write command on the originator.
    pub is_write: bool,
    /// The topology the command was sent in.
    pub topology_id: i32,
}

/// What a [`CacheRpcCommand`] carries.
#[derive(Debug, Clone, PartialEq)]
#[allow(clippy::large_enum_variant)] // short-lived value, never stored in bulk
pub enum CacheRpcPayload {
    /// `SingleRpcCommand`: a write command.
    Single(WriteCommand),
    /// `ClusteredGetCommand`: a remote read.
    ClusteredGet(ClusteredGet),
    /// `StateTransferStartCommand`: asks the provider to send these segments.
    StateStart(StateTransferSegments),
    /// `StateTransferCancelCommand`: asks the provider to stop sending these segments.
    StateCancel(StateTransferSegments),
    /// `StateResponseCommand`: the state of some segments.
    StateResponse(StateResponse),
    /// A `BackupWriteCommand`: a primary owner's write for a backup owner.
    BackupWrite(BackupWrite),
    /// `BackupMultiKeyAckCommand` or `ExceptionAckCommand`: a backup owner's answer to the originator.
    Ack(Ack),
    /// A stream's command: `InitialPublisherCommand` and its kin.
    Stream(StreamCommand),
}

/// A `CacheRpcCommand`: a command addressed to one named cache on another node.
#[derive(Debug, Clone, PartialEq)]
pub struct CacheRpcCommand {
    /// The cache the command is for.
    pub cache_name: String,
    /// The command.
    pub payload: CacheRpcPayload,
}

impl CacheRpcCommand {
    /// A `SingleRpcCommand` carrying `command` to `cache_name`.
    pub fn single(cache_name: &str, command: WriteCommand) -> Self {
        Self { cache_name: cache_name.to_string(), payload: CacheRpcPayload::Single(command) }
    }

    fn command_id(&self) -> u8 {
        match self.payload {
            CacheRpcPayload::Single(_) => SINGLE_RPC_COMMAND_ID,
            CacheRpcPayload::ClusteredGet(_) => CLUSTERED_GET_COMMAND_ID,
            CacheRpcPayload::StateStart(_) => STATE_TRANSFER_START_COMMAND_ID,
            CacheRpcPayload::StateCancel(_) => STATE_TRANSFER_CANCEL_COMMAND_ID,
            CacheRpcPayload::StateResponse(_) => STATE_RESPONSE_COMMAND_ID,
            CacheRpcPayload::BackupWrite(ref c) => c.command_id(),
            CacheRpcPayload::Ack(ref c) => c.command_id(),
            CacheRpcPayload::Stream(ref c) => c.command_id(),
        }
    }

    /// Whether `buf` is a cache's own frame (`CacheRpcCommand`, `ID_INTERNAL` 36, or a triangle ack, 114) rather than a
    /// topology command (31).
    pub fn is_cache_rpc(buf: &[u8]) -> bool {
        Self::read_header(&mut ObjectInput::new(buf)).is_ok()
    }

    /// The frame's header up to the cache name: the command id, and whether it is a triangle ack.
    fn read_header(i: &mut ObjectInput) -> Result<(u8, bool)> {
        let mut peek = i.r;
        let ack = peek.read_unsigned_byte()? == crate::topology::wire::ID_INTERNAL && peek.read_unsigned_byte()? == ID_TRIANGLE_ACK;
        if ack {
            i.expect_internal(ID_TRIANGLE_ACK, "triangle ack header")?;
            Ok((i.r.read_unsigned_byte()?, true))
        } else {
            i.expect_internal(ID_CACHE_RPC_COMMAND, "CacheRpcCommand header")?;
            let _core = i.r.read_byte()?;
            Ok((i.r.read_short()? as u8, false))
        }
    }

    fn read_cache_name(i: &mut ObjectInput) -> Result<String> {
        let len = i.r.read_unsigned_byte()? as usize;
        let name = i.r.read_raw(len)?;
        String::from_utf8(name.to_vec()).map_err(|e| Error::Malformed(e.to_string()))
    }

    /// The cache name of a frame, without decoding its payload (a state chunk is large).
    pub fn peek_cache_name(buf: &[u8]) -> Result<String> {
        let mut i = ObjectInput::new(buf);
        Self::read_header(&mut i)?;
        Self::read_cache_name(&mut i)
    }

    /// `marshaller.objectToBuffer(command)`.
    ///
    /// # Panics
    /// If the cache name is longer than [`MAX_CACHE_NAME_LEN`]: [`check_cache_name`] refuses such a cache at its start.
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut o = ObjectOutput::new();
        if matches!(self.payload, CacheRpcPayload::Ack(_)) {
            o.write_internal_header(ID_TRIANGLE_ACK);
            o.w.write_unsigned_byte(self.command_id());
        } else {
            o.write_internal_header(ID_CACHE_RPC_COMMAND);
            o.w.write_byte(0);
            o.w.write_short(self.command_id() as i16);
        }
        // ByteString.writeObject
        let name = self.cache_name.as_bytes();
        let len = u8::try_from(name.len()).expect(CACHE_NAME_TOO_LONG);
        o.w.write_unsigned_byte(len);
        o.w.write_raw(name);
        match &self.payload {
            CacheRpcPayload::Single(c) => c.write(&mut o),
            CacheRpcPayload::ClusteredGet(g) => {
                o.write_cache_object(&g.key);
                match g.segment {
                    Some(s) => {
                        o.w.write_boolean(true);
                        o.write_unsigned_int(s as u32);
                    }
                    None => o.w.write_boolean(false),
                }
                o.w.write_long(flags::without_remotable(g.flags));
                o.w.write_boolean(g.is_write);
                o.w.write_int(g.topology_id);
            }
            CacheRpcPayload::StateStart(c) | CacheRpcPayload::StateCancel(c) => {
                o.write_int_set(&c.segments);
                o.w.write_int(c.topology_id);
            }
            CacheRpcPayload::StateResponse(c) => {
                marshall_size(&mut o.w, c.chunks.len() as i32);
                for chunk in &c.chunks {
                    o.write_state_chunk(chunk);
                }
                o.w.write_boolean(c.apply_state);
                o.w.write_int(c.topology_id);
            }
            CacheRpcPayload::BackupWrite(c) => c.write(&mut o),
            CacheRpcPayload::Ack(c) => c.write(&mut o),
            CacheRpcPayload::Stream(c) => c.write(&mut o),
        }
        o.into_bytes()
    }

    /// The keys, values and shipped function the command carries that the user marshaller wrote.
    pub fn user_values(&self) -> Vec<&UserValue> {
        fn add<'a>(out: &mut Vec<&'a UserValue>, objects: &[&'a CacheObject]) {
            out.extend(objects.iter().filter_map(|o| match o {
                CacheObject::User(u) => Some(u),
                _ => None,
            }));
        }
        let mut out = Vec::new();
        match &self.payload {
            CacheRpcPayload::Single(c) => match c {
                WriteCommand::Put(c) => add(&mut out, &[&c.key, &c.value]),
                WriteCommand::Compute(c) => {
                    add(&mut out, &[&c.key]);
                    out.push(&c.function.function);
                }
                WriteCommand::Replace(c) => add(&mut out, &[&c.key, &c.old_value, &c.new_value]),
                WriteCommand::Remove(c) => add(&mut out, &[&c.key, &c.value]),
                WriteCommand::RemoveExpired(c) => add(&mut out, &[&c.key, &c.value]),
                WriteCommand::Clear(_) => {}
                WriteCommand::PutMap(c) => out.extend(entry_values(&c.entries)),
            },
            CacheRpcPayload::ClusteredGet(g) => add(&mut out, &[&g.key]),
            CacheRpcPayload::StateResponse(s) => {
                for entry in s.chunks.iter().flat_map(|c| &c.entries) {
                    add(&mut out, &[&entry.key, &entry.value]);
                }
            }
            CacheRpcPayload::BackupWrite(b) => match &b.operation {
                BackupOperation::Write { key, value, .. } | BackupOperation::Replace { key, value, .. } | BackupOperation::RemoveExpired { key, value, .. } => add(&mut out, &[key, value]),
                BackupOperation::Remove { key, .. } => add(&mut out, &[key]),
                BackupOperation::Compute { key, function, .. } => {
                    add(&mut out, &[key]);
                    out.push(&function.function);
                }
                BackupOperation::PutMap { entries, .. } => out.extend(entry_values(entries)),
                BackupOperation::Noop => {}
            },
            CacheRpcPayload::Stream(c) => out = c.user_values(),
            CacheRpcPayload::StateStart(_) | CacheRpcPayload::StateCancel(_) | CacheRpcPayload::Ack(_) => {}
        }
        out
    }

    /// Reads a command from its bytes.
    pub fn from_bytes(buf: &[u8]) -> Result<Self> {
        let mut i = ObjectInput::new(buf);
        let (id, ack) = Self::read_header(&mut i)?;
        let cache_name = Self::read_cache_name(&mut i)?;
        if ack {
            return Ok(Self { cache_name, payload: CacheRpcPayload::Ack(Ack::read(&mut i, id)?) });
        }
        let payload = match id {
            SINGLE_RPC_COMMAND_ID => CacheRpcPayload::Single(WriteCommand::read(&mut i)?),
            CLUSTERED_GET_COMMAND_ID => {
                let key = i.read_cache_object()?;
                let segment = if i.r.read_boolean()? { Some(i.read_unsigned_int()? as i32) } else { None };
                let flags = i.r.read_long()?;
                let is_write = i.r.read_boolean()?;
                let topology_id = i.r.read_int()?;
                CacheRpcPayload::ClusteredGet(ClusteredGet { key, segment, flags, is_write, topology_id })
            }
            STATE_TRANSFER_START_COMMAND_ID | STATE_TRANSFER_CANCEL_COMMAND_ID => {
                let segments = i.read_int_set()?;
                let topology_id = i.r.read_int()?;
                let c = StateTransferSegments { topology_id, segments };
                if id == STATE_TRANSFER_START_COMMAND_ID { CacheRpcPayload::StateStart(c) } else { CacheRpcPayload::StateCancel(c) }
            }
            STATE_RESPONSE_COMMAND_ID => {
                let n = unmarshall_size(&mut i.r)?;
                let chunks = (0..n.max(0)).map(|_| i.read_state_chunk()).collect::<Result<Vec<_>>>()?;
                let apply_state = i.r.read_boolean()?;
                let topology_id = i.r.read_int()?;
                CacheRpcPayload::StateResponse(StateResponse { topology_id, chunks, apply_state })
            }
            triangle::SINGLE_KEY_BACKUP_WRITE_COMMAND_ID | triangle::PUT_MAP_BACKUP_WRITE_COMMAND_ID | triangle::BACKUP_NOOP_COMMAND_ID => CacheRpcPayload::BackupWrite(BackupWrite::read(&mut i, id)?),
            stream::INITIAL_PUBLISHER_COMMAND_ID
            | stream::NEXT_PUBLISHER_COMMAND_ID
            | stream::CANCEL_PUBLISHER_COMMAND_ID
            | stream::REDUCTION_PUBLISHER_COMMAND_ID => CacheRpcPayload::Stream(StreamCommand::read(&mut i, id)?),
            other => return Err(Error::UnknownTag { what: "cache rpc command id", value: other as i64 }),
        };
        Ok(Self { cache_name, payload })
    }
}

/// The user objects among the keys and values of a `putAll`.
fn entry_values(entries: &[(CacheObject, CacheObject)]) -> impl Iterator<Item = &UserValue> {
    entries.iter().flat_map(|(key, value)| [key, value]).filter_map(|o| match o {
        CacheObject::User(u) => Some(u),
        _ => None,
    })
}
