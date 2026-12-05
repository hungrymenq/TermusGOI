pub mod auth;
pub mod book;
pub mod wire;

pub use rkyv;
/// Идентификатор исполняемой стратегии, общий для редактора, заявок и ядра.
pub const EMA_STRATEGY_ID: &str = "EMA-CROSS-001";
/// Расширение JSON Schema, которым ядро отмечает параметры зарегистрированной стратегии.
pub const RUNTIME_SCHEMA_KEY: &str = "x-nautilus-runtime";

pub use auth::{
    format_spki_sha256, generate_auth_token, hash_auth_token, verify_auth_token,
    verify_spki_fingerprint,
};
pub use book::{BookLevel, ClientBookReconstructor, ReconstructedBook};
pub use wire::{
    AdapterKind, BridgeClientMsg, BridgeServerMsg, ExecutionUpdate, InstrumentMeta,
    ManualTradingCommand, MarketDataUpdate, NodeMode, OrderSideWire, OrderTypeWire,
    StrategySchemaMeta, TimeInForceWire, WireAccountBalance, WireAccountState, WireBar,
    WireBookAction, WireBookDelta, WireHistoryBar, WireOrderRow, WireOrderStatus, WireQuoteTick,
    WireTickerStats, WireTradeTick, PROTOCOL_VERSION,
};

use thiserror::Error;

/// Maximum wire frame size (16 MiB) to guard against malformed payloads.
pub const MAX_FRAME_BYTES: usize = 16 * 1024 * 1024;

#[derive(Debug, Error)]
pub enum ProtoError {
    #[error("frame exceeds maximum size ({0} bytes)")]
    FrameTooLarge(usize),
    #[error("rkyv serialization error: {0}")]
    Serialize(String),
    #[error("rkyv deserialization error: {0}")]
    Deserialize(String),
    #[error("unexpected EOF reading frame")]
    UnexpectedEof,
}

/// Serialize a message with `rkyv` and prepend a 4-byte big-endian length header.
pub fn encode_frame<T>(msg: &T) -> Result<Vec<u8>, ProtoError>
where
    T: for<'a> rkyv::Serialize<
        rkyv::rancor::Strategy<
            rkyv::ser::Serializer<
                rkyv::util::AlignedVec,
                rkyv::ser::allocator::ArenaHandle<'a>,
                rkyv::ser::sharing::Share,
            >,
            rkyv::rancor::Error,
        >,
    >,
{
    let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(msg)
        .map_err(|e| ProtoError::Serialize(e.to_string()))?;
    if bytes.len() > MAX_FRAME_BYTES {
        return Err(ProtoError::FrameTooLarge(bytes.len()));
    }
    let mut out = Vec::with_capacity(4 + bytes.len());
    out.extend_from_slice(&(bytes.len() as u32).to_be_bytes());
    out.extend_from_slice(&bytes);
    Ok(out)
}

/// Validate and deserialize a raw payload (without the 4-byte length prefix).
pub fn decode_payload<T>(payload: &[u8]) -> Result<T, ProtoError>
where
    T: rkyv::Archive,
    T::Archived: for<'a> rkyv::bytecheck::CheckBytes<
            rkyv::rancor::Strategy<
                rkyv::validation::Validator<
                    rkyv::validation::archive::ArchiveValidator<'a>,
                    rkyv::validation::shared::SharedValidator,
                >,
                rkyv::rancor::Error,
            >,
        > + rkyv::Deserialize<T, rkyv::rancor::Strategy<rkyv::de::Pool, rkyv::rancor::Error>>,
{
    if payload.len() > MAX_FRAME_BYTES {
        return Err(ProtoError::FrameTooLarge(payload.len()));
    }
    rkyv::from_bytes::<T, rkyv::rancor::Error>(payload)
        .map_err(|e| ProtoError::Deserialize(e.to_string()))
}
