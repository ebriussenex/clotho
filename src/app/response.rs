use std::collections::HashMap;

use thiserror::Error;
use tokio_util::bytes::Bytes;

#[derive(Debug)]
pub struct CommandReply {
    pub src: String,
    pub in_reply_to: u64,
    pub result: Result<CommandResponse, CommandError>,
}

#[derive(Debug, Clone)]
pub enum CommandResponse {
    Send(SendRes),
    Poll(PollRes),
    CommitOffsets(CommitOffsetsRes),
    ListCommittedOffsets(ListCommittedOffsetsRes),
}

#[derive(Debug, Clone)]
pub struct SendRes {
    pub offset: u64,
}

#[derive(Debug, Clone)]
pub struct PollRes {
    pub msgs: HashMap<String, (u64, Vec<Bytes>)>,
}

#[derive(Debug, Clone)]
pub struct CommitOffsetsRes;

#[derive(Debug, Clone)]
pub struct ListCommittedOffsetsRes {
    pub offsets: HashMap<String, u64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum CommandError {
    #[error(transparent)]
    Definite(#[from] Definite),
    #[error(transparent)]
    Retryable(#[from] Retryable),
    #[error(transparent)]
    Indefinite(#[from] Indefinite),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum Definite {
    #[error("malformed request")]
    Malformed,
    #[error("node does not own the key")]
    WrongOwner,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum Retryable {
    #[error("node is overloaded")]
    Overloaded,
    #[error("node is shutting down")]
    ShuttingDown,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum Indefinite {
    #[error("owner did not reply in time")]
    OwnerTimeout,
    #[error("node is shutting down, owner may have executed the command")]
    ForwardCancelled,
    #[error("unexpected reply from owner")]
    UnexpectedReply,
    #[error("commit partially applied")]
    PartiallyApplied,
    #[error("unrecognized error")]
    Unrecognized,
    #[error("internal error, the command may have been executed")]
    Internal,
}
