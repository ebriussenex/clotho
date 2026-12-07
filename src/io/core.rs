use serde::{Serialize, de::DeserializeOwned};
use thiserror::Error;

use crate::io::stdio::StdioErr;
use crate::maelstrom::protocol::wire::Msg;

#[derive(Debug, Error)]
pub enum IoError {
    #[error(transparent)]
    StdIo(#[from] StdioErr),
    #[error("malformed message (src: {src:?}, msg_id: {msg_id:?}): {source}")]
    Malformed {
        src: Option<String>,
        msg_id: Option<u64>,
        #[source]
        source: serde_json::Error,
    },
}

pub trait MessageReader: Send + 'static {
    /// # Errors
    ///
    /// [`IoError::Malformed`] if the message can't be decoded, [`IoError::StdIo`] if reading
    /// failed.
    fn next<'a, T: DeserializeOwned + 'a>(
        &'a mut self,
    ) -> impl Future<Output = Result<Option<Msg<T>>, IoError>> + Send + 'a;
}

pub trait MessageWriter: Send + 'static {
    /// # Errors
    ///
    /// [`IoError::StdIo`] if the message can't be serialized or written.
    fn send<T: Serialize + Send>(
        &mut self,
        msg: Msg<T>,
    ) -> impl Future<Output = Result<(), IoError>> + Send;
}
