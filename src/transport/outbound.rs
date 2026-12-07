use std::{
    sync::{
        Arc,
        atomic::{self, AtomicU64},
    },
    time::Duration,
};

use backon::{BackoffBuilder, ExponentialBuilder};
use thiserror::Error;
use tokio::{sync::mpsc, time::Instant};
use tokio_util::sync::CancellationToken;

use crate::{
    app::{Command, CommandError, CommandResponse, Definite, ReplyContext, Request, Retryable},
    message::Outgoing,
};

use super::{
    pending::{PendingTable, Reply},
    reply_cache::{Admission, ReplyCache},
    request::{OutboundRequests, PeerRequest},
};

#[derive(Debug, Error)]
pub enum TransportErr {
    #[error("got response which was not awaited")]
    NotAwaited,
    #[error("response sender dropped: {0}")]
    SenderDropped(&'static str),
    #[error("failed to send to {channel} channel")]
    ChanSend { channel: &'static str },
}

impl TransportErr {
    pub fn chan_send<T>(channel: &'static str) -> Self {
        tracing::error!(
            channel,
            payload_type = std::any::type_name::<T>(),
            "channel send failed"
        );
        Self::ChanSend { channel }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct RetryPolicy {
    pub attempt_timeout: Duration,
    pub deadline: Duration,
    pub min_backoff: Duration,
    pub max_backoff: Duration,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            attempt_timeout: Duration::from_millis(300),
            deadline: Duration::from_secs(2),
            min_backoff: Duration::from_millis(20),
            max_backoff: Duration::from_millis(200),
        }
    }
}

impl RetryPolicy {
    fn backoff(&self) -> ExponentialBuilder {
        ExponentialBuilder::new()
            .with_min_delay(self.min_backoff)
            .with_max_delay(self.max_backoff)
            .with_jitter()
            .without_max_times()
    }
}

#[derive(Clone)]
pub struct Transport {
    msg_id: Arc<AtomicU64>,
    write_tx: mpsc::Sender<Outgoing>,
    config: RetryPolicy,
    pending: PendingTable,
    outbound: Arc<OutboundRequests>,
    replies: Arc<ReplyCache>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Delivery {
    First,
    Duplicate,
}

enum Waited {
    Done(Result<CommandResponse, FwdErr>),
    Retry,
}

#[derive(Debug, Error)]
pub enum FwdErr {
    #[error("peer replied with an error: {0}")]
    Remote(RemoteErr),
    #[error("peer sent an unexpected reply")]
    Unexpected,
    #[error("forward cancelled")]
    Cancelled,
    #[error("peer did not reply in time")]
    Timeout,
    #[error(transparent)]
    Transport(#[from] TransportErr),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum RemoteErr {
    #[error("peer does not own the key")]
    WrongOwner,
    #[error("peer rejected the request as malformed")]
    Malformed,
    #[error("peer is shutting down")]
    ShuttingDown,
}

impl Transport {
    pub fn new(write_tx: mpsc::Sender<Outgoing>, config: RetryPolicy, incarnation: u64) -> Self {
        Self {
            msg_id: Arc::new(AtomicU64::new(1)),
            write_tx,
            config,
            pending: PendingTable::new(),
            outbound: Arc::new(OutboundRequests::new(incarnation)),
            replies: Arc::new(ReplyCache::default()),
        }
    }

    /// # Errors
    ///
    /// - [`FwdErr::Remote`] if the peer replied with an error other than overloaded.
    /// - [`FwdErr::Unexpected`] if the reply is not expected response type or known error message.
    /// - [`FwdErr::Timeout`] if no reply came before the deadline.
    /// - [`FwdErr::Cancelled`] if `token` was cancelled.
    /// - [`FwdErr::Transport`] if the output task is gone.
    pub async fn forward<Q: Request>(
        &self,
        token: &CancellationToken,
        dest: &str,
        request: Q,
    ) -> Result<Q::Response, FwdErr> {
        let response = self
            .forward_command(token, dest, request.into())
            .await
            .inspect_err(|error| match error {
                FwdErr::Remote(RemoteErr::WrongOwner) => {
                    tracing::error!(dest, %error, "nodes disagree on key ownership");
                }
                _ => tracing::warn!(dest, %error, "forward failed"),
            })?;
        Q::Response::try_from(response).map_err(|response| {
            tracing::error!(
                dest,
                ?response,
                "peer replied with a response of a wrong type"
            );
            FwdErr::Unexpected
        })
    }

    async fn forward_command(
        &self,
        token: &CancellationToken,
        dest: &str,
        command: Command,
    ) -> Result<CommandResponse, FwdErr> {
        let request = self.outbound.begin();
        let (reply_tx, mut reply_rx) = mpsc::unbounded_channel();
        let mut attempts = self.pending.attempts();
        let deadline = Instant::now() + self.config.deadline;
        let mut backoff = self.config.backoff().build();
        let mut attempt: u32 = 0;

        loop {
            attempt = attempt.saturating_add(1);
            let msg_id = self.next_msg_id();
            attempts.add(msg_id, reply_tx.clone());
            self.write(Outgoing::Forward {
                command: command.clone(),
                msg_id,
                dest: dest.to_owned(),
                request_id: request.id(),
                watermark: self.outbound.watermark(),
            })
            .await?;

            let attempt_end = deadline.min(Instant::now() + self.config.attempt_timeout);
            if let Waited::Done(result) = wait_reply(token, &mut reply_rx, attempt_end, true).await
            {
                return result;
            }

            let now = Instant::now();
            let retry_at = backoff
                .next()
                .map_or(deadline, |delay| deadline.min(now + delay));
            if let Waited::Done(result) = wait_reply(token, &mut reply_rx, retry_at, false).await {
                return result;
            }

            if Instant::now() >= deadline {
                tracing::warn!(
                    dest,
                    seq = request.id().seq,
                    attempts = attempt,
                    "forward deadline exceeded"
                );
                return Err(FwdErr::Timeout);
            }
            tracing::debug!(dest, seq = request.id().seq, attempt, "retrying forward");
        }
    }

    /// # Errors
    ///
    /// [`TransportErr::ChanSend`] if replaying a remembered reply fails because the output task
    /// is gone.
    pub async fn deduplicate(&self, reply_ctx: &ReplyContext) -> Result<Delivery, TransportErr> {
        let Some(request) = deduplicated(reply_ctx.request) else {
            return Ok(Delivery::First);
        };

        match self.replies.admit(&reply_ctx.dest, request) {
            Admission::Execute => Ok(Delivery::First),
            Admission::Replay(response) => {
                tracing::debug!(origin = %reply_ctx.dest, seq = request.id.seq, "replaying reply to a retried request");
                self.write(Outgoing::ForwardReply {
                    msg_id: self.next_msg_id(),
                    response: Arc::unwrap_or_clone(response),
                    in_reply_to: reply_ctx.in_reply_to,
                    dest: reply_ctx.dest.clone(),
                })
                .await?;
                Ok(Delivery::Duplicate)
            }
            Admission::InProgress => {
                tracing::debug!(origin = %reply_ctx.dest, seq = request.id.seq, "dropping retry of a request in progress");
                Ok(Delivery::Duplicate)
            }
            Admission::Stale => {
                tracing::debug!(origin = %reply_ctx.dest, seq = request.id.seq, "dropping request no longer awaited");
                Ok(Delivery::Duplicate)
            }
        }
    }

    /// # Errors
    ///
    /// [`TransportErr::ChanSend`] if the output task is gone.
    pub async fn reply(
        &self,
        response: CommandResponse,
        reply_ctx: ReplyContext,
    ) -> Result<(), TransportErr> {
        let ReplyContext {
            dest,
            in_reply_to,
            request,
        } = reply_ctx;

        let msg_id = self.next_msg_id();
        let outgoing = match request {
            None => Outgoing::CommandReply {
                msg_id,
                response,
                in_reply_to,
                dest,
            },
            Some(request) => {
                if request.deduplicate {
                    self.replies
                        .complete(&dest, request.id, Arc::new(response.clone()));
                }
                Outgoing::ForwardReply {
                    msg_id,
                    response,
                    in_reply_to,
                    dest,
                }
            }
        };
        self.write(outgoing).await
    }

    /// # Errors
    ///
    /// [`TransportErr::ChanSend`] if the output task is gone.
    pub async fn reply_error(
        &self,
        error: CommandError,
        reply_ctx: ReplyContext,
    ) -> Result<(), TransportErr> {
        let ReplyContext {
            dest,
            in_reply_to,
            request,
        } = reply_ctx;

        if let Some(request) = deduplicated(request) {
            self.replies.abandon(&dest, request.id);
        }

        self.write(Outgoing::ErrorReply {
            msg_id: self.next_msg_id(),
            error,
            in_reply_to,
            dest,
        })
        .await
    }

    pub fn register_reply(&self, in_reply_to: u64, reply: Reply) {
        if let Err(TransportErr::NotAwaited) = self.pending.register(in_reply_to, reply) {
            tracing::debug!(msg_id = in_reply_to, "ignoring reply nobody waits for");
        }
    }

    async fn write(&self, outgoing: Outgoing) -> Result<(), TransportErr> {
        self.write_tx
            .send(outgoing)
            .await
            .map_err(|_| TransportErr::chan_send::<Outgoing>("write_tx"))
    }

    fn next_msg_id(&self) -> u64 {
        self.msg_id.fetch_add(1, atomic::Ordering::Relaxed)
    }
}

async fn wait_reply(
    token: &CancellationToken,
    reply_rx: &mut mpsc::UnboundedReceiver<Reply>,
    until: Instant,
    stop_on_retryable: bool,
) -> Waited {
    loop {
        tokio::select! {
            biased;
            _ = token.cancelled() => return Waited::Done(Err(FwdErr::Cancelled)),
            reply = reply_rx.recv() => match reply {
                Some(Ok(response)) => return Waited::Done(Ok(response)),
                Some(Err(error)) => match error {
                    CommandError::Retryable(Retryable::Overloaded) => {
                        tracing::debug!(%error, "peer is overloaded");
                        if stop_on_retryable {
                            return Waited::Retry;
                        }
                    }
                    CommandError::Retryable(Retryable::ShuttingDown) => {
                        return Waited::Done(Err(FwdErr::Remote(RemoteErr::ShuttingDown)));
                    }
                    CommandError::Definite(Definite::WrongOwner) => {
                        return Waited::Done(Err(FwdErr::Remote(RemoteErr::WrongOwner)));
                    }
                    CommandError::Definite(Definite::Malformed) => {
                        return Waited::Done(Err(FwdErr::Remote(RemoteErr::Malformed)));
                    }
                    CommandError::Indefinite(_) => return Waited::Done(Err(FwdErr::Unexpected)),
                },
                None => {
                    return Waited::Done(Err(FwdErr::Transport(TransportErr::SenderDropped("forward reply"))));
                }
            },
            _ = tokio::time::sleep_until(until) => return Waited::Retry,
        }
    }
}

fn deduplicated(request: Option<PeerRequest>) -> Option<PeerRequest> {
    request.filter(|request| request.deduplicate)
}
