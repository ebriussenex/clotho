use crate::{
    app::{App, AppCommand, AppErr, Definite, Ownership, ReplyContext, Retryable},
    io::{IoError, MessageReader, MessageWriter},
    logs::{Store, StoreConfig},
    maelstrom::protocol::wire::{Msg, Payload},
    message::{self, DropReason, Incoming},
    offsets::CommittedOffsets,
    transport::{self, Delivery, RetryPolicy, Transport, TransportErr},
};

use std::{sync::Arc, time::Duration};

use thiserror::Error;
use tokio::{
    signal::unix::{SignalKind, signal},
    sync::mpsc::{self, error::TrySendError},
    task::{JoinError, JoinSet},
};
use tokio_util::sync::CancellationToken;

#[derive(Debug, Error)]
pub enum NodeErr {
    #[error("can't listen for stop signals: {0}")]
    Signal(#[source] std::io::Error),
    #[error(transparent)]
    Handle(#[from] HandleErr),
}

#[derive(Debug, Error)]
pub enum HandleErr {
    #[error("node task ended abnormally: {0}")]
    Join(#[from] JoinError),
    #[error(transparent)]
    App(#[from] AppErr),
    #[error(transparent)]
    Transport(#[from] TransportErr),
    #[error(transparent)]
    Io(#[from] IoError),
}

pub struct Config {
    poll_max_msgs_size: usize,
    rpc: RetryPolicy,
    max_in_flight_commands: usize,
    command_queue_capacity: usize,
    ownership_seed: u64,
    shutdown_grace: Duration,
}

impl Default for Config {
    fn default() -> Self {
        Config {
            poll_max_msgs_size: 100,
            rpc: RetryPolicy::default(),
            max_in_flight_commands: 64,
            command_queue_capacity: 32,
            ownership_seed: 0,
            shutdown_grace: Duration::from_secs(10),
        }
    }
}

/// # Errors
///
/// - [`NodeErr::Signal`] if SIGINT or SIGTERM can't be listened to; the node doesn't start.
/// - [`NodeErr::Handle`] with the first error of a task, returned after the node stopped.
pub async fn run<R, W>(
    config: Config,
    node_id: &str,
    peer_ids: &[String],
    reader: R,
    writer: W,
) -> Result<(), NodeErr>
where
    R: MessageReader,
    W: MessageWriter,
{
    let mut interrupt = signal(SignalKind::interrupt()).map_err(NodeErr::Signal)?;
    let mut terminate = signal(SignalKind::terminate()).map_err(NodeErr::Signal)?;

    let (write_tx, write_rx) = mpsc::channel(32);
    let (command_tx, command_rx) = mpsc::channel(config.command_queue_capacity.max(1));

    let mut node_tasks = JoinSet::new();
    let token = CancellationToken::new();
    let transport = Transport::new(write_tx, config.rpc, transport::new_incarnation());
    let logs = Store::new(StoreConfig::default(), token.child_token());
    let committed_offsets = CommittedOffsets::new();
    let ownership = Ownership::new(
        node_id.to_owned(),
        peer_ids.iter().cloned(),
        config.ownership_seed,
    );

    let node_id: Arc<str> = Arc::from(node_id);
    let shutdown_grace = config.shutdown_grace;

    node_tasks.spawn({
        let token = token.clone();
        let transport = transport.clone();
        async move { receive_and_dispatch(token, command_tx, transport, reader).await }
    });

    node_tasks.spawn(async move { write(writer, write_rx, node_id.as_ref()).await });

    // NOTE: the app gets the last `transport`: the writer finishes once the reader and the app are gone
    node_tasks.spawn({
        let token = token.clone();

        async move {
            App::new(
                logs,
                transport,
                committed_offsets,
                ownership,
                config.poll_max_msgs_size,
                config.max_in_flight_commands,
            )
            .run(token, command_rx)
            .await
            .map_err(HandleErr::from)
        }
    });

    let outcome: Result<(), HandleErr> = tokio::select! {
        biased;

        result = async {
            while let Some(joined) = node_tasks.join_next().await {
                joined.map_err(HandleErr::from).flatten()?;
            }
            Ok(())
        } => result,
        _ = interrupt.recv() => Ok(()),
        _ = terminate.recv() => Ok(()),
    };

    token.cancel();
    let stopped = tokio::time::timeout(shutdown_grace, async {
        while let Some(joined) = node_tasks.join_next().await {
            if let Err(e) = joined.map_err(HandleErr::from).flatten() {
                tracing::warn!(error = %e, "node task failed while stopping");
            }
        }
    })
    .await;

    if stopped.is_err() {
        tracing::warn!("node did not stop in time, aborting its tasks");
    }

    Ok(outcome?)
}

async fn receive_and_dispatch(
    token: CancellationToken,
    command_tx: mpsc::Sender<AppCommand>,
    transport: Transport,
    mut reader: impl MessageReader,
) -> Result<(), HandleErr> {
    loop {
        let msg = tokio::select! {
            biased;

            _ = token.cancelled() => return Ok(()),
            msg = reader.next::<Payload>() => msg,
        };

        match msg {
            Ok(Some(msg)) => dispatch(msg, &command_tx, &transport).await?,
            Ok(None) => return Ok(()),
            Err(IoError::Malformed {
                src,
                msg_id,
                source,
            }) => {
                tracing::warn!(?src, ?msg_id, error = %source, "malformed message");
                if let (Some(dest), Some(in_reply_to)) = (src, msg_id) {
                    let reply_ctx = ReplyContext {
                        dest,
                        in_reply_to,
                        request: None,
                    };
                    transport
                        .reply_error(Definite::Malformed.into(), reply_ctx)
                        .await?;
                }
            }
            Err(e) => return Err(e.into()),
        }
    }
}

async fn dispatch(
    msg: Msg<Payload>,
    command_tx: &mpsc::Sender<AppCommand>,
    transport: &Transport,
) -> Result<(), HandleErr> {
    let src = msg.src.clone();
    match msg.classify() {
        Ok(Incoming::AppCommand(command)) => {
            if transport.deduplicate(&command.reply_ctx).await? == Delivery::Duplicate {
                return Ok(());
            }

            match command_tx.try_send(command) {
                Ok(()) => Ok(()),
                Err(TrySendError::Full(command)) => {
                    tracing::warn!(src = %command.reply_ctx.dest, "command queue is full, rejecting command");
                    let error = Retryable::Overloaded.into();
                    Ok(transport.reply_error(error, command.reply_ctx).await?)
                }
                Err(TrySendError::Closed(command)) => {
                    let error = Retryable::ShuttingDown.into();
                    Ok(transport.reply_error(error, command.reply_ctx).await?)
                }
            }
        }
        Ok(Incoming::CommandReply(reply)) => {
            tracing::debug!(src = %reply.src, in_reply_to = reply.in_reply_to, "received command reply");
            transport.register_reply(reply.in_reply_to, reply.result);
            Ok(())
        }
        Err(DropReason::NoMsgId) => {
            tracing::warn!(%src, "dropping command without msg_id");
            Ok(())
        }
        Err(DropReason::NoInReplyTo) => {
            tracing::warn!(%src, "dropping reply without in_reply_to");
            Ok(())
        }
        Err(DropReason::ClientReply) => {
            tracing::warn!(%src, "dropping client-protocol reply, the node sends no client requests");
            Ok(())
        }
    }
}

/// # Errors
///
/// [`HandleErr::Io`] if a message can't be serialized or written.
async fn write(
    mut writer: impl MessageWriter,
    mut write_rx: mpsc::Receiver<message::Outgoing>,
    node_id: &str,
) -> Result<(), HandleErr> {
    while let Some(msg) = write_rx.recv().await {
        writer.send(msg.into_msg(node_id)).await?;
    }
    Ok(())
}
