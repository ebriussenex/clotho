use std::{collections::HashMap, sync::Arc};

use thiserror::Error;
use tokio::{
    sync::mpsc,
    task::{JoinError, JoinSet},
};
use tokio_util::sync::CancellationToken;

use crate::{
    app::{
        command::{CommitOffsetsCommand, ListCommittedOffsetsCommand},
        fan_out::FanOut,
        ownership::{Owner, Ownership, Partitioned},
        response::{CommandError, Definite, Indefinite, Retryable},
    },
    logs::{StorageErr, Store},
    offsets::CommittedOffsets,
    transport::{FwdErr, RemoteErr, Transport, TransportErr},
};

use super::command::{AppCommand, Command, CommandSource, PollCommand, SendCommand};
use super::response::{
    CommandResponse, CommitOffsetsRes, ListCommittedOffsetsRes, PollRes, SendRes,
};

#[derive(Debug, Error)]
pub enum AppErr {
    #[error(transparent)]
    Forward(#[from] FwdErr),
    #[error(transparent)]
    Storage(#[from] StorageErr),
    #[error(transparent)]
    Transport(#[from] TransportErr),
    #[error("command handler task failed: {0}")]
    Join(#[from] JoinError),
    #[error("node does not own the key")]
    WrongOwner,
    #[error("command partially applied")]
    PartiallyApplied,
}

pub struct App {
    logs: Store,
    transport: Transport,
    committed_offsets: CommittedOffsets,
    ownership: Ownership,
    poll_max_msgs_size: usize,
    max_in_flight: usize,
}

impl App {
    pub fn new(
        logs: Store,
        transport: Transport,
        committed_offsets: CommittedOffsets,
        ownership: Ownership,
        poll_max_msgs_size: usize,
        max_in_flight: usize,
    ) -> Self {
        Self {
            logs,
            transport,
            committed_offsets,
            ownership,
            poll_max_msgs_size,
            max_in_flight: max_in_flight.max(1),
        }
    }

    /// # Errors
    ///
    /// The first [`AppErr`] of a handler. The other handlers are then cancelled and awaited;
    /// their errors are only logged.
    pub async fn run(
        self,
        token: CancellationToken,
        mut command_rx: mpsc::Receiver<AppCommand>,
    ) -> Result<(), AppErr> {
        let app = Arc::new(self);
        let handlers_token = token.child_token();
        let mut handlers = JoinSet::new();

        let result = loop {
            let has_capacity = handlers.len() < app.max_in_flight;

            tokio::select! {
                biased;
                _ = token.cancelled() => break Ok(()),
                Some(joined) = handlers.join_next() => {
                    if let Err(e) = joined.map_err(AppErr::from).flatten() {
                        break Err(e);
                    }
                }
                command = command_rx.recv(), if has_capacity => match command {
                    Some(command) => {
                        let app = Arc::clone(&app);
                        let token = handlers_token.clone();
                        handlers.spawn(async move { app.handle(&token, command).await });
                    }
                    None => break Ok(()),
                },
            }
        };

        if result.is_err() {
            handlers_token.cancel();
        }

        app.reject_queued(&mut command_rx).await;
        while let Some(joined) = handlers.join_next().await {
            if let Err(e) = joined.map_err(AppErr::from).flatten() {
                tracing::warn!(error = %e, "command handler failed while app was stopping");
            }
        }
        if app.logs.shutdown().await.is_err() {
            tracing::warn!("log storage did not finish accepted appends in time");
        }

        result
    }

    async fn reject_queued(&self, command_rx: &mut mpsc::Receiver<AppCommand>) {
        command_rx.close();
        while let Some(command) = command_rx.recv().await {
            let error = Retryable::ShuttingDown.into();
            if let Err(e) = self.transport.reply_error(error, command.reply_ctx).await {
                tracing::warn!(error = %e, "can't reject a queued command");
                return;
            }
        }
    }

    async fn handle(&self, token: &CancellationToken, command: AppCommand) -> Result<(), AppErr> {
        let AppCommand {
            reply_ctx,
            kind,
            source,
        } = command;

        let response = match kind {
            Command::Send(command) => self
                .handle_send(token, source, command)
                .await
                .map(CommandResponse::from),
            Command::Poll(command) => self
                .handle_poll(token, source, command)
                .await
                .map(CommandResponse::from),
            Command::CommitOffsets(command) => self
                .handle_commit_offsets(token, source, command)
                .await
                .map(CommandResponse::from),
            Command::ListCommittedOffsets(command) => self
                .handle_list_committed_offsets(token, source, command)
                .await
                .map(CommandResponse::from),
        };

        let error = match response {
            Ok(response) => return Ok(self.transport.reply(response, reply_ctx).await?),
            Err(error) => error,
        };

        let reply = Self::map_err_reply(&error);
        let sent = self.transport.reply_error(reply, reply_ctx).await;
        if let CommandError::Indefinite(Indefinite::Internal) = reply {
            if let Err(reply_err) = sent {
                tracing::warn!(%reply_err, "can't report a fatal error to the sender");
            }
            return Err(error);
        }
        Ok(sent?)
    }

    fn map_err_reply(error: &AppErr) -> CommandError {
        match error {
            AppErr::Forward(forward) => match forward {
                FwdErr::Remote(RemoteErr::WrongOwner) => {
                    CommandError::Definite(Definite::WrongOwner)
                }
                FwdErr::Remote(RemoteErr::Malformed) | FwdErr::Unexpected => {
                    CommandError::Indefinite(Indefinite::UnexpectedReply)
                }
                FwdErr::Remote(RemoteErr::ShuttingDown) => {
                    CommandError::Retryable(Retryable::ShuttingDown)
                }
                FwdErr::Cancelled => CommandError::Indefinite(Indefinite::ForwardCancelled),
                FwdErr::Timeout => CommandError::Indefinite(Indefinite::OwnerTimeout),
                FwdErr::Transport(_) => CommandError::Indefinite(Indefinite::Internal),
            },
            AppErr::Storage(StorageErr::ShuttingDown) => {
                CommandError::Retryable(Retryable::ShuttingDown)
            }
            AppErr::Storage(StorageErr::InternalError) | AppErr::Transport(_) | AppErr::Join(_) => {
                CommandError::Indefinite(Indefinite::Internal)
            }
            AppErr::WrongOwner => CommandError::Definite(Definite::WrongOwner),
            AppErr::PartiallyApplied => CommandError::Indefinite(Indefinite::PartiallyApplied),
        }
    }

    async fn handle_send(
        &self,
        token: &CancellationToken,
        source: CommandSource,
        command: SendCommand,
    ) -> Result<SendRes, AppErr> {
        match (self.ownership.owner(&command.key), source) {
            (Owner::Local, _) => {
                let offset = self.logs.append(&command.key, command.msg).await?;
                Ok(SendRes { offset })
            }
            (Owner::Remote(owner), CommandSource::Client) => {
                Ok(self.transport.forward(token, owner, command).await?)
            }
            (Owner::Remote(_), CommandSource::Peer) => Err(AppErr::WrongOwner),
        }
    }

    async fn handle_poll(
        &self,
        token: &CancellationToken,
        source: CommandSource,
        command: PollCommand,
    ) -> Result<PollRes, AppErr> {
        let parts: Partitioned<HashMap<_, _>> = self
            .ownership
            .partition(command.offsets, |(key, _)| key.as_str());
        let has_remote = !parts.remote.is_empty();

        match (source, has_remote) {
            (_, false) => {
                let msgs = self.logs.poll(parts.local, self.poll_max_msgs_size);
                Ok(PollRes { msgs })
            }
            (CommandSource::Client, true) => {
                let peer_poll = |offsets| PollCommand { offsets };
                let remote = FanOut::scatter(&self.transport, token, parts.remote, peer_poll);
                let mut msgs = self.logs.poll(parts.local, self.poll_max_msgs_size);

                for part in remote.join().await.into_iter().filter_map(Result::ok) {
                    msgs.extend(part.msgs);
                }

                Ok(PollRes { msgs })
            }
            (CommandSource::Peer, true) => Err(AppErr::WrongOwner),
        }
    }

    async fn handle_list_committed_offsets(
        &self,
        token: &CancellationToken,
        source: CommandSource,
        command: ListCommittedOffsetsCommand,
    ) -> Result<ListCommittedOffsetsRes, AppErr> {
        let parts: Partitioned<Vec<_>> = self.ownership.partition(command.keys, String::as_str);
        let has_remote = !parts.remote.is_empty();

        match (source, has_remote) {
            (_, false) => {
                let offsets = self.committed_offsets.list(parts.local);
                Ok(ListCommittedOffsetsRes { offsets })
            }
            (CommandSource::Client, true) => {
                let peer_list = |keys| ListCommittedOffsetsCommand { keys };
                let remote = FanOut::scatter(&self.transport, token, parts.remote, peer_list);
                let mut offsets = self.committed_offsets.list(parts.local);

                for part in remote.join().await {
                    offsets.extend(part?.offsets);
                }

                Ok(ListCommittedOffsetsRes { offsets })
            }
            (CommandSource::Peer, true) => Err(AppErr::WrongOwner),
        }
    }

    async fn handle_commit_offsets(
        &self,
        token: &CancellationToken,
        source: CommandSource,
        command: CommitOffsetsCommand,
    ) -> Result<CommitOffsetsRes, AppErr> {
        let parts: Partitioned<HashMap<_, _>> = self
            .ownership
            .partition(command.offsets, |(key, _)| key.as_str());
        let has_remote = !parts.remote.is_empty();

        match (source, has_remote) {
            (_, false) => {
                self.committed_offsets.commit(parts.local);
                Ok(CommitOffsetsRes)
            }
            (CommandSource::Client, true) => {
                let peer_commit = |offsets| CommitOffsetsCommand { offsets };
                let remote = FanOut::scatter(&self.transport, token, parts.remote, peer_commit);
                let mut applied_somewhere = !parts.local.is_empty();
                self.committed_offsets.commit(parts.local);

                let mut failures = Vec::new();
                for part in remote.join().await {
                    match part {
                        Ok(CommitOffsetsRes) => applied_somewhere = true,
                        Err(e) => failures.push(e),
                    }
                }

                match commit_outcome(failures, applied_somewhere) {
                    None => Ok(CommitOffsetsRes),
                    Some(error) => {
                        tracing::warn!(%error, "commit failed on some owners");
                        Err(error)
                    }
                }
            }
            (CommandSource::Peer, true) => Err(AppErr::WrongOwner),
        }
    }
}

fn commit_outcome(failures: Vec<AppErr>, applied_somewhere: bool) -> Option<AppErr> {
    let mut definite = None;
    for error in failures {
        match error {
            AppErr::Forward(FwdErr::Remote(
                RemoteErr::WrongOwner | RemoteErr::Malformed | RemoteErr::ShuttingDown,
            )) => {
                definite.get_or_insert(error);
            }
            indefinite => return Some(indefinite),
        }
    }

    match (definite, applied_somewhere) {
        (Some(_), true) => Some(AppErr::PartiallyApplied),
        (definite, _) => definite,
    }
}
