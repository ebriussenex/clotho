use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

use crate::{
    app::{AppErr, Request},
    transport::Transport,
};

pub struct FanOut<Q: Request> {
    tasks: JoinSet<Result<Q::Response, AppErr>>,
}

impl<Q: Request> FanOut<Q> {
    pub fn scatter<'a, C>(
        transport: &Transport,
        token: &CancellationToken,
        parts: impl IntoIterator<Item = (&'a str, C)>,
        request: impl Fn(C) -> Q,
    ) -> Self {
        let mut tasks = JoinSet::new();
        for (owner, items) in parts {
            let transport = transport.clone();
            let token = token.clone();
            let owner = owner.to_owned();
            let request = request(items);
            tasks.spawn(async move { Ok(transport.forward(&token, &owner, request).await?) });
        }
        Self { tasks }
    }

    /// A part whose forward task ended abnormally is [`AppErr::Join`].
    pub async fn join(mut self) -> Vec<Result<Q::Response, AppErr>> {
        let mut parts = Vec::with_capacity(self.tasks.len());
        while let Some(joined) = self.tasks.join_next().await {
            parts.push(joined.map_err(AppErr::from).flatten());
        }
        parts
    }
}
