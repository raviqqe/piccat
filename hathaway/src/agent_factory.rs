//! An agent factory.

mod error;

pub use self::error::AgentFactoryError;
use crate::{Agent, Error, ai_client_factory::AiClientFactory, tool_executor::ToolExecutor};
use alloc::{
    boxed::Box,
    sync::{Arc, Weak},
};
use core::{future::Future, pin::Pin};
use opentelemetry::metrics::Meter;
use scc::HashMap;
use tokio::{
    spawn,
    sync::{
        Mutex,
        mpsc::{UnboundedSender, unbounded_channel},
    },
    task::JoinHandle,
};
use tracing::info;
use uuid::Uuid;

/// An agent factory.
pub struct AgentFactory {
    ai_client_factory: Arc<dyn AiClientFactory + Send + Sync>,
    executor: Mutex<Weak<ToolExecutor>>,
    agents: HashMap<Uuid, AgentHandle>,
    meter: Meter,
}

struct AgentHandle {
    sender: UnboundedSender<String>,
    handle: JoinHandle<Result<(), Error>>,
}

impl AgentFactory {
    /// Creates a factory.
    pub fn new(
        ai_client_factory: Arc<dyn AiClientFactory + Send + Sync>,
        meter: Meter,
    ) -> Arc<Self> {
        Arc::new(Self {
            ai_client_factory,
            executor: Mutex::new(Weak::new()),
            agents: HashMap::new(),
            meter,
        })
    }

    /// Sets a tool executor.
    pub async fn set_executor(&self, executor: &Arc<ToolExecutor>) {
        *self.executor.lock().await = Arc::downgrade(executor);
    }

    /// Starts an agent.
    pub fn start(
        &self,
        prompt: String,
    ) -> Pin<Box<dyn Future<Output = Result<Uuid, AgentFactoryError>> + Send + '_>> {
        Box::pin(self.start_inner(prompt))
    }

    async fn start_inner(&self, prompt: String) -> Result<Uuid, AgentFactoryError> {
        let executor = self
            .executor
            .lock()
            .await
            .upgrade()
            .ok_or(AgentFactoryError::ExecutorDropped)?;

        let id = Uuid::now_v7();
        let (sender, receiver) = unbounded_channel();
        sender.send(prompt)?;

        let agent = Agent::new(
            executor,
            self.ai_client_factory.create().await?,
            &self.meter,
        );
        let handle = spawn(async move { agent.run(receiver).await });

        self.agents
            .insert_async(id, AgentHandle { sender, handle })
            .await
            .map_err(|_| AgentFactoryError::DuplicateAgent(id))?;

        info!(%id, "agent started");

        Ok(id)
    }

    /// Stops an agent.
    pub async fn stop(&self, id: Uuid) -> Result<(), AgentFactoryError> {
        self.agents
            .remove_async(&id)
            .await
            .ok_or(AgentFactoryError::UnknownAgent(id))?
            .1
            .handle
            .abort();

        info!(%id, "agent stopped");

        Ok(())
    }

    /// Sends a message to an agent.
    pub async fn message(&self, id: Uuid, message: &str) -> Result<(), AgentFactoryError> {
        self.agents
            .get_async(&id)
            .await
            .ok_or(AgentFactoryError::UnknownAgent(id))?
            .sender
            .send(message.into())?;

        info!(%id, "agent message enqueued");

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ai_client_factory::StubAiClientFactory;

    fn create_factory() -> Arc<AgentFactory> {
        AgentFactory::new(
            Arc::new(StubAiClientFactory::new(vec![])),
            opentelemetry::global::meter("hathaway"),
        )
    }

    #[tokio::test]
    async fn fail_starting_without_executor() {
        assert_eq!(
            create_factory().start("hello".into()).await,
            Err(AgentFactoryError::ExecutorDropped),
        );
    }

    #[tokio::test]
    async fn fail_stopping_unknown_agent() {
        let agent_id = Uuid::now_v7();

        assert_eq!(
            create_factory().stop(agent_id).await,
            Err(AgentFactoryError::UnknownAgent(agent_id)),
        );
    }

    #[tokio::test]
    async fn fail_messaging_unknown_agent() {
        let agent_id = Uuid::now_v7();

        assert_eq!(
            create_factory().message(agent_id, "hello").await,
            Err(AgentFactoryError::UnknownAgent(agent_id)),
        );
    }
}
