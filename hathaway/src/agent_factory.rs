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
use std::collections::HashMap;
use tokio::{
    spawn,
    sync::{
        Mutex, RwLock,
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
    agents: RwLock<HashMap<Uuid, AgentHandle>>,
    max_agents: usize,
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
        max_agents: usize,
        meter: Meter,
    ) -> Arc<Self> {
        Arc::new(Self {
            ai_client_factory,
            executor: Default::default(),
            agents: Default::default(),
            max_agents,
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
        let mut agents = self.agents.write().await;

        if agents.len() >= self.max_agents {
            return Err(AgentFactoryError::CapacityExceeded(self.max_agents));
        } else if agents.contains_key(&id) {
            return Err(AgentFactoryError::DuplicateAgent(id));
        }

        let (sender, receiver) = unbounded_channel();
        sender.send(prompt)?;

        let agent = Agent::new(
            executor,
            self.ai_client_factory.create().await?,
            &self.meter,
        );
        agents.insert(
            id,
            AgentHandle {
                sender,
                handle: spawn(async move { agent.run(receiver).await }),
            },
        );

        info!(%id, "agent started");

        Ok(id)
    }

    /// Stops an agent.
    pub async fn stop(&self, id: Uuid) -> Result<(), AgentFactoryError> {
        self.agents
            .write()
            .await
            .remove(&id)
            .ok_or(AgentFactoryError::UnknownAgent(id))?
            .handle
            .abort();

        info!(%id, "agent stopped");

        Ok(())
    }

    /// Sends a message to an agent.
    pub async fn message(&self, id: Uuid, message: &str) -> Result<(), AgentFactoryError> {
        self.agents
            .read()
            .await
            .get(&id)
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
            8,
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
