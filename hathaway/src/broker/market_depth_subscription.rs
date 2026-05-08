use crate::MarketDepth;
use tokio::task::AbortHandle;

pub struct MarketDepthSubscription {
    depth: MarketDepth,
    handle: Option<AbortHandle>,
}

impl MarketDepthSubscription {
    pub const fn new(depth: MarketDepth) -> Self {
        Self {
            depth,
            handle: None,
        }
    }

    pub const fn depth(&self) -> &MarketDepth {
        &self.depth
    }

    pub const fn depth_mut(&mut self) -> &mut MarketDepth {
        &mut self.depth
    }

    pub fn set_handle(&mut self, handle: AbortHandle) {
        self.handle = Some(handle);
    }
}

impl Drop for MarketDepthSubscription {
    fn drop(&mut self) {
        if let Some(handle) = &self.handle {
            handle.abort();
        }
    }
}
