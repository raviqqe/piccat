//! A health check server.

use core::net::SocketAddr;
use std::io;
use tokio::net::{TcpListener, TcpStream};
use tracing::{debug, warn};

/// A default health check port.
pub const DEFAULT_PORT: u16 = 8080;

/// Runs a health check server.
pub async fn serve(port: u16) -> io::Result<()> {
    let listener = TcpListener::bind(SocketAddr::from(([0, 0, 0, 0], port))).await?;

    loop {
        match listener.accept().await {
            Ok(_) => debug!("health check accepted"),
            Err(error) => warn!(%error, "health check failed"),
        }
    }
}

/// Probes a health check server.
pub async fn probe(port: u16) -> io::Result<()> {
    TcpStream::connect(SocketAddr::from(([127, 0, 0, 1], port))).await?;

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::{net::TcpStream, spawn};

    #[tokio::test]
    async fn accept_connection() {
        let listener = TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], 0)))
            .await
            .unwrap();
        let port = listener.local_addr().unwrap().port();

        spawn(async move {
            loop {
                let _ = listener.accept().await;
            }
        });

        TcpStream::connect(SocketAddr::from(([127, 0, 0, 1], port)))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn accept_multiple_connections() {
        let listener = TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], 0)))
            .await
            .unwrap();
        let port = listener.local_addr().unwrap().port();

        spawn(async move {
            loop {
                let _ = listener.accept().await;
            }
        });

        for _ in 0..3 {
            TcpStream::connect(SocketAddr::from(([127, 0, 0, 1], port)))
                .await
                .unwrap();
        }
    }

    #[tokio::test]
    async fn probe_server() {
        let listener = TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], 0)))
            .await
            .unwrap();

        probe(listener.local_addr().unwrap().port()).await.unwrap();
    }

    #[tokio::test]
    async fn fail_to_probe_closed_port() {
        // Drop a listener before probing to close its port.
        let port = TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], 0)))
            .await
            .unwrap()
            .local_addr()
            .unwrap()
            .port();

        assert!(probe(port).await.is_err());
    }
}
