use std::future::Future;
use std::pin::Pin;

// Mock HTTP server implementation
pub struct CancellationToken;

impl CancellationToken {
    pub fn new() -> Self {
        CancellationToken
    }
}

pub struct GrpcConfig {
    port: u16,
    routes: tonic::service::Routes,
}

impl GrpcConfig {
    pub fn new(port: u16, routes: tonic::service::Routes) -> Self {
        GrpcConfig { port, routes }
    }
}

pub struct HttpServer {
    metrics_port: u16,
    router: axum::Router,
    grpc_config: Option<GrpcConfig>,
    cancellation_token: CancellationToken,
    shutdown_timeout: std::time::Duration,
    readiness: std::sync::atomic::AtomicBool,
}

impl HttpServer {
    pub async fn new(
        metrics_port: u16,
        router: axum::Router,
        grpc_config: Option<GrpcConfig>,
        cancellation_token: CancellationToken,
        shutdown_timeout: std::time::Duration,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        Ok(HttpServer {
            metrics_port,
            router,
            grpc_config,
            cancellation_token,
            shutdown_timeout,
            readiness: std::sync::atomic::AtomicBool::new(false),
        })
    }

    pub fn set_readiness(&mut self, ready: bool) {
        self.readiness.store(ready, std::sync::atomic::Ordering::Relaxed);
    }

    pub async fn wait_for_termination(self) -> Result<(), Box<dyn std::error::Error>> {
        // Mock implementation - just wait indefinitely
        std::future::pending().await
    }
}
