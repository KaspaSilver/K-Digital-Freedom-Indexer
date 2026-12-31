use crate::Args;
use anyhow::{Result, anyhow};

#[derive(Debug, Clone)]
pub struct AppConfig {
    pub database: DatabaseConfig,
    pub workers: WorkerConfig,
    pub processing: ProcessingConfig,
    pub network: String,
    pub reindex_enabled: bool,
}

#[derive(Debug, Clone)]
pub struct DatabaseConfig {
    pub host: String,
    pub port: u16,
    pub database: String,
    pub username: String,
    pub password: String,
    pub max_connections: usize,
}

#[derive(Debug, Clone)]
pub struct WorkerConfig {
    pub count: usize,
}

#[derive(Debug, Clone)]
pub struct ProcessingConfig {
    pub channel_name: String,
    pub retry_attempts: u32,
    pub retry_delay_ms: u64,
}

impl AppConfig {
    pub fn connection_string(&self) -> String {
        format!(
            "postgresql://{}:{}@{}:{}/{}",
            self.database.username,
            self.database.password,
            self.database.host,
            self.database.port,
            self.database.database
        )
    }

    pub fn from_args(args: &Args) -> Result<Self> {
        // Validate network parameter
        let network = args.network.trim().to_string();
        if network != "testnet-10" && network != "mainnet" {
            return Err(anyhow!(
                "Invalid network type '{}'. Must be 'testnet-10' or 'mainnet'",
                network
            ));
        }
        // No worker means nothing is ever processed (and the work queue had nothing to hand to).
        if args.workers == Some(0) {
            return Err(anyhow!("--workers must be at least 1"));
        }
        let channel_name = args.channel.clone().unwrap_or_else(|| "transaction_channel".to_string());
        if !channel_name_ok(&channel_name) {
            return Err(anyhow!(
                "Invalid notification channel '{}': use 1 to 63 ASCII letters, digits or '_'",
                channel_name
            ));
        }

        Ok(Self {
            database: DatabaseConfig {
                host: args
                    .db_host
                    .clone()
                    .unwrap_or_else(|| "localhost".to_string()),
                port: args.db_port.unwrap_or(5432),
                database: args
                    .db_name
                    .clone()
                    .unwrap_or_else(|| "your_database".to_string()),
                username: args
                    .db_user
                    .clone()
                    .unwrap_or_else(|| "your_user".to_string()),
                password: args
                    .db_password
                    .clone()
                    .unwrap_or_else(|| "your_password".to_string()),
                max_connections: args.db_max_connections.unwrap_or(10),
            },
            workers: WorkerConfig {
                count: args.workers.unwrap_or(4),
            },
            processing: ProcessingConfig {
                channel_name,
                retry_attempts: args.retry_attempts.unwrap_or(3),
                retry_delay_ms: args.retry_delay.unwrap_or(1000),
            },
            network,
            reindex_enabled: !args.no_reindex,
        })
    }
}

/// A channel name the notify trigger can carry as a plain SQL string (database.rs writes it into
/// the trigger function's body) and LISTEN takes as an identifier: letters, digits and `_`, at
/// most 63 bytes (Postgres truncates longer identifiers, so LISTEN would wait on another name).
pub fn channel_name_ok(name: &str) -> bool {
    !name.is_empty() && name.len() <= 63 && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

#[cfg(test)]
mod tests {
    #[test]
    fn channel_names_are_plain_identifiers() {
        assert!(super::channel_name_ok("transaction_channel"));
        assert!(super::channel_name_ok("Tx2"));
        assert!(!super::channel_name_ok(""));
        assert!(!super::channel_name_ok("a'b"));
        assert!(!super::channel_name_ok("a b"));
        assert!(!super::channel_name_ok(&"a".repeat(64)));
    }
}
