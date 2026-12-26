use thiserror::Error;

#[derive(Error, Debug)]
pub enum SyncerError {
    #[error("I/O Error: {0}")]
    Io(#[from] std::io::Error),

    #[error("{0}")]
    Watch(String),

    #[error("{0}")]
    Config(String),

    #[error("{0}")]
    ValidationError(String),

    #[error("{0}")]
    UnsupportedCommand(String),

    #[error("{0}")]
    HashError(String),

    #[error("{0}")]
    ConflictError(String),

    #[error("Database Error: {0}")]
    DatabaseError(String),

    #[error("Program Stopped")]
    Stop(()),

    #[error("Daemon Error: {0}")]
    Communication(String),

    #[error("Daemon Error: {0}")]
    Daemon(String),
}
