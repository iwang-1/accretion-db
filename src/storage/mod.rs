//! The storage seam: a single narrow trait ([`Storage`]) that the entire LSM engine is written against,
//! plus two implementations - [`RealFs`] (the real filesystem) and [`SimFs`]

use std::fmt;
use std::path::{Path, PathBuf};

mod real;
mod sim;

pub use real::RealFs;
pub use sim::{CrashReport, SimConfig, SimFs, TearMode};

/// Result alias for storage operations.
pub type StorageResult<T> = Result<T, StorageError>;

/// Errors returned by a [`Storage`] backend.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StorageError {
    /// The named path does not exist.
    NotFound(PathBuf),
    /// A `create` targeted a path that already exists.
    AlreadyExists(PathBuf),
    /// A positional read/write addressed a range past the end of the file.
    OutOfBounds {
        /// The file that was addressed.
        path: PathBuf,
        /// The offset the caller asked for.
        offset: u64,
        /// The current length of the file.
        len: u64,
    },
    /// The path named a directory where a file was expected (or vice-versa).
    NotADirectory(PathBuf),
    /// An underlying I/O error from the real filesystem.
    Io {
        /// The path being operated on when the error occurred.
        path: PathBuf,
        /// A human-readable description of the OS error.
        message: String,
    },
}

impl fmt::Display for StorageError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            StorageError::NotFound(p) => write!(f, "not found: {}", p.display()),
            StorageError::AlreadyExists(p) => write!(f, "already exists: {}", p.display()),
            StorageError::OutOfBounds { path, offset, len } => write!(
                f,
                "out of bounds on {}: offset {offset} exceeds len {len}",
                path.display()
            ),
            StorageError::NotADirectory(p) => write!(f, "not a directory: {}", p.display()),
            StorageError::Io { path, message } => {
                write!(f, "io error on {}: {message}", path.display())
            }
        }
    }
}

impl std::error::Error for StorageError {}

/// A flat, path-addressed, append-mostly file namespace with explicit durability barriers.
pub trait Storage: Send + Sync + fmt::Debug {
    fn create(&self, path: &Path) -> StorageResult<()>;

    fn open(&self, path: &Path) -> StorageResult<()>;

    fn append(&self, path: &Path, data: &[u8]) -> StorageResult<u64>;

    fn write_at(&self, path: &Path, offset: u64, data: &[u8]) -> StorageResult<()>;

    fn read_at(&self, path: &Path, offset: u64, buf: &mut [u8]) -> StorageResult<usize>;

    fn sync_file(&self, path: &Path) -> StorageResult<()>;

    fn sync_dir(&self, dir: &Path) -> StorageResult<()>;

    fn rename(&self, from: &Path, to: &Path) -> StorageResult<()>;

    fn delete(&self, path: &Path) -> StorageResult<()>;

    fn list(&self, dir: &Path) -> StorageResult<Vec<PathBuf>>;

    fn len(&self, path: &Path) -> StorageResult<u64>;
}
