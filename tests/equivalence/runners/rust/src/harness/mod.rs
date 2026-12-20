pub mod mmap;
pub mod reference;
pub mod resource;

use std::path::PathBuf;

/// Common options passed from the CLI to both `reference` and `mmap` harnesses.
#[derive(Debug, Clone)]
pub struct Options {
    pub endpoint: Option<String>,
    pub mmap_file: Option<PathBuf>,
    pub mmap_dir: Option<PathBuf>,
    pub config_path: Option<PathBuf>,
}
