use std::io;
use std::path::PathBuf;

/// Errors from the live folder and the tools that read it.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("io: {0}")]
    Io(#[from] io::Error),
    #[error("json: {0}")]
    Json(#[from] serde_json::Error),
    #[error("sqlite: {0}")]
    Sqlite(#[from] rusqlite::Error),
    #[error("{0}")]
    Msg(String),
}

impl Error {
    pub fn msg(text: impl Into<String>) -> Self {
        Self::Msg(text.into())
    }
}

pub type Result<T> = std::result::Result<T, Error>;

/// A path component that is safe as a single Windows file or directory name.
pub fn path_component(value: &str) -> Result<&str> {
    if value.is_empty()
        || value == "."
        || value == ".."
        || value.contains(['/', '\\', ':', '*', '?', '"', '<', '>', '|'])
    {
        return Err(Error::msg(format!("unsafe path component: {value}")));
    }
    Ok(value)
}

pub fn join_under(root: &std::path::Path, parts: &[&str]) -> Result<PathBuf> {
    let mut out = root.to_path_buf();
    for part in parts {
        out.push(path_component(part)?);
    }
    Ok(out)
}
