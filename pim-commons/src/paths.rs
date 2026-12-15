//! Where pim-mcp keeps its files.
//!
//! | Directory | Environment override | Linux default | Holds |
//! |---|---|---|---|
//! | [`config_dir`] | `PIM_MCP_CONFIG_DIR` | `~/.config/pim-mcp` | `config.toml`, and `secrets.json` if secrets are kept in a file |
//! | [`cache_dir`] | `PIM_MCP_CACHE_DIR` | `~/.cache/pim-mcp` | data that can be rebuilt from the servers |
//! | [`data_dir`] | `PIM_MCP_DATA_DIR` | `~/.local/share/pim-mcp` | data that must not be lost, such as queued changes |
//!
//! macOS and Windows use their platform equivalents.
//!
//! The project was called email-mcp before, so each directory falls back to the old name:
//! an `EMAIL_MCP_*_DIR` variable is honoured when the `PIM_MCP_*_DIR` one is unset, and the
//! old platform directory (`~/.config/email-mcp`, …) is used while the new one does not exist.
//! Nothing is moved; renaming the old directory to the new name is enough to migrate.

use std::path::{Path, PathBuf};

use anyhow::{Context, Result, anyhow};

/// The application name the directories are named after.
pub const APP: &str = "pim-mcp";
/// The name before the rename, still read as a fallback.
pub const LEGACY_APP: &str = "email-mcp";

#[derive(Clone, Copy)]
enum Kind {
    Config,
    Cache,
    Data,
}

impl Kind {
    fn var(self) -> &'static str {
        match self {
            Kind::Config => "CONFIG_DIR",
            Kind::Cache => "CACHE_DIR",
            Kind::Data => "DATA_DIR",
        }
    }

    fn of(self, dirs: &directories::ProjectDirs) -> PathBuf {
        match self {
            Kind::Config => dirs.config_dir(),
            Kind::Cache => dirs.cache_dir(),
            Kind::Data => dirs.data_dir(),
        }
        .to_path_buf()
    }
}

fn project_dirs(app: &str) -> Result<directories::ProjectDirs> {
    directories::ProjectDirs::from("", "", app)
        .ok_or_else(|| anyhow!("could not determine the user's directories"))
}

fn resolve(kind: Kind) -> Result<PathBuf> {
    for prefix in ["PIM_MCP_", "EMAIL_MCP_"] {
        if let Some(dir) = std::env::var_os(format!("{prefix}{}", kind.var())) {
            return Ok(PathBuf::from(dir));
        }
    }
    let current = kind.of(&project_dirs(APP)?);
    Ok(choose(
        current,
        project_dirs(LEGACY_APP)
            .map(|d| kind.of(&d))
            .ok(),
    ))
}

/// `current`, unless only `legacy` exists.
fn choose(current: PathBuf, legacy: Option<PathBuf>) -> PathBuf {
    match legacy {
        Some(legacy) if !current.exists() && legacy.exists() => legacy,
        _ => current,
    }
}

/// The configuration directory. See the [module docs](self).
pub fn config_dir() -> Result<PathBuf> {
    resolve(Kind::Config)
}

/// The directory for data that can be rebuilt (caches). See the [module docs](self).
pub fn cache_dir() -> Result<PathBuf> {
    resolve(Kind::Cache)
}

/// The directory for data that must survive (queues of pending changes). See the
/// [module docs](self).
pub fn data_dir() -> Result<PathBuf> {
    resolve(Kind::Data)
}

/// Create `dir` (and its parents) and make it private to the user (0700 on Unix): cached
/// and queued data is stored in plain text.
pub fn ensure_private_dir(dir: &Path) -> Result<()> {
    std::fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700))
            .with_context(|| format!("restricting {}", dir.display()))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_new_directory_wins_unless_only_the_old_one_exists() {
        let tmp = tempfile::tempdir().unwrap();
        let new = tmp
            .path()
            .join("pim-mcp");
        let old = tmp
            .path()
            .join("email-mcp");

        assert_eq!(
            choose(new.clone(), Some(old.clone())),
            new,
            "neither exists"
        );
        std::fs::create_dir(&old).unwrap();
        assert_eq!(
            choose(new.clone(), Some(old.clone())),
            old,
            "only the old one exists"
        );
        std::fs::create_dir(&new).unwrap();
        assert_eq!(choose(new.clone(), Some(old.clone())), new, "both exist");
        assert_eq!(choose(new.clone(), None), new, "no old directory");
    }

    #[test]
    fn private_dirs_are_created_0700() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp
            .path()
            .join("a/b");
        ensure_private_dir(&dir).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&dir)
                .unwrap()
                .permissions()
                .mode();
            assert_eq!(mode & 0o777, 0o700);
        }
    }
}
