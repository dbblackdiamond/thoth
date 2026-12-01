//! The Collection's field dictionary on disk: `fields-{version:06}.dict` files in the
//! Collection's directory, each a complete immutable version (thoth-format `FieldDictionary`).
//! It is a Node's local copy of the dictionary the Catalog holds and assigns the ids of
//! (clustering design section 7.1): it takes the names it is given and assigns no id itself.
//!
//! An extension writes the next version to a `.tmp`, syncs it, renames it into place and syncs
//! the directory, and only then returns. Open loads the newest version; a newest version that
//! does not decode refuses to open, because falling back would let a later extension give a used
//! id to another name. Versions older than the previous one are removed.
use crate::fs::{Fs, FsError};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use thoth_format::{FieldDictionary, FileHeader, FormatError};

#[derive(Debug, thiserror::Error)]
pub enum FieldsError {
    #[error(transparent)]
    Fs(#[from] FsError),
    #[error("{path}: {reason}")]
    Corrupt { path: PathBuf, reason: String },
    /// A name over the limits, more fields than a Collection may have, or names that would
    /// renumber an id; nothing was written.
    #[error("field dictionary refused: {0}")]
    Refused(FormatError),
    /// An earlier extension failed (a failed sync is final): reopen the store.
    #[error("the field dictionary failed earlier: {0}")]
    Failed(String),
}

fn file_name(version: u64) -> String {
    format!("fields-{version:06}.dict")
}

fn parse_name(name: &str) -> Option<u64> {
    let digits = name.strip_prefix("fields-")?.strip_suffix(".dict")?;
    digits
        .bytes()
        .all(|b| b.is_ascii_digit())
        .then(|| digits.parse().ok())?
}

struct State {
    dict: FieldDictionary,
    failed: Option<String>,
}

pub struct FieldDictionaryStore {
    fs: Arc<dyn Fs>,
    dir: PathBuf,
    state: Mutex<State>,
}

impl FieldDictionaryStore {
    /// Opens (or creates) the dictionary of Collection `collection_id` in `dir`.
    pub fn open(
        fs: Arc<dyn Fs>,
        dir: &Path,
        tenant_id: u64,
        collection_id: u128,
    ) -> Result<Self, FieldsError> {
        fs.create_dir_all(dir)?;
        let names = fs.list(dir)?;
        let staged: Vec<&String> = names.iter().filter(|n| n.ends_with(".tmp")).collect();
        for n in &staged {
            fs.remove(&dir.join(n))?;
        }
        if !staged.is_empty() {
            fs.sync_dir(dir)?;
        }
        let header = FileHeader {
            tenant_id,
            collection_id,
            origin_shard_id: 0,
            pack_id: 0,
            first_seq: 0,
            block_codec: 0,
        };
        let dict = match names.iter().filter_map(|n| parse_name(n)).max() {
            None => FieldDictionary {
                header,
                version: 0,
                names: Vec::new(),
            },
            Some(version) => {
                let path = dir.join(file_name(version));
                let corrupt = |reason: String| FieldsError::Corrupt {
                    path: path.clone(),
                    reason,
                };
                let file = fs.open(&path)?;
                let mut buf = vec![0u8; file.len() as usize];
                file.read_at(0, &mut buf)?;
                let dict = FieldDictionary::decode(&buf).map_err(|e| corrupt(e.to_string()))?;
                if dict.header != header || dict.version != version {
                    return Err(corrupt("names another Collection or version".into()));
                }
                dict
            }
        };
        Ok(Self {
            fs,
            dir: dir.to_owned(),
            state: Mutex::new(State { dict, failed: None }),
        })
    }

    fn state(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|p| p.into_inner())
    }

    pub fn version(&self) -> u64 {
        self.state().dict.version
    }

    pub fn id(&self, name: &str) -> Option<u16> {
        self.state().dict.id(name)
    }

    pub fn name(&self, id: u16) -> Option<String> {
        self.state().dict.names.get(id as usize).cloned()
    }

    /// The names held: `names[id]` is field `id`'s.
    pub fn names(&self) -> Vec<String> {
        self.state().dict.names.clone()
    }

    /// Makes the dictionary `names`, where `names[id]` is field `id`'s name. They must extend
    /// the names held, which are their prefix, so no id is renumbered; the names held already
    /// write nothing. Durable before this returns; a refused or failed call writes nothing.
    pub fn extend(&self, names: &[String]) -> Result<(), FieldsError> {
        let mut state = self.state();
        if let Some(e) = &state.failed {
            return Err(FieldsError::Failed(e.clone()));
        }
        if !names.starts_with(&state.dict.names) {
            return Err(FieldsError::Refused(FormatError::Malformed(
                "the names would renumber a field id",
            )));
        }
        if names.len() == state.dict.names.len() {
            return Ok(());
        }
        let next = FieldDictionary {
            header: state.dict.header,
            version: state.dict.version + 1,
            names: names.to_vec(),
        };
        match self.write(&next) {
            Ok(()) => state.dict = next,
            // Refused by the encoder (a bad name, too many): nothing was written.
            Err(e @ FieldsError::Refused(_)) => return Err(e),
            Err(e) => {
                state.failed = Some(e.to_string());
                return Err(e);
            }
        }
        Ok(())
    }

    fn write(&self, dict: &FieldDictionary) -> Result<(), FieldsError> {
        let fs = &*self.fs;
        let bytes = dict.encode().map_err(FieldsError::Refused)?;
        let path = self.dir.join(file_name(dict.version));
        let tmp = self.dir.join(format!("{}.tmp", file_name(dict.version)));
        let mut file = fs.create(&tmp)?;
        file.append(&bytes)?;
        file.sync_data()?;
        drop(file);
        fs.crash_point("fields.synced")?;
        fs.rename(&tmp, &path)?;
        fs.crash_point("fields.renamed")?;
        fs.sync_dir(&self.dir)?;
        fs.crash_point("fields.dir_synced")?;
        // Not needed for correctness: open reads only the newest. Keep the previous version.
        // The new version is durable here, so a failure only leaves old files behind: it must
        // neither fail this extension nor poison the store.
        let names = match fs.list(&self.dir) {
            Ok(names) => names,
            Err(error) => {
                tracing::warn!(%error, "listing old field dictionary versions failed");
                Vec::new()
            }
        };
        for name in names {
            if parse_name(&name).is_some_and(|v| v + 1 < dict.version) {
                if let Err(error) = fs.remove(&self.dir.join(&name)) {
                    tracing::warn!(%error, name, "removing an old field dictionary version failed");
                }
            }
        }
        Ok(())
    }
}
