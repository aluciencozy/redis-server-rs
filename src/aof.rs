use std::{
    fs::{self, File, OpenOptions},
    io::{ErrorKind, Read},
    path::Path,
};

use anyhow::{Context, bail};
use bytes::Bytes;

use crate::{
    ServerState,
    commands::replay_write,
    config::Config,
    resp::{Frame, parse_resp},
};

pub(super) fn open_aof(state: &ServerState) -> anyhow::Result<File> {
    let config = &state.config;
    let dir = config.dir.join(&config.appenddirname);
    fs::create_dir_all(&dir)?;

    let mut manifest_name = config.appendfilename.clone();
    manifest_name.push(".manifest");
    let manifest = dir.join(manifest_name);

    let contents = match fs::read_to_string(&manifest) {
        Ok(contents) => contents,
        Err(error) if error.kind() == ErrorKind::NotFound => {
            return create_aof(config, &dir, &manifest);
        }
        Err(error) => {
            return Err(error).with_context(|| format!("cannot read {}", manifest.display()));
        }
    };

    let filename = incremental_filename(&contents)?;
    let path = dir.join(filename);
    let mut file = OpenOptions::new()
        .read(true)
        .append(true)
        .open(&path)
        .with_context(|| format!("cannot open {}", path.display()))?;

    replay_aof_file(&mut file, state)
        .with_context(|| format!("cannot replay {}", path.display()))?;

    Ok(file)
}

fn create_aof(config: &Config, dir: &Path, manifest: &Path) -> anyhow::Result<File> {
    let mut filename = config.appendfilename.clone();
    filename.push(".1.incr.aof");

    let filename = filename
        .to_str()
        .context("AOF filename must be valid UTF-8")?;

    if filename.contains(['\r', '\n']) {
        bail!("AOF filename cannot contain a newline");
    }

    let file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(dir.join(filename))?;

    fs::write(manifest, format!("file {filename} seq 1 type i\n"))?;

    Ok(file)
}

fn incremental_filename(manifest: &str) -> anyhow::Result<&str> {
    // The last incremental entry is the file we append to.
    for line in manifest.lines().rev() {
        let Some(entry) = line.strip_suffix(" type i") else {
            continue;
        };
        let (filename, sequence) = entry
            .strip_prefix("file ")
            .and_then(|entry| entry.rsplit_once(" seq "))
            .context("invalid incremental AOF entry")?;

        sequence
            .parse::<u64>()
            .context("invalid AOF sequence number")?;

        if filename.is_empty() {
            bail!("missing AOF filename");
        }

        return Ok(filename);
    }

    bail!("no incremental file in AOF manifest")
}

fn replay_aof_file(file: &mut File, state: &ServerState) -> anyhow::Result<()> {
    let mut contents = Vec::new();
    file.read_to_end(&mut contents)?;
    let mut contents = Bytes::from(contents);

    while !contents.is_empty() {
        let Some((value, next_pos)) = parse_resp(&contents, 0)? else {
            bail!("incomplete command at the end of the AOF");
        };

        let raw = contents.split_to(next_pos);
        replay_write(Frame { value, raw }, state)?;
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn manifest_selects_the_last_incremental_file() {
        let manifest = "file first seq 1 type i\nfile second seq 2 type i\nfile old seq 3 type h\n";
        assert_eq!(incremental_filename(manifest).unwrap(), "second");
    }

    #[test]
    fn manifest_requires_a_valid_incremental_entry() {
        assert!(incremental_filename("file base seq 1 type b").is_err());
        assert!(incremental_filename("file broken seq x type i").is_err());
    }
}
