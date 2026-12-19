use std::ffi::OsString;
use std::path::{Component, Path, PathBuf};

use anyhow::{Context, bail};

pub(super) struct MasterAddress {
    pub(super) host: String,
    pub(super) port: u16,
}

pub(super) enum AppendFSync {
    EverySec,
    Always,
    No,
}

pub(super) struct Config {
    pub(super) port: u16,
    pub(super) replicaof: Option<MasterAddress>,
    pub(super) dir: PathBuf,
    pub(super) appendonly: bool,
    pub(super) appenddirname: PathBuf,
    pub(super) appendfilename: OsString,
    pub(super) appendfsync: AppendFSync,
}

impl Config {
    pub(super) fn new() -> anyhow::Result<Self> {
        Ok(Self {
            port: 6379,
            replicaof: None,
            dir: std::env::current_dir().context("failed to read the working directory")?,
            appendonly: false,
            appenddirname: PathBuf::from("appendonlydir"),
            appendfilename: OsString::from("appendonly.aof"),
            appendfsync: AppendFSync::EverySec,
        })
    }

    pub(super) fn from_args(mut args: impl Iterator<Item = OsString>) -> anyhow::Result<Self> {
        let mut config = Self::new()?;

        // Start with the defaults and replace only the settings the user gives us.
        while let Some(arg) = args.next() {
            match arg.to_str().context("expected a UTF-8 argument")? {
                "--port" => {
                    let value = args.next().context("--port requires a port number")?;
                    let value = value.to_str().context("--port requires a UTF-8 value")?;

                    config.port = value
                        .trim()
                        .parse::<u16>()
                        .with_context(|| format!("invalid port number {value:?}"))?;
                }
                "--dir" => {
                    config.dir = args.next().context("--dir requires a directory")?.into();
                }
                "--appenddirname" => {
                    config.appenddirname = args
                        .next()
                        .context("--appenddirname requires a directory")?
                        .into();

                    if config
                        .appenddirname
                        .components()
                        .any(|part| !matches!(part, Component::Normal(_) | Component::CurDir))
                    {
                        bail!("--appenddirname must be relative and cannot contain ..");
                    }
                }
                "--appendfilename" => {
                    config.appendfilename = args
                        .next()
                        .context("--appendfilename requires a filename")?;
                    if Path::new(&config.appendfilename).file_name()
                        != Some(config.appendfilename.as_os_str())
                    {
                        bail!("--appendfilename must be a single filename");
                    }
                }
                "--appendonly" => {
                    let value = args.next().context("--appendonly requires yes or no")?;
                    config.appendonly = match value.to_ascii_lowercase().to_str() {
                        Some("yes") => true,
                        Some("no") => false,
                        _ => bail!("--appendonly requires yes or no"),
                    };
                }
                "--appendfsync" => {
                    let value = args.next().context("--appendfsync requires a policy")?;
                    config.appendfsync = match value.to_ascii_lowercase().to_str() {
                        Some("always") => AppendFSync::Always,
                        Some("everysec") => AppendFSync::EverySec,
                        Some("no") => AppendFSync::No,
                        _ => bail!("--appendfsync requires always, everysec, or no"),
                    };
                }
                "--replicaof" => {
                    let value = args
                        .next()
                        .context("--replicaof requires a host and port")?;
                    let value = value
                        .to_str()
                        .context("--replicaof requires a UTF-8 value")?;

                    let mut iter = value.split_whitespace();

                    let (Some(host), Some(port), None) = (iter.next(), iter.next(), iter.next())
                    else {
                        bail!("--replicaof requires a host and a port");
                    };

                    let port = port
                        .parse::<u16>()
                        .with_context(|| format!("invalid port number {port:?}"))?;

                    config.replicaof = Some(MasterAddress {
                        host: host.to_string(),
                        port,
                    })
                }
                unknown_arg => bail!("unknown argument: {unknown_arg}"),
            }
        }

        Ok(config)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(args: &[&str]) -> anyhow::Result<Config> {
        Config::from_args(args.iter().map(OsString::from))
    }

    #[test]
    fn no_arguments_use_the_default_server_settings() {
        let config = parse(&[]).unwrap();
        assert_eq!(config.port, 6379);
        assert!(config.replicaof.is_none());
        assert!(!config.appendonly);
        assert_eq!(config.dir, std::env::current_dir().unwrap());
        assert_eq!(config.appenddirname, Path::new("appendonlydir"));
        assert_eq!(config.appendfilename, "appendonly.aof");
        assert!(matches!(config.appendfsync, AppendFSync::EverySec));
    }

    #[test]
    fn arguments_override_the_default_settings() {
        let config = parse(&[
            "--port",
            "6381",
            "--replicaof",
            "localhost 6379",
            "--dir",
            "my data",
            "--appenddirname",
            "logs/aof",
            "--appendfilename",
            "writes.aof",
            "--appendonly",
            "YES",
            "--appendfsync",
            "Always",
        ])
        .unwrap();

        assert_eq!(config.port, 6381);
        let master = config.replicaof.unwrap();
        assert_eq!(master.host, "localhost");
        assert_eq!(master.port, 6379);
        assert_eq!(config.dir, Path::new("my data"));
        assert_eq!(config.appenddirname, Path::new("logs/aof"));
        assert_eq!(config.appendfilename, "writes.aof");
        assert!(config.appendonly);
        assert!(matches!(config.appendfsync, AppendFSync::Always));
    }

    #[test]
    fn append_directory_rejects_root_and_parent_components() {
        for path in ["/logs", "../logs", "logs/../other"] {
            assert!(parse(&["--appenddirname", path]).is_err(), "{path}");
        }
    }

    #[test]
    fn append_filename_rejects_paths_and_empty_names() {
        for name in ["", ".", "..", "/log", "dir/log", "log/"] {
            assert!(parse(&["--appendfilename", name]).is_err(), "{name}");
        }
    }
}
