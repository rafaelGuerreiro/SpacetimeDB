use std::path::PathBuf;

use anyhow::Context;
use clap::{ArgMatches, CommandFactory, FromArgMatches};
use spacetimedb::host::extract_schema;
use spacetimedb::messages::control_db;
use spacetimedb_lib::{db::raw_def::v10::RawModuleDefV10, sats, RawModuleDef};

/// Extracts the module schema from a local module file.
/// WARNING: This command is UNSTABLE and subject to breaking changes.
#[derive(clap::Parser)]
#[command(name = "extract-schema")]
struct Args {
    /// The module file
    module: PathBuf,

    /// The type of module
    #[arg(long)]
    host_type: Option<HostType>,
}

#[derive(clap::ValueEnum, Copy, Clone)]
enum HostType {
    Wasm,
    Js,
}

impl From<HostType> for control_db::HostType {
    fn from(x: HostType) -> Self {
        match x {
            HostType::Wasm => control_db::HostType::Wasm,
            HostType::Js => control_db::HostType::Js,
        }
    }
}

impl HostType {
    fn from_extension(ext: &str) -> Option<Self> {
        match ext {
            "wasm" => Some(Self::Wasm),
            "js" => Some(Self::Js),
            _ => None,
        }
    }
}

/// A caller sets this to the exit status it wants for a refused module, to tell it from a crashed
/// inspector (the panic hook exits with 1). Without it a refused module is an ordinary error.
const REJECTION_EXIT_CODE_ENV: &str = "SPACETIMEDB_EXTRACT_SCHEMA_REJECTION_EXIT_CODE";

fn rejection_exit_code() -> anyhow::Result<Option<i32>> {
    let Some(value) = std::env::var_os(REJECTION_EXIT_CODE_ENV) else {
        return Ok(None);
    };
    let code = value
        .to_str()
        .and_then(|value| value.parse::<u8>().ok())
        .filter(|code| *code >= 2)
        .with_context(|| format!("{REJECTION_EXIT_CODE_ENV} must be an exit status from 2 to 255, got {value:?}"))?;
    Ok(Some(code.into()))
}

pub fn cli() -> clap::Command {
    Args::command()
}

pub async fn exec(args: &ArgMatches) -> anyhow::Result<()> {
    let args = Args::from_arg_matches(args)?;
    let rejection_exit_code = rejection_exit_code()?;

    let host_type = match args.host_type {
        Some(x) => x,
        None => args
            .module
            .extension()
            .and_then(|x| x.to_str())
            .and_then(HostType::from_extension)
            .context("--host-type not provided but cannot deduce from file extension")?,
    };

    let program_bytes = tokio::fs::read(&args.module)
        .await
        .with_context(|| format!("could not read module file {}", args.module.display()))?;

    let module_def = match extract_schema(program_bytes.into(), host_type.into()).await {
        Ok(module_def) => module_def,
        Err(e) => {
            let Some(code) = rejection_exit_code else {
                return Err(e);
            };
            eprintln!("Error: {e:?}");
            std::process::exit(code);
        }
    };

    let raw_def = RawModuleDef::V10(RawModuleDefV10::from(module_def));

    serde_json::to_writer(std::io::stdout().lock(), &sats::serde::SerdeWrapper(raw_def))?;

    Ok(())
}
