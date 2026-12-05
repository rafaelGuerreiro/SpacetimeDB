//! Local schema extraction shared by publish and generate. Each invocation
//! inspects a private copy of exact bounded input bytes, bounds its output and
//! lifetime, and owns the child through kill/wait on failure or cancellation.
//! A failing inspector's stderr is included in the error.
use anyhow::{ensure, Context};
use spacetimedb_lib::{sats::serde::SerdeWrapper, RawModuleDef};
use spacetimedb_schema::def::ModuleDef;
use std::{
    path::{Path, PathBuf},
    process::Stdio,
    time::Duration,
};
use tokio::io::AsyncReadExt;

/// The inspector ran and refused the module, as opposed to failing to run at all.
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub(crate) struct ModuleRejected(String);

/// The exit status a dry run asks the inspector to use for a module it refuses. The standalone
/// panic hook exits with 1 and a killed process has no status, so neither can be mistaken for a
/// refused module. An inspector that predates the variable ignores it and exits with 1, which
/// the dry run reports as an inspector failure rather than an invalid module.
const MODULE_REJECTED_EXIT_CODE: i32 = 65;
const MODULE_REJECTED_EXIT_CODE_ENV: &str = "SPACETIMEDB_EXTRACT_SCHEMA_REJECTION_EXIT_CODE";

fn inspector_rejected(status: std::process::ExitStatus) -> bool {
    status.code() == Some(MODULE_REJECTED_EXIT_CODE)
}

pub(crate) fn is_module_rejection(error: &anyhow::Error) -> bool {
    error.chain().any(|cause| cause.is::<ModuleRejected>())
}

#[cfg(test)]
pub(crate) fn module_rejected(message: &str) -> anyhow::Error {
    ModuleRejected(message.to_owned()).into()
}

fn extractor_path() -> anyhow::Result<PathBuf> {
    std::env::var_os("SPACETIMEDB_SCHEMA_EXTRACTOR")
        .map(PathBuf::from)
        .map(Ok)
        .unwrap_or_else(|| crate::util::resolve_sibling_binary("spacetimedb-standalone"))
}

/// Keep generate's synchronous injectable function API. Its small dedicated
/// runtime works both inside and outside a caller's Tokio runtime; process
/// ownership and validation are identical to publish's async path.
pub(crate) fn from_path(path: &Path) -> anyhow::Result<ModuleDef> {
    let bytes = read_program(path)?;
    let host_type = match path.extension().and_then(|ext| ext.to_str()) {
        Some("wasm") => "Wasm",
        Some("js") => "Js",
        _ => anyhow::bail!("Cannot determine module type from file extension"),
    };
    inspect_blocking(extractor_path()?, bytes, host_type.into())
}

fn inspect_blocking(extractor: PathBuf, bytes: Vec<u8>, host_type: String) -> anyhow::Result<ModuleDef> {
    std::thread::spawn(move || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?
            .block_on(inspect_with(extractor, bytes, host_type, INSPECT_TIMEOUT))
    })
    .join()
    .map_err(|_| anyhow::anyhow!("Local module inspection thread failed"))?
}

pub(crate) fn read_program(path: &std::path::Path) -> anyhow::Result<Vec<u8>> {
    Ok(std::fs::read(path)?)
}

const MAX_SCHEMA_BYTES: u64 = 16 * 1024 * 1024;
const MAX_DIAGNOSTIC_BYTES: usize = 64 * 1024;
const INSPECT_TIMEOUT: Duration = Duration::from_secs(60);

/// Reads to EOF, keeping at most `limit` bytes. Keeps draining past the limit so the
/// child never stalls on a full pipe. Also returns whether anything was dropped.
async fn read_bounded(
    reader: &mut (impl tokio::io::AsyncRead + Unpin),
    limit: usize,
) -> std::io::Result<(Vec<u8>, bool)> {
    let mut kept = Vec::new();
    let mut truncated = false;
    let mut chunk = [0u8; 8192];
    loop {
        let n = reader.read(&mut chunk).await?;
        if n == 0 {
            return Ok((kept, truncated));
        }
        let keep = n.min(limit - kept.len());
        kept.extend_from_slice(&chunk[..keep]);
        truncated |= keep < n;
    }
}

/// The inspector's stderr as an error message suffix, empty if it said nothing.
fn inspector_diagnostics((stderr, truncated): &(Vec<u8>, bool)) -> String {
    let text = String::from_utf8_lossy(stderr);
    let text = text.trim();
    match (text.is_empty(), *truncated) {
        (true, _) => String::new(),
        (false, false) => format!(":\n{text}"),
        (false, true) => format!(":\n{text}\n[inspector diagnostics truncated]"),
    }
}

/// Inspect exactly the artifact bytes that will be uploaded. The private copy
/// prevents path replacement between inspection and upload, including --bin-path.
/// This invokes only local extraction, never a server or a saved CLI context.
pub(crate) async fn inspect(program: &[u8], host_type: &str) -> anyhow::Result<ModuleDef> {
    let extractor = extractor_path()?;
    inspect_with(extractor, program.to_vec(), host_type.to_owned(), INSPECT_TIMEOUT).await
}

/// Like [`inspect`], but a module the inspector refuses fails with [`ModuleRejected`].
pub(crate) async fn inspect_marking_rejection(program: &[u8], host_type: &str) -> anyhow::Result<ModuleDef> {
    let extractor = extractor_path()?;
    inspect_observed(
        extractor,
        program.to_vec(),
        host_type.to_owned(),
        INSPECT_TIMEOUT,
        Observation::default(),
        true,
    )
    .await
}

pub(crate) async fn inspect_with(
    extractor: PathBuf,
    program: Vec<u8>,
    host_type: String,
    deadline: Duration,
) -> anyhow::Result<ModuleDef> {
    inspect_observed(extractor, program, host_type, deadline, Observation::default(), false).await
}

#[derive(Default)]
struct Observation {
    #[cfg(test)]
    started: Option<tokio::sync::oneshot::Sender<u32>>,
    #[cfg(test)]
    reaped: Option<tokio::sync::oneshot::Sender<std::process::ExitStatus>>,
}
impl Observation {
    fn started(&mut self, _pid: Option<u32>) {
        #[cfg(test)]
        if let Some(send) = self.started.take() {
            let _ = send.send(_pid.expect("new child has a PID"));
        }
    }
    fn reaped(&mut self, _status: std::process::ExitStatus) {
        #[cfg(test)]
        if let Some(send) = self.reaped.take() {
            let _ = send.send(_status);
        }
    }
}

fn configure_inspector_environment(command: &mut tokio::process::Command) {
    command.env_clear();
    // Windows needs PATH to resolve the inspector's dependent DLLs. Keep
    // other inherited variables, including publish-time secrets, isolated.
    #[cfg(windows)]
    if let Some(path) = std::env::var_os("PATH") {
        command.env("PATH", path);
    }
}

fn inspector_command(
    extractor: PathBuf,
    module: &std::path::Path,
    host_type: &str,
    mark_rejection: bool,
) -> tokio::process::Command {
    let mut command = tokio::process::Command::new(extractor);
    command
        .arg("extract-schema")
        .arg(module)
        .arg("--host-type")
        .arg(host_type.to_ascii_lowercase())
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    configure_inspector_environment(&mut command);
    if mark_rejection {
        command.env(MODULE_REJECTED_EXIT_CODE_ENV, MODULE_REJECTED_EXIT_CODE.to_string());
    }
    command
}

fn inspector_failure(status: std::process::ExitStatus, mark_rejection: bool, message: String) -> anyhow::Error {
    if mark_rejection && inspector_rejected(status) {
        return ModuleRejected(message).into();
    }
    anyhow::anyhow!(message)
}

async fn inspect_observed(
    extractor: PathBuf,
    program: Vec<u8>,
    host_type: String,
    deadline: Duration,
    mut observation: Observation,
    mark_rejection: bool,
) -> anyhow::Result<ModuleDef> {
    let (mut send, mut recv) = tokio::sync::oneshot::channel();
    // This owner retains the child and private file until actual reaping, even
    // when its caller drops while extraction or stdout reading is in progress.
    tokio::spawn(async move {
        let result = async {
            let dir = tempfile::tempdir().context("Cannot create private module inspection directory")?;
            let module = dir.path().join("module");
            tokio::fs::write(&module, program)
                .await
                .context("Cannot prepare module inspection input")?;
            let mut command = inspector_command(extractor, &module, &host_type, mark_rejection);
            let mut child = command.spawn().context("Cannot start local module schema inspection")?;
            observation.started(child.id());
            let mut output = Vec::new();
            let mut stdout = child
                .stdout
                .take()
                .context("Module inspection stdout unavailable")?
                .take(MAX_SCHEMA_BYTES + 1);
            // Read alongside stdout so neither pipe can fill and stall the child.
            let mut stderr = child.stderr.take().context("Module inspection stderr unavailable")?;
            let result = tokio::select! {
                biased;
                _ = send.closed() => Err(anyhow::anyhow!("Module inspection cancelled")),
                result = tokio::time::timeout(deadline, async {
                    let (_, diagnostics) = tokio::try_join!(
                        async {
                            stdout
                                .read_to_end(&mut output)
                                .await
                                .context("Cannot read local module schema")?;
                            ensure!(
                                output.len() as u64 <= MAX_SCHEMA_BYTES,
                                "Local module schema exceeds output limit"
                            );
                            Ok::<(), anyhow::Error>(())
                        },
                        async {
                            read_bounded(&mut stderr, MAX_DIAGNOSTIC_BYTES)
                                .await
                                .context("Cannot read local module inspector diagnostics")
                        },
                    )?;
                    let status = child.wait().await.context("Cannot reap local module inspector")?;
                    observation.reaped(status);
                    if !status.success() {
                        let message = format!(
                            "Local module schema inspection failed{}",
                            inspector_diagnostics(&diagnostics)
                        );
                        return Err(inspector_failure(status, mark_rejection, message));
                    }
                    Ok(())
                }) => result.unwrap_or_else(|_| Err(anyhow::anyhow!("Local module schema inspection timed out"))),
            };
            if result.is_err() {
                // Queue termination, then retain ownership through positive reaping.
                let _ = child.start_kill();
                let status = child
                    .wait()
                    .await
                    .context("Cannot reap failed local module inspector")?;
                observation.reaped(status);
            }
            result?;
            // Parser diagnostics may not echo the inspector's output.
            let SerdeWrapper::<RawModuleDef>(raw) = serde_json::from_slice(&output)
                .map_err(|_| anyhow::anyhow!("Local module inspector returned invalid schema data"))?;
            let schema = ModuleDef::try_from(raw).map_err(|errors| {
                anyhow::Error::from(ModuleRejected(format!(
                    "Local module schema validation failed:\n{errors}"
                )))
            })?;
            Ok(schema)
        }
        .await;
        let _ = send.send(result);
    });
    (&mut recv).await.context("Local module inspection owner failed")?
}

#[cfg(test)]
mod tests;
