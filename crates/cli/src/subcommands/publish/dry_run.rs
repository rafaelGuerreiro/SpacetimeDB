//! `spacetime publish --dry-run`: the local build and inspection, then `/pre_publish`.
//!
//! Nothing here builds a publish request. A host that ignores unknown query parameters
//! would publish for real if a dry-run flag were sent to the publish endpoint, so the
//! dry run must stop before that request exists.
use std::io::IsTerminal;
use std::path::PathBuf;
use std::process::ExitCode;

use anyhow::{ensure, Context};
use reqwest::{StatusCode, Url};
use serde::Serialize;
use spacetimedb_client_api_messages::name::{PrePublishResult, PrettyPrintStyle};

use super::{environment, pretty_print_style_from_env, Io};
use crate::schema_extract::is_module_rejection;
use crate::util::{add_auth_header_opt, AuthHeader};
use crate::ExitWithCode;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Outcome {
    Compatible,
    CompatibleBreaksClients,
    NewDatabase,
    NeedsOverwrite,
    Invalid,
    Error,
}

impl Outcome {
    fn exit_code(self, allow_new_database: bool) -> u8 {
        match self {
            Self::Compatible | Self::CompatibleBreaksClients => 0,
            Self::NewDatabase if allow_new_database => 0,
            Self::NewDatabase => 3,
            Self::NeedsOverwrite => 2,
            Self::Invalid => 1,
            Self::Error => 4,
        }
    }
}

pub(super) enum PreCheck {
    Plan(PrePublishResult),
    Status { status: StatusCode, body: String },
    Failed(String),
}

#[derive(Debug, Serialize)]
pub(super) struct Report {
    outcome: Outcome,
    database: String,
    host: String,
    plan: Option<String>,
    reason: Option<String>,
    break_clients: bool,
    major_version_upgrade: bool,
    data_checked: bool,
}

impl Report {
    fn new(outcome: Outcome, database: &str, host: &str) -> Self {
        Self {
            outcome,
            database: database.to_owned(),
            host: host.to_owned(),
            plan: None,
            reason: None,
            break_clients: false,
            major_version_upgrade: false,
            data_checked: false,
        }
    }

    fn with_reason(outcome: Outcome, database: &str, host: &str, reason: String) -> Self {
        Self {
            reason: Some(reason.trim().to_owned()),
            ..Self::new(outcome, database, host)
        }
    }

    pub(super) fn from_pre_check(database: &str, host: &str, check: PreCheck) -> Self {
        match check {
            PreCheck::Plan(PrePublishResult::AutoMigrate(auto)) => Self {
                plan: Some(auto.migrate_plan.into()),
                break_clients: auto.break_clients,
                major_version_upgrade: auto.major_version_upgrade,
                ..Self::new(
                    if auto.break_clients {
                        Outcome::CompatibleBreaksClients
                    } else {
                        Outcome::Compatible
                    },
                    database,
                    host,
                )
            },
            PreCheck::Plan(PrePublishResult::ManualMigrate(manual)) => Self {
                major_version_upgrade: manual.major_version_upgrade,
                ..Self::with_reason(Outcome::NeedsOverwrite, database, host, manual.reason)
            },
            PreCheck::Status { status, .. } if status == StatusCode::NOT_FOUND => {
                Self::new(Outcome::NewDatabase, database, host)
            }
            // A 500 is not here: the host also answers one when it cannot lock the database.
            PreCheck::Status { status, body }
                if matches!(status, StatusCode::BAD_REQUEST | StatusCode::UNPROCESSABLE_ENTITY) =>
            {
                Self::with_reason(Outcome::Invalid, database, host, format!("{status}: {body}"))
            }
            PreCheck::Status { status, body } => Self::with_reason(
                Outcome::Error,
                database,
                host,
                format!("pre-publish check failed with status {status}: {body}"),
            ),
            PreCheck::Failed(reason) => Self::with_reason(Outcome::Error, database, host, reason),
        }
    }

    fn from_local_failure(database: &str, host: &str, failure: LocalFailure) -> Self {
        let outcome = failure.outcome();
        Self::with_reason(outcome, database, host, format!("{:#}", failure.into_error()))
    }

    pub(super) fn unusable_setup(database: &str, host: &str, error: &anyhow::Error) -> Self {
        Self::with_reason(Outcome::Invalid, database, host, format!("{error:#}"))
    }

    pub(super) fn unresolved_host(database: &str, server: Option<&str>, error: &anyhow::Error) -> Self {
        Self::with_reason(
            Outcome::Error,
            database,
            server.unwrap_or("<default>"),
            format!("{error:#}"),
        )
    }

    pub(super) fn exit_code(&self, allow_new_database: bool) -> u8 {
        self.outcome.exit_code(allow_new_database)
    }

    fn to_human(&self) -> String {
        let (database, host) = (&self.database, &self.host);
        let plan = self.plan.as_deref().unwrap_or_default();
        let reason = self.reason.as_deref().unwrap_or_default();
        let mut text = match self.outcome {
            Outcome::Compatible => format!("{plan}\nDry run: compatible. Publishing to `{database}` on {host} would update it in place.\n"),
            Outcome::CompatibleBreaksClients => format!(
                "{plan}\nWARNING: Dry run: compatible, but the changes above would BREAK existing clients. Publishing to `{database}` on {host} would need --break-clients.\n"
            ),
            Outcome::NewDatabase => format!(
                "Dry run: `{database}` does not exist on {host}; only the local validation ran. Pass --allow-new-database if the first publish is intended.\n"
            ),
            Outcome::NeedsOverwrite => format!(
                "{reason}\nDry run: needs overwrite. Publishing to `{database}` on {host} would need --delete-data, which destroys its data.\n"
            ),
            Outcome::Invalid => format!("Dry run: invalid module for `{database}` on {host}: {reason}\n"),
            Outcome::Error => format!("Dry run: could not check `{database}` on {host}: {reason}\n"),
        };
        if self.major_version_upgrade {
            text.push_str("Note: this would be a major version upgrade from 1.0 to 2.0; see https://spacetimedb.com/docs/upgrade\n");
        }
        text
    }

    pub(super) fn print(&self, json: bool) -> anyhow::Result<()> {
        if json {
            println!("{}", serde_json::to_string(self)?);
        } else {
            print!("{}", self.to_human());
        }
        Ok(())
    }
}

pub(super) struct Program {
    pub build: super::BuildInput,
    pub wasm_file: Option<PathBuf>,
    pub js_file: Option<PathBuf>,
}

/// Problems with the module are `Invalid`; problems with the machine or setup are `Error`.
pub(super) enum LocalFailure {
    Build(anyhow::Error),
    Inspect(anyhow::Error),
    Setup(anyhow::Error),
}

impl LocalFailure {
    fn outcome(&self) -> Outcome {
        match self {
            Self::Build(_) => Outcome::Invalid,
            Self::Inspect(e) if is_module_rejection(e) => Outcome::Invalid,
            Self::Inspect(_) | Self::Setup(_) => Outcome::Error,
        }
    }

    pub(super) fn into_error(self) -> anyhow::Error {
        match self {
            Self::Build(e) | Self::Inspect(e) | Self::Setup(e) => e,
        }
    }
}

pub(super) async fn load(program: Program, env_config: Option<&serde_json::Value>) -> Result<Loaded, LocalFailure> {
    let Program {
        build,
        wasm_file,
        js_file,
    } = program;
    let (path_to_program, host_type) = super::build_program(build, wasm_file, js_file, true)
        .await
        .map_err(LocalFailure::Build)?;
    let program_bytes = environment::read_program(&path_to_program).map_err(LocalFailure::Setup)?;
    let module_schema = crate::schema_extract::inspect_marking_rejection(&program_bytes, host_type)
        .await
        .map_err(LocalFailure::Inspect)?;
    let environment = environment::resolve(module_schema.environment(), env_config, |key| std::env::var_os(key))
        .context("invalid environment")
        .map_err(LocalFailure::Setup)?;
    eprint!("{environment}");
    Ok(Loaded {
        program_bytes,
        host_type,
    })
}

pub(super) struct Loaded {
    pub(super) program_bytes: Vec<u8>,
    pub(super) host_type: &'static str,
}

pub(super) struct Target<'a> {
    pub host: &'a str,
    pub database: &'a str,
    pub anon_identity: bool,
    pub auth_header: AuthHeader,
    pub program: Program,
    pub env_config: Option<&'a serde_json::Value>,
    pub json: bool,
}

pub(super) async fn check(io: &impl Io, target: Target<'_>) -> Report {
    let Target {
        host,
        database,
        anon_identity,
        auth_header,
        program,
        env_config,
        json,
    } = target;
    let loaded = match io.load(program, env_config).await {
        Ok(loaded) => loaded,
        Err(failure) => return Report::from_local_failure(database, host, failure),
    };
    // Without a token the host's anonymous middleware would mint an identity for this request.
    if anon_identity || !auth_header.is_authenticated() {
        return Report::with_reason(
            Outcome::Error,
            database,
            host,
            "a dry run needs saved credentials: run `spacetime login` and do not pass --anonymous".to_owned(),
        );
    }

    // The plan is piped to files and CI logs when stdout is not a terminal, or with `--json`.
    let style = if json || !std::io::stdout().is_terminal() {
        PrettyPrintStyle::NoColor
    } else {
        pretty_print_style_from_env()
    };
    eprintln!("Checking for breaking changes...");
    let check = pre_check(io, host, database, &loaded, &auth_header, style).await;
    Report::from_pre_check(database, host, check)
}

/// The `/pre_publish` endpoint under the server URL. The path is built from segments and
/// checked, because a query string would otherwise swallow the suffix and send the request
/// to the publish route.
fn pre_publish_url(database_host: &str, database: &str) -> anyhow::Result<Url> {
    let mut url = Url::parse(database_host).with_context(|| format!("invalid server URL {database_host:?}"))?;
    ensure!(
        matches!(url.scheme(), "http" | "https"),
        "server URL {database_host:?} must use http or https"
    );
    ensure!(
        url.query().is_none() && url.fragment().is_none(),
        "server URL {database_host:?} must not contain a query or fragment"
    );
    url.path_segments_mut()
        .map_err(|()| anyhow::anyhow!("server URL {database_host:?} cannot hold a path"))?
        .pop_if_empty()
        .extend(["v1", "database", database, "pre_publish"]);
    ensure!(
        url.path().ends_with("/pre_publish"),
        "refusing to send to {url}: it is not a pre_publish endpoint"
    );
    Ok(url)
}

async fn pre_check(
    io: &impl Io,
    host: &str,
    database: &str,
    loaded: &Loaded,
    auth_header: &AuthHeader,
    style: PrettyPrintStyle,
) -> PreCheck {
    // Only builds the request; `io` sends it.
    let request = match pre_publish_url(host, database).and_then(|url| {
        let builder = reqwest::Client::new()
            .post(url)
            .query(&[("style", style)])
            .query(&[("host_type", loaded.host_type)]);
        Ok(add_auth_header_opt(builder, auth_header)
            .body(loaded.program_bytes.clone())
            .build()?)
    }) {
        Ok(request) => request,
        Err(e) => return PreCheck::Failed(format!("{e:#}")),
    };
    let res = match io.execute(request).await {
        Ok(res) => res,
        Err(e) => return PreCheck::Failed(format!("request to {host} failed: {e:#}")),
    };
    let status = res.status();
    if !status.is_success() {
        let body = res.text().await.unwrap_or_default();
        return PreCheck::Status { status, body };
    }
    match res.json().await {
        Ok(plan) => PreCheck::Plan(plan),
        Err(e) => PreCheck::Failed(format!("malformed pre-publish response from {host}: {e:#}")),
    }
}

pub(super) fn finish(report: &Report, json: bool, allow_new_database: bool) -> anyhow::Result<()> {
    report.print(json)?;
    match report.exit_code(allow_new_database) {
        0 => Ok(()),
        code => Err(ExitWithCode(ExitCode::from(code)).into()),
    }
}

#[cfg(test)]
mod tests {
    use spacetimedb_client_api_messages::name::{PrePublishAutoMigrateResult, PrePublishManualMigrateResult};
    use spacetimedb_lib::Hash;

    use super::*;

    fn auto(break_clients: bool, major_version_upgrade: bool) -> PreCheck {
        PreCheck::Plan(PrePublishResult::AutoMigrate(PrePublishAutoMigrateResult {
            migrate_plan: "add table".into(),
            break_clients,
            token: Hash::ZERO,
            major_version_upgrade,
        }))
    }

    fn report(check: PreCheck) -> Report {
        Report::from_pre_check("db", "http://host", check)
    }

    fn status(status: StatusCode, body: &str) -> PreCheck {
        PreCheck::Status {
            status,
            body: body.to_owned(),
        }
    }

    #[test]
    fn auto_migrate_is_compatible() {
        let r = report(auto(false, false));
        assert_eq!(r.outcome, Outcome::Compatible);
        assert_eq!(r.exit_code(false), 0);
    }

    #[test]
    fn auto_migrate_that_breaks_clients_still_exits_zero() {
        let r = report(auto(true, false));
        assert_eq!(r.outcome, Outcome::CompatibleBreaksClients);
        assert!(r.break_clients);
        assert_eq!(r.exit_code(false), 0);
    }

    #[test]
    fn major_version_upgrade_is_a_flag_not_an_outcome() {
        let r = report(auto(false, true));
        assert_eq!(r.outcome, Outcome::Compatible);
        assert!(r.major_version_upgrade);
    }

    #[test]
    fn manual_migrate_needs_overwrite_with_reason() {
        let r = report(PreCheck::Plan(PrePublishResult::ManualMigrate(
            PrePublishManualMigrateResult {
                reason: "column added without default".into(),
                major_version_upgrade: false,
            },
        )));
        assert_eq!(r.outcome, Outcome::NeedsOverwrite);
        assert_eq!(r.reason.as_deref(), Some("column added without default"));
        assert_eq!(r.exit_code(false), 2);
    }

    #[test]
    fn missing_database_fails_unless_allowed() {
        let r = report(status(StatusCode::NOT_FOUND, ""));
        assert_eq!(r.outcome, Outcome::NewDatabase);
        assert_eq!(r.exit_code(false), 3);
        assert_eq!(r.exit_code(true), 0);
    }

    #[test]
    fn host_refusing_the_module_is_invalid() {
        for code in [StatusCode::BAD_REQUEST, StatusCode::UNPROCESSABLE_ENTITY] {
            let r = report(status(code, "duplicate index name"));
            assert_eq!(r.outcome, Outcome::Invalid);
            assert_eq!(r.exit_code(true), 1);
        }
    }

    #[test]
    fn auth_and_unexpected_statuses_and_transport_failures_are_errors() {
        for check in [
            status(StatusCode::UNAUTHORIZED, "no"),
            status(StatusCode::FORBIDDEN, "no"),
            status(StatusCode::BAD_GATEWAY, "bad gateway"),
            status(StatusCode::INTERNAL_SERVER_ERROR, "unable to lock database"),
            status(StatusCode::INTERNAL_SERVER_ERROR, ""),
            PreCheck::Failed("connection refused".into()),
        ] {
            let r = report(check);
            assert_eq!(r.outcome, Outcome::Error);
            assert_eq!(r.exit_code(true), 4);
        }
    }

    #[test]
    fn json_has_the_documented_keys() {
        let value = serde_json::to_value(report(auto(true, false))).unwrap();
        assert_eq!(
            value,
            serde_json::json!({
                "outcome": "compatible_breaks_clients",
                "database": "db",
                "host": "http://host",
                "plan": "add table",
                "reason": null,
                "break_clients": true,
                "major_version_upgrade": false,
                "data_checked": false,
            })
        );
    }

    fn local(failure: LocalFailure) -> Report {
        Report::from_local_failure("db", "http://host", failure)
    }

    #[test]
    fn build_failures_and_rejected_modules_are_invalid() {
        for failure in [
            LocalFailure::Build(anyhow::anyhow!("cargo build failed")),
            LocalFailure::Inspect(
                crate::schema_extract::module_rejected("name `dup` is used twice").context("inspect"),
            ),
        ] {
            let r = local(failure);
            assert_eq!(r.outcome, Outcome::Invalid);
            assert_eq!(r.exit_code(true), 1);
        }
    }

    #[test]
    fn missing_inspector_and_unset_environment_are_errors() {
        for failure in [
            LocalFailure::Inspect(anyhow::anyhow!("Cannot start local module schema inspection")),
            LocalFailure::Setup(anyhow::anyhow!("Missing required environment variable(s) [\"KEY\"]")),
        ] {
            let r = local(failure);
            assert_eq!(r.outcome, Outcome::Error);
            assert_eq!(r.exit_code(true), 4);
        }
    }

    #[test]
    fn unknown_server_is_an_error() {
        let r = Report::unresolved_host("db", Some("nowhere"), &anyhow::anyhow!("no such server"));
        assert_eq!(r.outcome, Outcome::Error);
        assert_eq!(r.exit_code(true), 4);
    }

    #[test]
    fn setup_problems_are_invalid_so_they_exit_one_like_usage_errors() {
        let r = Report::unusable_setup("", "http://host", &anyhow::anyhow!("Project path does not exist: x"));
        assert_eq!(r.outcome, Outcome::Invalid);
        assert_eq!(r.exit_code(true), 1);
    }

    #[test]
    fn pre_publish_url_is_built_from_path_segments() {
        let url = |host: &str| pre_publish_url(host, "db").map(|url| url.to_string());
        assert_eq!(url("https://host").unwrap(), "https://host/v1/database/db/pre_publish");
        assert_eq!(
            url("https://host/base/").unwrap(),
            "https://host/base/v1/database/db/pre_publish"
        );
        assert_eq!(
            pre_publish_url("https://host", "a b").unwrap().path(),
            "/v1/database/a%20b/pre_publish"
        );
        for rejected in ["https://host/?x=1", "https://host/#frag", "ftp://host", "not a url"] {
            assert!(url(rejected).is_err(), "{rejected}");
        }
    }
}
