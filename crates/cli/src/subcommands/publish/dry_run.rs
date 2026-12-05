//! `spacetime publish --dry-run`: the local build and inspection, then `/pre_publish`.
//!
//! Nothing here builds a publish request. A host that ignores unknown query parameters
//! would publish for real if a dry-run flag were sent to the publish endpoint, so the
//! dry run must stop before that request exists.
use std::io::IsTerminal;
use std::path::PathBuf;
use std::process::ExitCode;

use anyhow::Context;
use reqwest::StatusCode;
use serde::Serialize;
use spacetimedb_client_api_messages::name::{PrePublishResult, PrettyPrintStyle};

use super::{environment, pre_publish_response, pretty_print_style_from_env};
use crate::config::Config;
use crate::util::{get_auth_header, AuthHeader};
use crate::ExitWithCode;

/// What `publish` does after the local inspection.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Flow {
    /// Report the `/pre_publish` answer and return before any publish request is built.
    StopAfterPrePublish,
    Publish,
}

impl Flow {
    pub(super) fn of(dry_run: bool) -> Self {
        if dry_run {
            Self::StopAfterPrePublish
        } else {
            Self::Publish
        }
    }
}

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

/// The host's answer to `/pre_publish`, before it is mapped to an [`Outcome`].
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
            reason: Some(reason),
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
            // The host rejects a module it cannot extract a schema from with one of these.
            PreCheck::Status { status, body }
                if matches!(
                    status,
                    StatusCode::BAD_REQUEST | StatusCode::UNPROCESSABLE_ENTITY | StatusCode::INTERNAL_SERVER_ERROR
                ) && !body.trim().is_empty() =>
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

pub(super) struct Input<'a> {
    pub server: Option<&'a str>,
    pub database: &'a str,
    pub domain: &'a str,
    pub host: &'a str,
    pub anon_identity: bool,
    pub program: Program,
    pub env_config: Option<&'a serde_json::Value>,
    pub json: bool,
}

/// Where the module comes from; building is part of the local validation.
pub(super) struct Program {
    pub build: super::BuildInput,
    pub wasm_file: Option<PathBuf>,
    pub js_file: Option<PathBuf>,
}

pub(super) async fn run(config: &mut Config, input: Input<'_>) -> Report {
    let Input {
        server,
        database,
        domain,
        host,
        anon_identity,
        program,
        env_config,
        json,
    } = input;

    let (program_bytes, host_type) = match local_check(program, env_config).await {
        Ok(checked) => checked,
        Err(e) => return Report::with_reason(Outcome::Invalid, database, host, format!("{e:#}")),
    };
    let auth_header = match get_auth_header(config, anon_identity, server, false).await {
        Ok(auth_header) => auth_header,
        Err(e) => return Report::with_reason(Outcome::Error, database, host, format!("{e:#}")),
    };

    // The plan is piped to files and CI logs when stdout is not a terminal, or with `--json`.
    let style = if json || !std::io::stdout().is_terminal() {
        PrettyPrintStyle::NoColor
    } else {
        pretty_print_style_from_env()
    };
    eprintln!("Checking for breaking changes...");
    let check = pre_check(host, domain, host_type, &program_bytes, &auth_header, style).await;
    Report::from_pre_check(database, host, check)
}

async fn local_check(
    program: Program,
    env_config: Option<&serde_json::Value>,
) -> anyhow::Result<(Vec<u8>, &'static str)> {
    let Program {
        build,
        wasm_file,
        js_file,
    } = program;
    let (path_to_program, host_type) = super::build_program(build, wasm_file, js_file).await?;
    let program_bytes = environment::read_program(&path_to_program)?;
    let module_schema = environment::inspect(&program_bytes, host_type).await?;
    let environment = environment::resolve(module_schema.environment(), env_config, |key| std::env::var_os(key))
        .context("invalid environment")?;
    eprint!("{environment}");
    Ok((program_bytes, host_type))
}

async fn pre_check(
    host: &str,
    domain: &str,
    host_type: &str,
    program_bytes: &[u8],
    auth_header: &AuthHeader,
    style: PrettyPrintStyle,
) -> PreCheck {
    let client = match reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()
    {
        Ok(client) => client,
        Err(e) => return PreCheck::Failed(format!("{e:#}")),
    };
    let res = match pre_publish_response(&client, host, domain, host_type, program_bytes, auth_header, style).await {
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
        for code in [
            StatusCode::BAD_REQUEST,
            StatusCode::UNPROCESSABLE_ENTITY,
            StatusCode::INTERNAL_SERVER_ERROR,
        ] {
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
            status(StatusCode::BAD_GATEWAY, "upstream"),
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

    #[test]
    fn dry_run_stops_before_the_publish_request() {
        assert_eq!(Flow::of(true), Flow::StopAfterPrePublish);
        assert_eq!(Flow::of(false), Flow::Publish);
    }
}
