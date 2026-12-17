use std::fmt;

use serde::{Deserialize, Serialize};

// ---------------------------------------------------------------------------
// Project remote config (mirrors warp-parse [project_remote] pattern)
// ---------------------------------------------------------------------------

/// Remote rule-source sync configuration (`[project_remote]` in wfusion.toml).
///
/// Drives `wfadm conf update` (and, later, admin_api reload): a managed set of
/// directories (`models`, `conf`, `topology`, `connectors`) is synced from a
/// remote git repo at a given version tag, validated, and rolled back on
/// failure. See `docs/design/project_remote_alignment.md`.
///
/// Two modes:
/// - **Single-repo**: `repo` set, `models`/`infra` unset — one repo owns all
///   managed dirs.
/// - **Dual-repo**: `models` and/or `infra` set — each group owns a subset
///   (`models` → `models/`; `infra` → `conf`,`topology`,`connectors`).
///
/// Private HTTP(S) remotes can authenticate with `username` + `password`
/// (a Gitea access token works as the password; `token` is an alias). Prefer
/// `${SEC_*}` variables from the protected orion-sec dictionary.
#[derive(Default, PartialEq, Eq, Deserialize, Serialize, Clone, ::jumo_derive::Jumo)]
#[serde(deny_unknown_fields)]
#[jumo(kind = "struct", domain = "Config", module = "Config.ConfigIo")]
pub struct ProjectRemoteConf {
    #[serde(default, alias = "enable")]
    pub enabled: bool,
    #[serde(default)]
    pub repo: String,
    #[serde(default)]
    pub init_version: String,
    /// HTTP Basic Auth user name. Empty means no authentication.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub username: String,
    /// HTTP Basic Auth password / access token. Never serialized.
    #[serde(default, alias = "token", skip_serializing)]
    pub password: String,
    #[serde(default)]
    pub models: Option<RepoGroupConf>,
    #[serde(default)]
    pub infra: Option<RepoGroupConf>,
}

impl fmt::Debug for ProjectRemoteConf {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let repo = redact_url_userinfo(&self.repo);
        f.debug_struct("ProjectRemoteConf")
            .field("enabled", &self.enabled)
            .field("repo", &repo)
            .field("init_version", &self.init_version)
            .field("username", &self.username)
            .field("password", &redact_secret(&self.password))
            .field("models", &self.models)
            .field("infra", &self.infra)
            .finish()
    }
}

/// One remote group in dual-repo mode (`[project_remote.models]` /
/// `[project_remote.infra]`).
#[derive(Default, PartialEq, Eq, Deserialize, Serialize, Clone, ::jumo_derive::Jumo)]
#[serde(deny_unknown_fields)]
#[jumo(kind = "struct", domain = "Config", module = "Config.ConfigIo")]
pub struct RepoGroupConf {
    #[serde(default)]
    pub repo: String,
    #[serde(default)]
    pub init_version: String,
    /// Optional per-group credential override.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub username: String,
    /// Optional per-group credential override. Never serialized.
    #[serde(default, alias = "token", skip_serializing)]
    pub password: String,
}

impl fmt::Debug for RepoGroupConf {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let repo = redact_url_userinfo(&self.repo);
        f.debug_struct("RepoGroupConf")
            .field("repo", &repo)
            .field("init_version", &self.init_version)
            .field("username", &self.username)
            .field("password", &redact_secret(&self.password))
            .finish()
    }
}

fn redact_secret(value: &str) -> &'static str {
    if value.is_empty() { "" } else { "<redacted>" }
}

/// Replace HTTP(S) URL user-info with `***` before it reaches `Debug` output.
/// SSH URLs use `user@host` legitimately and are left untouched.
fn redact_url_userinfo(url: &str) -> String {
    let authority_start = if url
        .get(..8)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("https://"))
    {
        8
    } else if url
        .get(..7)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("http://"))
    {
        7
    } else {
        return url.to_string();
    };
    let rest = &url[authority_start..];
    let authority_end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    let authority = &rest[..authority_end];
    let Some(at) = authority.rfind('@') else {
        return url.to_string();
    };
    format!(
        "{}***{}",
        &url[..authority_start],
        &url[authority_start + at..]
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn missing_section_uses_defaults() {
        // Empty TOML → all defaults (mirrors a config without [project_remote]).
        let conf: ProjectRemoteConf = toml::from_str("").unwrap();
        assert!(!conf.enabled);
        assert!(conf.repo.is_empty());
        assert!(conf.init_version.is_empty());
        assert!(conf.username.is_empty());
        assert!(conf.password.is_empty());
        assert!(conf.models.is_none());
        assert!(conf.infra.is_none());
    }

    #[test]
    fn single_repo_parses() {
        let toml = r#"
enabled = true
repo = "https://github.com/wp-labs/wf-rules.git"
init_version = "v0.1.0"
"#;
        let conf: ProjectRemoteConf = toml::from_str(toml).unwrap();
        assert!(conf.enabled);
        assert_eq!(conf.repo, "https://github.com/wp-labs/wf-rules.git");
        assert_eq!(conf.init_version, "v0.1.0");
        assert!(conf.models.is_none());
        assert!(conf.infra.is_none());
    }

    #[test]
    fn dual_repo_parses() {
        let toml = r#"
enabled = true
init_version = "v0.1.0"

[models]
repo = "https://github.com/wp-labs/wf-rules-models.git"
init_version = "v0.1.0"

[infra]
repo = "https://github.com/wp-labs/wf-rules-infra.git"
"#;
        let conf: ProjectRemoteConf = toml::from_str(toml).unwrap();
        assert!(conf.enabled);
        assert!(conf.repo.is_empty());
        let models = conf.models.unwrap();
        assert_eq!(
            models.repo,
            "https://github.com/wp-labs/wf-rules-models.git"
        );
        let infra = conf.infra.unwrap();
        assert_eq!(infra.repo, "https://github.com/wp-labs/wf-rules-infra.git");
    }

    #[test]
    fn rejects_unknown_field() {
        // deny_unknown_fields must reject bogus keys.
        let toml = r#"
enabled = true
bogus_field = "x"
"#;
        let res: Result<ProjectRemoteConf, _> = toml::from_str(toml);
        assert!(res.is_err(), "expected unknown-field rejection");
    }

    #[test]
    fn enable_alias_works() {
        // `enable` is an alias for `enabled`.
        let toml = "enable = true\n";
        let conf: ProjectRemoteConf = toml::from_str(toml).unwrap();
        assert!(conf.enabled);
    }

    #[test]
    fn roundtrip_serialize() {
        let toml = r#"
enabled = true
repo = "r"
init_version = "v1"

[models]
repo = "rm"
init_version = "vm"
"#;
        let conf: ProjectRemoteConf = toml::from_str(toml).unwrap();
        let serialized = toml::to_string(&conf).unwrap();
        let reparsed: ProjectRemoteConf = toml::from_str(&serialized).unwrap();
        assert_eq!(conf, reparsed);
    }

    #[test]
    fn credentials_parse_for_single_and_group() {
        let toml = r#"
enabled = true
repo = "https://git.example.com/acme/project.git"
username = "git-user"
password = "s3cret-token"

[models]
repo = "https://git.example.com/acme/models.git"
username = "group-user"
password = "group-token"
"#;
        let conf: ProjectRemoteConf = toml::from_str(toml).unwrap();
        assert_eq!(conf.username, "git-user");
        assert_eq!(conf.password, "s3cret-token");
        let models = conf.models.as_ref().expect("models group");
        assert_eq!(models.username, "group-user");
        assert_eq!(models.password, "group-token");
    }

    #[test]
    fn token_alias_works_for_password() {
        let conf: ProjectRemoteConf =
            toml::from_str("enabled = true\nusername = \"u\"\ntoken = \"t\"\n").unwrap();
        assert_eq!(conf.username, "u");
        assert_eq!(conf.password, "t");
    }

    #[test]
    fn debug_redacts_password_and_repo_userinfo() {
        let toml = r#"
enabled = true
repo = "https://embedded-user:embedded-token@git.example.com/acme/project.git"
username = "git-user"
password = "s3cret-token"

[models]
repo = "https://group-user:group-token@git.example.com/acme/models.git"
username = "group-user"
password = "group-token"
"#;
        let conf: ProjectRemoteConf = toml::from_str(toml).unwrap();
        let debug = format!("{conf:?}");
        assert!(
            !debug.contains("s3cret-token"),
            "debug leaked password: {debug}"
        );
        assert!(
            !debug.contains("group-token"),
            "debug leaked group password: {debug}"
        );
        assert!(
            !debug.contains("embedded-token"),
            "debug leaked url token: {debug}"
        );
        assert!(
            debug.contains("https://***@git.example.com"),
            "got: {debug}"
        );
    }

    #[test]
    fn serialization_omits_password_but_keeps_username() {
        let toml = r#"
enabled = true
username = "git-user"
password = "s3cret-token"
"#;
        let conf: ProjectRemoteConf = toml::from_str(toml).unwrap();
        let body = toml::to_string(&conf).unwrap();
        assert!(
            !body.contains("s3cret-token"),
            "serialization leaked password: {body}"
        );
        assert!(!body.contains("password"), "got: {body}");
        assert!(body.contains("username = \"git-user\""), "got: {body}");
    }
}
