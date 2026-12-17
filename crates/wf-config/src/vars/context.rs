use std::collections::HashMap;
#[derive(::jumo_derive::Jumo, Clone)]
#[jumo(kind = "struct", domain = "Config", module = "Config.ConfigVars")]
pub struct ConfigVarContext {
    explicit_vars: HashMap<String, String>,
    env_vars: HashMap<String, String>,
}

impl Default for ConfigVarContext {
    fn default() -> Self {
        let mut env_vars: HashMap<String, String> = std::env::vars().collect();
        // orion-sec protected variables (`${SEC_*}`), matching warp-parse.
        // Support both the wparse dot-dir and the fusion dot-dir so a shared
        // deployment can keep a single `sec_key.toml`; `.wfusion` wins when
        // both exist. The protected dictionary overrides a same-named process
        // env var, matching warp-parse's `${SEC_*}` precedence.
        for dot_dir in [".warp_parse", ".wfusion"] {
            if let Ok(dict) =
                orion_sec::load_sec_dict_by(dot_dir, "sec_key.toml", orion_sec::SecFileFmt::Toml)
            {
                for (key, value) in dict.iter() {
                    env_vars.insert(key.as_str().to_string(), value.to_string());
                }
            }
        }
        Self {
            explicit_vars: HashMap::new(),
            env_vars,
        }
    }
}

impl ConfigVarContext {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn from_explicit_vars(explicit_vars: HashMap<String, String>) -> Self {
        Self {
            explicit_vars,
            ..Self::default()
        }
    }

    pub fn explicit_vars(&self) -> &HashMap<String, String> {
        &self.explicit_vars
    }

    pub fn env_var_value(&self, ident: &str) -> Option<String> {
        self.env_vars.get(ident).cloned()
    }

    pub fn resolve_external_var(&self, ident: &str) -> Option<String> {
        self.explicit_vars
            .get(ident)
            .cloned()
            .or_else(|| self.env_vars.get(ident).cloned())
    }

    pub fn materialize_vars(&self, file_vars: &HashMap<String, String>) -> HashMap<String, String> {
        let mut out = file_vars.clone();
        for (key, value) in &self.explicit_vars {
            out.insert(key.clone(), value.clone());
        }
        out
    }
}

impl std::fmt::Debug for ConfigVarContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConfigVarContext")
            .field("explicit_vars", &redact_sec_map(&self.explicit_vars))
            .field("env_vars", &redact_sec_map(&self.env_vars))
            .finish()
    }
}

/// Replace `SEC_*` values with `<redacted>` for `Debug` output.
fn redact_sec_map(map: &HashMap<String, String>) -> HashMap<String, String> {
    map.iter()
        .map(|(key, value)| {
            if key.to_ascii_uppercase().starts_with("SEC_") {
                (key.clone(), "<redacted>".to_string())
            } else {
                (key.clone(), value.clone())
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn debug_redacts_sec_values() {
        let mut explicit = HashMap::new();
        explicit.insert("SEC_WP_GIT_TOKEN".to_string(), "s3cret".to_string());
        explicit.insert("PLAIN_VAR".to_string(), "visible".to_string());
        let ctx = ConfigVarContext::from_explicit_vars(explicit);
        let debug = format!("{ctx:?}");
        assert!(!debug.contains("s3cret"), "debug leaked secret: {debug}");
        assert!(debug.contains("<redacted>"), "got: {debug}");
        assert!(debug.contains("visible"), "got: {debug}");
    }
}
