use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;

use orion_error::conversion::{SourceErr, ToStructError};
use wp_connector_api::{SinkBuildCtx, SinkFactory};
use wp_sink_filter::SinkFilter;

use crate::error::{RuntimeReason, RuntimeResult};
use wf_config::sink::{ResolvedRouteSink, SinkConfigBundle};
use wf_engine::sink::{SinkDispatcher, SinkRuntime, WfMetaDisableMatcher};

// ---------------------------------------------------------------------------
// SinkFactoryRegistry — maps sink kind → factory
// ---------------------------------------------------------------------------

/// Registry of `SinkFactory` implementations keyed by sink kind (e.g. `"file"`).
#[derive(::jumo_derive::Jumo)]
#[jumo(kind = "struct", domain = "Runtime", module = "Runtime.SinkFactory")]
pub struct SinkFactoryRegistry {
    factories: HashMap<String, Arc<dyn SinkFactory>>,
    /// Optional per-kind overrides for the parallel-handle capability. Kinds
    /// without an override fall back to [`default_supports_parallel_handles`]
    /// (explicit allowlist; unknown kinds are treated as serial/safe).
    parallel_capabilities: HashMap<String, bool>,
}

impl Default for SinkFactoryRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl SinkFactoryRegistry {
    pub fn new() -> Self {
        Self {
            factories: HashMap::new(),
            parallel_capabilities: HashMap::new(),
        }
    }

    /// Register a factory. The kind is obtained from `factory.kind()`.
    pub fn register(&mut self, factory: Arc<dyn SinkFactory>) {
        self.factories.insert(factory.kind().to_string(), factory);
    }

    /// Import all registered factories from the global `wp_core_connectors` registry.
    /// Callers (e.g., application-level startup) can register additional factories
    /// in the global registry before bootstrap, and they will be picked up here.
    pub fn import_from_global_registry(&mut self) {
        for kind in wp_core_connectors::registry::list_sink_kinds() {
            if let Some(factory) = wp_core_connectors::registry::get_sink_factory(&kind) {
                log::info!("imported sink factory from global registry: kind={kind}");
                self.register(factory);
            }
        }
    }

    fn get(&self, kind: &str) -> Option<&Arc<dyn SinkFactory>> {
        self.factories.get(kind)
    }

    /// Whether a factory for `kind` has been registered.
    pub fn contains_kind(&self, kind: &str) -> bool {
        self.factories.contains_key(kind)
    }

    /// Declare whether a sink kind may own one independent handle per parallel
    /// writer. Overrides the built-in allowlist; assembly code should set this
    /// for custom connectors whose parallel safety is known.
    pub fn register_parallel_capability(&mut self, kind: &str, capable: bool) {
        self.parallel_capabilities
            .insert(kind.to_ascii_lowercase(), capable);
    }

    /// Whether the sink kind supports independent per-writer handles.
    fn supports_parallel_handles(&self, kind: &str) -> bool {
        self.parallel_capabilities
            .get(&kind.to_ascii_lowercase())
            .copied()
            .unwrap_or_else(|| default_supports_parallel_handles(kind))
    }
}

// ---------------------------------------------------------------------------
// Build SinkDispatcher from config bundle
// ---------------------------------------------------------------------------

/// Construct a `SinkDispatcher` from the loaded config bundle.
///
/// For each `ResolvedSinkSpec` in the bundle, looks up the factory by kind,
/// validates, builds a `SinkHandle`, and wraps it in a `SinkRuntime`.
///
/// Business group wildcard patterns are compiled into the dispatcher so routing
/// can match yield targets that are not part of the startup window list.
pub async fn build_sink_dispatcher(
    bundle: &SinkConfigBundle,
    registry: &SinkFactoryRegistry,
    work_root: &Path,
    window_names: &[String],
) -> RuntimeResult<SinkDispatcher> {
    let ctx = SinkBuildCtx::new(work_root.to_path_buf());

    // Build business routes (raw window patterns, sinks). The dispatcher owns
    // the compiled wildmatch matchers.
    let mut routes: Vec<(Vec<String>, Vec<Arc<SinkRuntime>>)> = Vec::new();
    for flex in &bundle.business {
        let sinks = build_sink_runtimes(
            &flex.sinks,
            &flex.tags,
            &flex.wf_meta_disable,
            flex.parallel,
            registry,
            &ctx,
            work_root,
        )
        .await?;
        routes.push((flex.windows.raw_patterns().to_vec(), sinks));
    }

    // Build infra default sinks
    let default_sinks = if let Some(ref fixed) = bundle.infra_default {
        build_sink_runtimes(
            &fixed.sinks,
            &[],
            &fixed.wf_meta_disable,
            fixed.parallel,
            registry,
            &ctx,
            work_root,
        )
        .await?
    } else {
        Vec::new()
    };

    // Build infra error sinks
    let error_sinks = if let Some(ref fixed) = bundle.infra_error {
        build_sink_runtimes(
            &fixed.sinks,
            &[],
            &fixed.wf_meta_disable,
            fixed.parallel,
            registry,
            &ctx,
            work_root,
        )
        .await?
    } else {
        Vec::new()
    };

    let monitor_sinks = if let Some(ref fixed) = bundle.infra_monitor {
        build_sink_runtimes(
            &fixed.sinks,
            &[],
            &fixed.wf_meta_disable,
            fixed.parallel,
            registry,
            &ctx,
            work_root,
        )
        .await?
    } else {
        Vec::new()
    };

    // Startup guard: if no sink can ever receive an alert (no business routes
    // AND no default fallback), every dispatch is a silent no-op. Fail bootstrap
    // so misconfiguration (e.g. wrong sinks/ layout) is caught immediately
    // instead of vanishing matches into the void. error_sinks / monitor_sinks
    // don't count — they only receive on other-sink failure / metrics.
    let total_routes: usize = routes
        .iter()
        .filter(|(patterns, _)| !patterns.is_empty())
        .map(|(_, sinks)| sinks.len())
        .sum();
    if total_routes == 0 && default_sinks.is_empty() {
        return RuntimeReason::Bootstrap
            .to_err()
            .with_detail(format!(
                "no sinks configured — every alert would be dropped. \
                 Expected sinks/ layout: business.d/*.toml (route groups), \
                 infra.d/default.toml (fallback), connectors/sink.d/*.toml \
                 (connector defs) relative to the sinks root. windows loaded={}",
                window_names.len()
            ))
            .err();
    }

    Ok(SinkDispatcher::new(
        routes,
        default_sinks,
        error_sinks,
        monitor_sinks,
    ))
}

/// Build `SinkRuntime` instances from resolved specs.
#[allow(clippy::too_many_arguments)]
async fn build_sink_runtimes(
    specs: &[ResolvedRouteSink],
    tags: &[String],
    wf_meta_disable: &[String],
    parallel: usize,
    registry: &SinkFactoryRegistry,
    ctx: &SinkBuildCtx,
    work_root: &Path,
) -> RuntimeResult<Vec<Arc<SinkRuntime>>> {
    let mut runtimes = Vec::with_capacity(specs.len());

    for resolved in specs {
        let spec = &resolved.spec;
        log::info!(
            "building sink: name={:?} kind={:?} connector={:?}",
            spec.name,
            spec.kind,
            spec.connector_id,
        );
        let Some(factory) = registry.get(&spec.kind) else {
            return RuntimeReason::Bootstrap
                .to_err()
                .with_detail(format!(
                    "no factory registered for sink kind {:?} (connector={:?})",
                    spec.kind, spec.connector_id,
                ))
                .err();
        };

        factory.validate_spec(spec).source_err(
            RuntimeReason::Bootstrap,
            format!("validate sink {:?}", spec.name),
        )?;

        let parallel = parallel.max(1);
        let payload_blind = is_payload_blind_kind(&spec.kind);
        let parallel_handles = registry.supports_parallel_handles(&spec.kind);
        let handle_count = if parallel > 1 && parallel_handles {
            parallel
        } else {
            1
        };
        if parallel > 1 && !parallel_handles {
            log::warn!(
                "sink {:?} (kind={:?}) does not support parallel handles; sharing one handle behind a mutex (parallel={} serialized)",
                spec.name,
                spec.kind,
                parallel
            );
        } else if handle_count > 1 {
            log::info!(
                "sink {:?} (kind={:?}) building {} independent handles for parallel={}",
                spec.name,
                spec.kind,
                handle_count,
                parallel
            );
        }

        // One independent handle per writer for parallel-capable kinds: each
        // consumer worker owns a connection, so `sink_records().await` runs
        // concurrently instead of queueing on a single Mutex<SinkHandle>.
        // Serial kinds keep a single shared handle to preserve integrity and
        // on-disk layout (e.g. file append).
        let mut raw_handles = Vec::with_capacity(handle_count);
        for replica_idx in 0..handle_count {
            let mut build_ctx = if handle_count > 1 {
                SinkBuildCtx::new_with_replica(ctx.work_root.clone(), replica_idx, handle_count)
            } else {
                ctx.clone()
            };
            // A group-level rate limit is split across independent handles so
            // the aggregate stays at the configured hint instead of N×.
            build_ctx.rate_limit_rps = per_handle_rate_limit(ctx.rate_limit_rps, handle_count);
            match factory.build(spec, &build_ctx).await {
                Ok(handle) => raw_handles.push(handle),
                Err(e) => {
                    log::error!(
                        "build sink failed: name={:?} kind={:?} replica={}/{} error={}",
                        spec.name,
                        spec.kind,
                        replica_idx,
                        handle_count,
                        e
                    );
                    // Best-effort cleanup of already-built handles; otherwise
                    // connections/files would be dropped without graceful stop.
                    for (built_idx, mut handle) in raw_handles.into_iter().enumerate() {
                        if let Err(stop_err) = handle.sink.stop().await {
                            log::warn!(
                                "failed to stop sink handle after partial build failure: name={:?} kind={:?} replica={} error={}",
                                spec.name,
                                spec.kind,
                                built_idx,
                                stop_err
                            );
                        }
                    }
                    return Err(RuntimeReason::Bootstrap.to_err().with_source(e));
                }
            }
        }
        let handles = raw_handles
            .into_iter()
            .map(tokio::sync::Mutex::new)
            .collect();

        let filter = build_sink_filter(spec, payload_blind, work_root)?;

        runtimes.push(Arc::new(SinkRuntime {
            name: spec.name.clone(),
            spec: spec.clone(),
            handles,
            live_workers: live_workers_for(parallel, handle_count),
            tags: tags.to_vec(),
            output_fields: resolved.fields.clone(),
            wf_meta_disable: wf_meta_disable.to_vec(),
            wf_meta_disable_matcher: WfMetaDisableMatcher::new(wf_meta_disable),
            parallel,
            payload_blind,
            filter,
            filter_expect: resolved.filter_expect,
        }));
    }

    Ok(runtimes)
}

/// Load and compile the sink filter at bootstrap.
///
/// A configured-but-unusable filter is a hard error: a typo in a routing
/// filter must not degrade into "deliver everything", because the whole
/// point of the filter is to keep `firing` and `resolved` records on
/// different sinks.
fn build_sink_filter(
    spec: &wp_connector_api::SinkSpec,
    payload_blind: bool,
    work_root: &Path,
) -> RuntimeResult<Option<Arc<SinkFilter>>> {
    let Some(configured) = spec.filter.as_deref() else {
        return Ok(None);
    };
    if configured.trim().is_empty() {
        return RuntimeReason::Bootstrap
            .to_err()
            .with_detail(format!(
                "sink {:?} (connector={:?}): `filter` is empty",
                spec.name, spec.connector_id
            ))
            .err();
    }
    // The filter cannot be evaluated on a payload-blind sink — its rows are
    // never materialized, so the records would silently ignore the filter.
    if payload_blind {
        return RuntimeReason::Bootstrap
            .to_err()
            .with_detail(format!(
                "sink {:?} (kind={:?}): `filter` is not supported on a payload-blind sink",
                spec.name, spec.kind
            ))
            .err();
    }

    let configured_path = Path::new(configured);
    let resolved: PathBuf = if configured_path.is_absolute() {
        configured_path.to_path_buf()
    } else {
        work_root.join(configured_path)
    };
    let filter = SinkFilter::load(&resolved).map_err(|err| {
        RuntimeReason::Bootstrap.to_err().with_detail(format!(
            "sink {:?} (connector={:?}): cannot load filter {:?} (resolved to {}): {err}",
            spec.name,
            spec.connector_id,
            configured,
            resolved.display()
        ))
    })?;
    log::info!(
        "loaded sink filter: sink={:?} path={} expr={}",
        spec.name,
        resolved.display(),
        filter
    );
    Ok(Some(Arc::new(filter)))
}

/// Payload-blind connector kinds: the sink discards payloads without reading
/// them, so columnar alert batches are confirmed without materializing rows
/// (the Flink discarding-sink contract). Kind-based until wp-connector-api
/// grows a capability query.
fn is_payload_blind_kind(kind: &str) -> bool {
    kind.eq_ignore_ascii_case("blackhole")
        || kind.eq_ignore_ascii_case("discard")
        || kind.eq_ignore_ascii_case("devnull")
}

/// Known sink kinds that can safely run one independent handle per parallel
/// writer (connection-oriented / remote sinks). Everything else — including
/// `file` (shared append/rolling state and existing single-file layout) and
/// unknown third-party kinds — defaults to a single shared handle.
///
/// Assembly code can extend/override this via
/// [`SinkFactoryRegistry::register_parallel_capability`]. Long-term this should
/// move to a `SinkFactory` capability query in `wp-connector-api`.
const DEFAULT_PARALLEL_SINK_KINDS: &[&str] = &[
    "blackhole",
    "discard",
    "devnull",
    "tcp",
    "syslog",
    "udp",
    "kafka",
    "doris",
    "http",
    "elasticsearch",
    "clickhouse",
    "mysql",
    "postgres",
    "dmdb",
    "prometheus",
    "victorialogs",
    "victoriametrics",
];

fn default_supports_parallel_handles(kind: &str) -> bool {
    DEFAULT_PARALLEL_SINK_KINDS
        .iter()
        .any(|known| known.eq_ignore_ascii_case(kind))
}

/// Split a group-level rate limit across independent handles.
fn per_handle_rate_limit(total: usize, handle_count: usize) -> usize {
    if total == 0 || handle_count <= 1 {
        total
    } else {
        total.div_ceil(handle_count)
    }
}

/// Initial live-worker counts per handle: independent handles get one worker
/// each; a shared serial handle gets all `parallel` workers so it is stopped
/// only when the last consumer exits.
fn live_workers_for(parallel: usize, handle_count: usize) -> Vec<AtomicUsize> {
    let parallel = parallel.max(1);
    let handle_count = handle_count.max(1);
    let mut counts = vec![0usize; handle_count];
    for worker in 0..parallel {
        counts[worker % handle_count] += 1;
    }
    counts.into_iter().map(AtomicUsize::new).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn spec(name: &str, kind: &str, filter: Option<&str>) -> wp_connector_api::SinkSpec {
        wp_connector_api::SinkSpec {
            group: "g".to_string(),
            name: name.to_string(),
            kind: kind.to_string(),
            connector_id: "conn".to_string(),
            params: Default::default(),
            filter: filter.map(str::to_string),
        }
    }

    fn err_text(err: &crate::error::RuntimeError) -> String {
        format!("{err:?}")
    }

    #[test]
    fn no_filter_yields_none() {
        let dir = tempfile::TempDir::new().unwrap();
        assert!(
            build_sink_filter(&spec("s", "file", None), false, dir.path())
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn relative_filter_path_resolves_against_work_root() {
        let dir = tempfile::TempDir::new().unwrap();
        std::fs::create_dir_all(dir.path().join("sinks/filters")).unwrap();
        std::fs::write(
            dir.path().join("sinks/filters/resolved.cond"),
            "$__wfu_status == chars(resolved)\n",
        )
        .unwrap();

        let filter = build_sink_filter(
            &spec("s", "file", Some("sinks/filters/resolved.cond")),
            false,
            dir.path(),
        )
        .expect("filter loads")
        .expect("filter present");

        let mut record = wp_model_core::model::DataRecord::default();
        record.push(wp_model_core::model::DataField::from_chars(
            "__wfu_status",
            "resolved",
        ));
        assert!(filter.deliver(&record, true));
    }

    #[test]
    fn absolute_filter_path_is_used_as_is() {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("abs.cond");
        std::fs::write(&path, "$level == chars(critical)\n").unwrap();

        let other_root = tempfile::TempDir::new().unwrap();
        assert!(
            build_sink_filter(
                &spec("s", "file", Some(&path.to_string_lossy())),
                false,
                other_root.path()
            )
            .expect("absolute path ignores work root")
            .is_some()
        );
    }

    #[test]
    fn missing_filter_file_fails_bootstrap() {
        let dir = tempfile::TempDir::new().unwrap();
        let err = build_sink_filter(
            &spec("s", "file", Some("sinks/filters/nope.cond")),
            false,
            dir.path(),
        )
        .unwrap_err();
        let text = err_text(&err);
        assert!(text.contains("cannot load filter"), "got: {text}");
        assert!(text.contains("nope.cond"), "got: {text}");
    }

    #[test]
    fn empty_filter_file_fails_bootstrap() {
        let dir = tempfile::TempDir::new().unwrap();
        std::fs::write(dir.path().join("blank.cond"), "  \n\t\n").unwrap();
        let err = build_sink_filter(&spec("s", "file", Some("blank.cond")), false, dir.path())
            .unwrap_err();
        assert!(err_text(&err).contains("empty"), "got: {}", err_text(&err));
    }

    #[test]
    fn invalid_filter_syntax_fails_bootstrap() {
        let dir = tempfile::TempDir::new().unwrap();
        std::fs::write(dir.path().join("bad.cond"), "$status ==\n").unwrap();
        let err =
            build_sink_filter(&spec("s", "file", Some("bad.cond")), false, dir.path()).unwrap_err();
        assert!(err_text(&err).contains("cannot load filter"));
    }

    #[test]
    fn blank_filter_value_fails_bootstrap() {
        let dir = tempfile::TempDir::new().unwrap();
        let err =
            build_sink_filter(&spec("s", "file", Some("   ")), false, dir.path()).unwrap_err();
        assert!(
            err_text(&err).contains("`filter` is empty"),
            "got: {}",
            err_text(&err)
        );
    }

    #[test]
    fn filter_file_may_carry_full_line_comments() {
        let dir = tempfile::TempDir::new().unwrap();
        std::fs::write(
            dir.path().join("commented.cond"),
            "# 恢复通道\n// 整行注释会被忽略\n\n$__wfu_status == chars(resolved)\n",
        )
        .unwrap();

        let filter = build_sink_filter(
            &spec("s", "file", Some("commented.cond")),
            false,
            dir.path(),
        )
        .expect("comment lines must be ignored")
        .expect("filter present");

        let mut resolved = wp_model_core::model::DataRecord::default();
        resolved.push(wp_model_core::model::DataField::from_chars(
            "__wfu_status",
            "resolved",
        ));
        assert!(filter.deliver(&resolved, true));
    }

    #[test]
    fn comments_only_filter_file_fails_bootstrap() {
        let dir = tempfile::TempDir::new().unwrap();
        std::fs::write(dir.path().join("only_comments.cond"), "# nada\n// nada\n").unwrap();
        let err = build_sink_filter(
            &spec("s", "file", Some("only_comments.cond")),
            false,
            dir.path(),
        )
        .unwrap_err();
        assert!(err_text(&err).contains("empty"), "got: {}", err_text(&err));
    }

    #[test]
    fn payload_blind_sink_rejects_filter() {
        let dir = tempfile::TempDir::new().unwrap();
        std::fs::write(dir.path().join("f.cond"), "$status == chars(x)\n").unwrap();
        let err = build_sink_filter(&spec("s", "blackhole", Some("f.cond")), true, dir.path())
            .unwrap_err();
        assert!(
            err_text(&err).contains("payload-blind"),
            "got: {}",
            err_text(&err)
        );
    }

    // -----------------------------------------------------------------------
    // End-to-end: one rule output, two sinks split by `__wfu_status`
    // -----------------------------------------------------------------------

    fn write_alert_split_layout(root: &Path) {
        let connector = root.join("connectors/sink.d/file_json.toml");
        std::fs::create_dir_all(connector.parent().unwrap()).unwrap();
        std::fs::write(
            &connector,
            r#"
[[connectors]]
id = "file_json"
type = "file"
allow_override = ["file"]

[connectors.params]
fmt = "json"
base = "."
file = "default.jsonl"
"#,
        )
        .unwrap();

        std::fs::create_dir_all(root.join("sinks/business.d")).unwrap();
        std::fs::write(root.join("sinks/defaults.toml"), "").unwrap();
        std::fs::write(
            root.join("sinks/business.d/alert_split.toml"),
            r#"
[sink_group]
name = "alert_split"
windows = ["alerts"]

[[sink_group.sinks]]
connect = "file_json"
name = "firing_lane"
filter = "filters/firing.cond"

[sink_group.sinks.params]
file = "firing.jsonl"

[[sink_group.sinks]]
connect = "file_json"
name = "resolved_lane"
filter = "filters/resolved.cond"

[sink_group.sinks.params]
file = "resolved.jsonl"
"#,
        )
        .unwrap();

        std::fs::create_dir_all(root.join("filters")).unwrap();
        // firing.cond 带一个注释头：确认 `wp-sink-filter` 的整行注释在真实的
        // 启动期加载路径上也生效（不只是 crate 内部的 parse 单测）。
        std::fs::write(
            root.join("filters/firing.cond"),
            "# 告警事实表：只要 firing\n// 与 __wfu_status 的取值对齐\n$__wfu_status == chars(firing)\n",
        )
        .unwrap();
        std::fs::write(
            root.join("filters/resolved.cond"),
            "$__wfu_status == chars(resolved)\n",
        )
        .unwrap();
    }

    async fn build_alert_split_dispatcher(root: &Path) -> SinkDispatcher {
        let bundle = wf_config::sink::load_sink_config_with_context(
            &root.join("sinks"),
            &wf_config::ConfigVarContext::new(),
            Some(root),
        )
        .expect("load sink bundle");
        let mut registry = SinkFactoryRegistry::new();
        registry.register(Arc::new(
            wp_core_connectors::sinks::file_factory::FileFactory,
        ));
        build_sink_dispatcher(&bundle, &registry, root, &[])
            .await
            .expect("build dispatcher")
    }

    fn status_record(status: &str) -> wp_model_core::model::DataRecord {
        let mut record = wp_model_core::model::DataRecord::default();
        record.push(wp_model_core::model::DataField::from_chars(
            "__wfu_status",
            status,
        ));
        record.push(wp_model_core::model::DataField::from_chars(
            "message", "cpu high",
        ));
        record
    }

    fn route_sink(kind: &str, name: &str) -> ResolvedRouteSink {
        ResolvedRouteSink {
            spec: wp_connector_api::SinkSpec {
                group: "g".to_string(),
                name: name.to_string(),
                kind: kind.to_string(),
                connector_id: name.to_string(),
                params: Default::default(),
                filter: None,
            },
            fields: None,
            filter_expect: true,
        }
    }

    #[test]
    fn parallel_capability_defaults_to_explicit_allowlist() {
        assert!(default_supports_parallel_handles("kafka"));
        assert!(default_supports_parallel_handles("HTTP"));
        assert!(!default_supports_parallel_handles("file"));
        assert!(
            !default_supports_parallel_handles("some-unknown-connector"),
            "unknown kinds must default to serial (safe)"
        );

        let mut registry = SinkFactoryRegistry::new();
        assert!(!registry.supports_parallel_handles("file"));
        registry.register_parallel_capability("FILE", true);
        assert!(registry.supports_parallel_handles("file"));
        registry.register_parallel_capability("custom", true);
        assert!(registry.supports_parallel_handles("custom"));
    }

    #[test]
    fn rate_limit_is_split_across_handles() {
        assert_eq!(per_handle_rate_limit(0, 4), 0);
        assert_eq!(per_handle_rate_limit(100, 1), 100);
        assert_eq!(per_handle_rate_limit(100, 4), 25);
        assert_eq!(per_handle_rate_limit(101, 4), 26);
    }

    #[test]
    fn live_workers_match_handle_sharing() {
        let shared: Vec<usize> = live_workers_for(4, 1)
            .into_iter()
            .map(|n| n.into_inner())
            .collect();
        assert_eq!(shared, vec![4]);
        let parallel: Vec<usize> = live_workers_for(4, 4)
            .into_iter()
            .map(|n| n.into_inner())
            .collect();
        assert_eq!(parallel, vec![1, 1, 1, 1]);
    }

    struct RecordingFlakyFactory {
        attempts: Arc<std::sync::atomic::AtomicUsize>,
        stops: Arc<std::sync::atomic::AtomicUsize>,
        fail_on: usize,
    }

    struct RecordingStopSink {
        stops: Arc<std::sync::atomic::AtomicUsize>,
    }

    impl wp_connector_api::SinkDefProvider for RecordingFlakyFactory {
        fn sink_def(&self) -> wp_connector_api::ConnectorDef {
            wp_connector_api::ConnectorDef {
                id: "flaky".to_string(),
                kind: "flaky".to_string(),
                scope: Default::default(),
                allow_override: Vec::new(),
                default_params: Default::default(),
                origin: None,
            }
        }
    }

    #[async_trait::async_trait]
    impl wp_connector_api::SinkFactory for RecordingFlakyFactory {
        fn kind(&self) -> &'static str {
            "flaky"
        }
        async fn build(
            &self,
            _spec: &wp_connector_api::SinkSpec,
            _ctx: &SinkBuildCtx,
        ) -> wp_connector_api::SinkResult<wp_connector_api::SinkHandle> {
            let attempt = self
                .attempts
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if attempt == self.fail_on {
                return Err(wp_connector_api::SinkReason::sink("boom"));
            }
            Ok(wp_connector_api::SinkHandle::new(Box::new(
                RecordingStopSink {
                    stops: Arc::clone(&self.stops),
                },
            )))
        }
    }

    #[async_trait::async_trait]
    impl wp_connector_api::AsyncCtrl for RecordingStopSink {
        async fn stop(&mut self) -> wp_connector_api::SinkResult<()> {
            self.stops.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(())
        }
        async fn reconnect(&mut self) -> wp_connector_api::SinkResult<()> {
            Ok(())
        }
    }

    #[async_trait::async_trait]
    impl wp_connector_api::AsyncRawDataSink for RecordingStopSink {
        async fn sink_str(&mut self, _data: &str) -> wp_connector_api::SinkResult<()> {
            Ok(())
        }
        async fn sink_bytes(&mut self, _data: &[u8]) -> wp_connector_api::SinkResult<()> {
            Ok(())
        }
        async fn sink_str_batch(&mut self, _data: Vec<&str>) -> wp_connector_api::SinkResult<()> {
            Ok(())
        }
        async fn sink_bytes_batch(
            &mut self,
            _data: Vec<&[u8]>,
        ) -> wp_connector_api::SinkResult<()> {
            Ok(())
        }
    }

    #[async_trait::async_trait]
    impl wp_connector_api::AsyncRecordSink for RecordingStopSink {
        async fn sink_record(
            &mut self,
            _data: &wp_model_core::model::DataRecord,
        ) -> wp_connector_api::SinkResult<()> {
            Ok(())
        }
        async fn sink_records(
            &mut self,
            _data: Vec<Arc<wp_model_core::model::DataRecord>>,
        ) -> wp_connector_api::SinkResult<()> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn partial_build_failure_stops_already_built_handles() {
        let dir = tempfile::TempDir::new().unwrap();
        let ctx = SinkBuildCtx::new(dir.path().to_path_buf());
        let attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let stops = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let mut registry = SinkFactoryRegistry::new();
        registry.register(Arc::new(RecordingFlakyFactory {
            attempts: Arc::clone(&attempts),
            stops: Arc::clone(&stops),
            fail_on: 2,
        }));
        registry.register_parallel_capability("flaky", true);
        let err = match build_sink_runtimes(
            &[route_sink("flaky", "flaky")],
            &[],
            &[],
            4,
            &registry,
            &ctx,
            dir.path(),
        )
        .await
        {
            Ok(_) => panic!("third handle build must fail"),
            Err(err) => err,
        };
        assert!(err_text(&err).contains("boom"), "got: {}", err_text(&err));
        assert_eq!(attempts.load(std::sync::atomic::Ordering::SeqCst), 3);
        assert_eq!(
            stops.load(std::sync::atomic::Ordering::SeqCst),
            2,
            "the two already-built handles are stopped on failure"
        );
    }

    #[tokio::test]
    async fn parallel_capable_sink_builds_one_handle_per_worker() {
        let dir = tempfile::TempDir::new().unwrap();
        let ctx = SinkBuildCtx::new(dir.path().to_path_buf());
        let mut registry = SinkFactoryRegistry::new();
        registry.register(Arc::new(
            wp_core_connectors::sinks::blackhole_factory::BlackHoleFactory,
        ));
        let runtimes = build_sink_runtimes(
            &[route_sink("blackhole", "bh")],
            &[],
            &[],
            4,
            &registry,
            &ctx,
            dir.path(),
        )
        .await
        .unwrap();
        assert_eq!(runtimes.len(), 1);
        assert_eq!(
            runtimes[0].handles.len(),
            4,
            "parallel-capable sink owns one handle per worker"
        );
        assert_eq!(runtimes[0].parallel, 4);
    }

    #[tokio::test]
    async fn serial_file_sink_shares_one_handle_even_with_parallel() {
        let dir = tempfile::TempDir::new().unwrap();
        let ctx = SinkBuildCtx::new(dir.path().to_path_buf());
        let mut registry = SinkFactoryRegistry::new();
        registry.register(Arc::new(
            wp_core_connectors::sinks::file_factory::FileFactory,
        ));
        let runtimes = build_sink_runtimes(
            &[route_sink("file", "file_out")],
            &[],
            &[],
            4,
            &registry,
            &ctx,
            dir.path(),
        )
        .await
        .unwrap();
        assert_eq!(runtimes.len(), 1);
        assert_eq!(
            runtimes[0].handles.len(),
            1,
            "file sink must keep a single shared handle"
        );
        assert_eq!(runtimes[0].parallel, 4);
    }

    #[tokio::test]
    async fn firing_and_resolved_land_in_separate_sink_files() {
        let dir = tempfile::TempDir::new().unwrap();
        let root = dir.path();
        write_alert_split_layout(root);
        let dispatcher = build_alert_split_dispatcher(root).await;

        let (matched, had_error) = dispatcher
            .dispatch("alerts", &status_record("firing"))
            .await;
        assert_eq!(matched, 1);
        assert!(!had_error);
        let (_, had_error) = dispatcher
            .dispatch("alerts", &status_record("resolved"))
            .await;
        assert!(!had_error);

        dispatcher.stop_all().await;

        let firing = std::fs::read_to_string(root.join("firing.jsonl")).expect("firing file");
        let resolved = std::fs::read_to_string(root.join("resolved.jsonl")).expect("resolved file");

        assert_eq!(
            firing.lines().count(),
            1,
            "firing lane got one line: {firing:?}"
        );
        assert!(
            firing.contains("\"firing\""),
            "firing lane holds the firing record: {firing:?}"
        );
        assert!(!firing.contains("resolved"), "{firing:?}");

        assert_eq!(
            resolved.lines().count(),
            1,
            "resolved lane got one line: {resolved:?}"
        );
        assert!(
            resolved.contains("\"resolved\""),
            "resolved lane holds the resolved record: {resolved:?}"
        );
        assert!(!resolved.contains("firing"), "{resolved:?}");
    }

    #[tokio::test]
    async fn missing_filter_file_aborts_dispatcher_build() {
        let dir = tempfile::TempDir::new().unwrap();
        let root = dir.path();
        write_alert_split_layout(root);
        std::fs::remove_file(root.join("filters/resolved.cond")).unwrap();

        let bundle = wf_config::sink::load_sink_config_with_context(
            &root.join("sinks"),
            &wf_config::ConfigVarContext::new(),
            Some(root),
        )
        .expect("config itself is valid");
        let mut registry = SinkFactoryRegistry::new();
        registry.register(Arc::new(
            wp_core_connectors::sinks::file_factory::FileFactory,
        ));

        let err = match build_sink_dispatcher(&bundle, &registry, root, &[]).await {
            Ok(_) => panic!("a missing filter file must abort bootstrap"),
            Err(err) => err,
        };
        let text = err_text(&err);
        assert!(text.contains("resolved.cond"), "got: {text}");
    }
}
