//! The parallel pre-pass of the transform build must not change what gets built or reported.

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt::Write as _,
    path::Path,
    time::Duration,
};

use futures::{StreamExt, stream::BoxStream};
use vector_lib::{
    extra_context::ExtraContext,
    source_sender::{SourceSender, SourceSenderItem},
};

use crate::{
    config::{Config, ConfigBuilder, ConfigDiff},
    enrichment_tables::EnrichmentTables,
    event::{Event, EventContainer, LogEvent, Metric, MetricKind, MetricValue},
    test_util::{
        mock::{basic_sink, basic_source},
        trace_init,
    },
    topology::{
        RunningTopology,
        builder::{METRICS_STORAGE, TopologyPieces, TopologyPiecesBuilder},
    },
    transforms::remap::RemapConfig,
};

fn remap(source: &str) -> RemapConfig {
    toml::from_str(&format!("source = '''{source}'''")).unwrap()
}

/// `chains` chains of two remaps each, with distinct program text per chain. The second remap of
/// each chain listed in `broken` does not compile.
fn config(chains: usize, broken: &[usize]) -> Config {
    let mut builder = ConfigBuilder::default();
    builder.add_source("in", basic_source().1);
    for chain in 0..chains {
        builder.add_transform(
            format!("c{chain}_a"),
            &["in"],
            remap(&format!(".chain = {chain}\n.a = \"value-{chain}\"")),
        );
        let second = if broken.contains(&chain) {
            format!(".b = {chain} +")
        } else {
            format!(".b = to_string!(.chain) + \"-{chain}\"")
        };
        builder.add_transform(
            format!("c{chain}_b"),
            &[&format!("c{chain}_a")],
            remap(&second),
        );
        builder.add_sink(
            format!("out{chain}"),
            &[&format!("c{chain}_b")],
            basic_sink(1).1,
        );
    }
    builder.build().unwrap()
}

async fn build(config: &Config, threads: usize) -> Result<TopologyPieces, Vec<String>> {
    let diff = ConfigDiff::initial(config);
    TopologyPiecesBuilder::new(config, &diff)
        .with_compile_threads(threads)
        .with_extra_context(ExtraContext::default())
        .build()
        .await
}

fn shape(pieces: &TopologyPieces) -> (BTreeSet<String>, BTreeSet<String>) {
    (
        pieces.tasks.keys().map(ToString::to_string).collect(),
        pieces.inputs.keys().map(ToString::to_string).collect(),
    )
}

#[tokio::test]
async fn parallel_and_sequential_builds_are_identical() {
    let sequential = build(&config(12, &[]), 1).await.unwrap();
    let parallel = build(&config(12, &[]), 4).await.unwrap();
    assert_eq!(shape(&sequential), shape(&parallel));
    assert!(shape(&parallel).0.contains("c11_b"));
}

#[tokio::test]
async fn compile_errors_are_reported_identically() {
    let sequential = build(&config(12, &[3, 9]), 1).await.err().unwrap();
    let parallel = build(&config(12, &[3, 9]), 4).await.err().unwrap();
    assert_eq!(sequential, parallel);
    assert_eq!(parallel.len(), 2, "{parallel:?}");
    assert!(
        parallel[0].starts_with("Transform \"c3_b\""),
        "{parallel:?}"
    );
    assert!(
        parallel[1].starts_with("Transform \"c9_b\""),
        "{parallel:?}"
    );
}

#[tokio::test]
async fn single_compile_error_among_many_is_reported() {
    let errors = build(&config(16, &[7]), 8).await.err().unwrap();
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert!(errors[0].contains("c7_b"), "{errors:?}");
}

/// A long `if / else if` ladder recurses deeply in the VRL compiler. The workers of the pre-pass
/// must have a stack at least as large as the main thread the compile used to run on. Unoptimised
/// test builds use far bigger frames than release (where 1500 levels fit), hence the lower depth.
#[tokio::test]
async fn deeply_nested_programs_compile_on_worker_threads() {
    const DEPTH: usize = 300;
    let mut program = String::from("if .x == \"v0\" { .y = 0 }");
    for i in 1..DEPTH {
        write!(program, " else if .x == \"v{i}\" {{ .y = {i} }}").unwrap();
    }

    let mut builder = ConfigBuilder::default();
    builder.add_source("in", basic_source().1);
    for t in 0..4 {
        builder.add_transform(format!("r{t}"), &["in"], remap(&program));
        builder.add_sink(format!("out{t}"), &[&format!("r{t}")], basic_sink(1).1);
    }
    let config = builder.build().unwrap();
    let pieces = build(&config, 4).await.unwrap();
    assert!(shape(&pieces).0.contains("r3"));
}

/// Several transforms fed by one remap must not each compile that upstream remap concurrently.
#[tokio::test]
async fn shared_upstream_is_compiled_once() {
    let upstream = ".shared_upstream = true";
    let mut builder = ConfigBuilder::default();
    builder.add_source("in", basic_source().1);
    builder.add_transform("up", &["in"], remap(upstream));
    for t in 0..8 {
        builder.add_transform(
            format!("down{t}"),
            &["up"],
            remap(&format!(".shared_down = {t}")),
        );
        builder.add_sink(format!("out{t}"), &[&format!("down{t}")], basic_sink(1).1);
    }
    let config = builder.build().unwrap();
    build(&config, 8).await.unwrap();
    assert_eq!(
        crate::transforms::remap::test_support::compile_count(upstream),
        1
    );
}

type Outputs = BTreeMap<String, BoxStream<'static, SourceSenderItem>>;

/// One remap per `(name, source)` pair, all fed by the source `in`, each with its own sink.
fn pipeline(
    remaps: &[(&str, String)],
    table: Option<&Path>,
) -> (ConfigBuilder, SourceSender, Outputs) {
    let (tx, source) = basic_source();
    let mut builder = ConfigBuilder::default();
    builder.add_source("in", source);
    let mut outputs = Outputs::new();
    for (name, program) in remaps {
        builder.add_transform(*name, &["in"], remap(program));
        let (rx, sink) = basic_sink(10);
        builder.add_sink(format!("out_{name}"), &[*name], sink);
        outputs.insert((*name).to_string(), rx.boxed());
    }
    if let Some(path) = table {
        let table: EnrichmentTables = toml::from_str(&format!(
            "type = 'file'\n[file]\npath = '{}'\n[file.encoding]\ntype = 'csv'\n",
            path.display()
        ))
        .unwrap();
        builder.add_enrichment_table("trees", &[], table);
    }
    (builder, tx, outputs)
}

async fn start(config: Config, threads: usize) -> RunningTopology {
    trace_init();
    let diff = ConfigDiff::initial(&config);
    let pieces = TopologyPiecesBuilder::new(&config, &diff)
        .with_compile_threads(threads)
        .with_extra_context(ExtraContext::default())
        .build()
        .await
        .unwrap();
    RunningTopology::start_validated(config, diff, pieces)
        .await
        .unwrap()
        .0
}

fn event(id: &str) -> Event {
    let mut log = LogEvent::default();
    log.insert(vrl::event_path!("id"), id);
    Event::Log(log)
}

/// Sends one event through the pipeline and returns what every sink received, as JSON.
async fn run_event(
    tx: &mut SourceSender,
    outputs: &mut Outputs,
    id: &str,
) -> BTreeMap<String, serde_json::Value> {
    tx.send_event(event(id)).await.unwrap();
    let mut received = BTreeMap::new();
    for (name, rx) in outputs.iter_mut() {
        let item = tokio::time::timeout(Duration::from_secs(10), rx.next())
            .await
            .unwrap_or_else(|_| panic!("no event reached the sink of {name}"))
            .unwrap();
        let event = item.events.into_events().next().unwrap();
        received.insert(name.clone(), serde_json::to_value(event.as_log()).unwrap());
    }
    received
}

fn programs(count: usize, body: &str) -> Vec<(String, String)> {
    (0..count)
        .map(|n| (format!("r{n}"), format!(".n = {n}\n{body}")))
        .collect()
}

fn borrowed(programs: &[(String, String)]) -> Vec<(&str, String)> {
    programs
        .iter()
        .map(|(name, source)| (name.as_str(), source.clone()))
        .collect()
}

fn write_table(dir: &Path, name: &str, tree: &str) -> std::path::PathBuf {
    let path = dir.join(name);
    std::fs::write(&path, format!("id,tree\n1,{tree}\n")).unwrap();
    path
}

#[tokio::test]
async fn parallel_and_sequential_builds_emit_the_same_events() {
    let programs = programs(10, ".twice = .n * 2\n.id = to_string!(.id) + \"-seen\"");
    let mut results = Vec::new();
    for threads in [1, 4] {
        let (builder, mut tx, mut outputs) = pipeline(&borrowed(&programs), None);
        let topology = start(builder.build().unwrap(), threads).await;
        results.push(run_event(&mut tx, &mut outputs, "7").await);
        topology.stop().await;
    }
    assert_eq!(results[0], results[1]);
    assert_eq!(results[0]["r9"]["twice"], 18);
    assert_eq!(results[0]["r9"]["id"], "7-seen");
}

#[tokio::test]
async fn enrichment_table_is_shared_by_parallel_remaps_and_reloaded() {
    let dir = tempfile::tempdir().unwrap();
    let first = write_table(dir.path(), "first.csv", "oak");
    let programs = programs(
        8,
        ". |= get_enrichment_table_record!(\"trees\", {\"id\": .id})",
    );

    let (builder, mut tx, mut outputs) = pipeline(&borrowed(&programs), Some(&first));
    let mut topology = start(builder.build().unwrap(), 4).await;
    for (name, event) in run_event(&mut tx, &mut outputs, "1").await {
        assert_eq!(event["tree"], "oak", "{name}");
    }

    // The table file changes and the remaps are rebuilt (new text) in the same reload.
    let second = write_table(dir.path(), "second.csv", "ash");
    let reloaded = programs
        .iter()
        .map(|(name, source)| (name.clone(), format!("{source}\n.reloaded = true")))
        .collect::<Vec<_>>();
    let (builder, _tx, _outputs) = pipeline(&borrowed(&reloaded), Some(&second));
    topology
        .reload_config_and_respawn(builder.build().unwrap(), ExtraContext::default())
        .await
        .unwrap();
    for (name, event) in run_event(&mut tx, &mut outputs, "1").await {
        assert_eq!(event["tree"], "ash", "{name}");
        assert_eq!(event["reloaded"], true, "{name}");
    }
    topology.stop().await;
}

#[tokio::test]
async fn get_vector_metric_reads_the_live_storage_after_cache_reuse() {
    let metric = |value| {
        Metric::new(
            "parallel_compile_test_metric",
            MetricKind::Absolute,
            MetricValue::Gauge { value },
        )
    };
    METRICS_STORAGE
        .cache
        .store(std::sync::Arc::new(vec![metric(1.0)]));
    let programs = programs(
        6,
        ".m = get_vector_metric(\"parallel_compile_test_metric\").value",
    );

    let (builder, mut tx, mut outputs) = pipeline(&borrowed(&programs), None);
    let topology = start(builder.build().unwrap(), 4).await;
    for (name, event) in run_event(&mut tx, &mut outputs, "1").await {
        assert_eq!(event["m"], 1.0, "{name}");
    }
    // The compiled programs must hold the global storage, not a private copy.
    METRICS_STORAGE
        .cache
        .store(std::sync::Arc::new(vec![metric(2.0)]));
    for (name, event) in run_event(&mut tx, &mut outputs, "1").await {
        assert_eq!(event["m"], 2.0, "{name}");
    }
    topology.stop().await;
}

#[tokio::test]
async fn reload_with_parallel_precompile_succeeds_and_rolls_back() {
    let old = programs(6, ".version = \"old\"");
    let (builder, mut tx, mut outputs) = pipeline(&borrowed(&old), None);
    let mut topology = start(builder.build().unwrap(), 4).await;
    for (name, event) in run_event(&mut tx, &mut outputs, "1").await {
        assert_eq!(event["version"], "old", "{name}");
    }

    let new = programs(6, ".version = \"new\"");
    let (builder, _tx, _outputs) = pipeline(&borrowed(&new), None);
    topology
        .reload_config_and_respawn(builder.build().unwrap(), ExtraContext::default())
        .await
        .unwrap();
    for (name, event) in run_event(&mut tx, &mut outputs, "1").await {
        assert_eq!(event["version"], "new", "{name}");
    }

    // One of the changed programs does not compile: the reload fails and `new` keeps running.
    let mut broken = programs(6, ".version = \"broken\"");
    broken[4].1 = ".version = +".to_string();
    let (builder, _tx, _outputs) = pipeline(&borrowed(&broken), None);
    let result = topology
        .reload_config_and_respawn(builder.build().unwrap(), ExtraContext::default())
        .await;
    assert!(result.is_err(), "reload with a broken program must fail");
    for (name, event) in run_event(&mut tx, &mut outputs, "1").await {
        assert_eq!(event["version"], "new", "{name}");
    }
    topology.stop().await;
}
