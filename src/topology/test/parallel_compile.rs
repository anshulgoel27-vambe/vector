//! The parallel pre-pass of the transform build must not change what gets built or reported.

use std::collections::BTreeSet;

use vector_lib::extra_context::ExtraContext;

use crate::{
    config::{Config, ConfigBuilder, ConfigDiff},
    test_util::mock::{basic_sink, basic_source},
    topology::builder::{TopologyPieces, TopologyPiecesBuilder},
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
        program.push_str(&format!(" else if .x == \"v{i}\" {{ .y = {i} }}"));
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
