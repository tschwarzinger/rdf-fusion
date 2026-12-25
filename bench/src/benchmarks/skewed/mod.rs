//! A benchmark with skewed and correlated data.
//!
//! The benchmark models a small social network. The data is generated deterministically. It has
//! properties that are typical for real RDF graphs but are missing in the BSBM dataset:
//! - The number of followers, posts per tag, and inhabitants per city follow a Zipf distribution.
//! - Classes determine the predicates of a subject. For example, only posts have a creator.
//! - Some classes (e.g., moderators) are tiny, while others contain most of the subjects.
//! - Predicates are correlated. For example, only verified persons have a badge.
//!
//! The queries join the skewed columns such that the size of the scans is misleading for ordering
//! the joins.

use crate::benchmarks::{Benchmark, BenchmarkName};
use crate::environment::BenchmarkContext;
use crate::operation::{SparqlOperation, execute_operations};
use crate::report::BenchmarkReport;
use crate::requirement::BenchRequirement;
use async_trait::async_trait;
use rdf_fusion::store::Store;
use std::fmt::Write;
use std::path::{Path, PathBuf};

/// The queries of the benchmark as `(name, text)` pairs.
const QUERIES: [(&str, &str); 12] = [
    ("StarRareClass", include_str!("queries/star_rare_class.rq")),
    ("StarDisjoint", include_str!("queries/star_disjoint.rq")),
    ("StarLarge", include_str!("queries/star_large.rq")),
    ("ChainHub", include_str!("queries/chain_hub.rq")),
    ("ChainRareEnd", include_str!("queries/chain_rare_end.rq")),
    ("FrequentObject", include_str!("queries/frequent_object.rq")),
    ("RareObject", include_str!("queries/rare_object.rq")),
    ("ObjectObject", include_str!("queries/object_object.rq")),
    ("Snowflake", include_str!("queries/snowflake.rq")),
    ("Triangle", include_str!("queries/triangle.rq")),
    ("RangeFilter", include_str!("queries/range_filter.rq")),
    ("LargeBgp", include_str!("queries/large_bgp.rq")),
];

const PERSONS: u64 = 20_000;
const POSTS: u64 = 60_000;
const FOLLOWS: u64 = 120_000;
const LIKES: u64 = 120_000;
const TAGS: u64 = 500;
const CITIES: u64 = 200;

/// The skewed benchmark (see the [module documentation](self)).
#[derive(Clone)]
pub struct SkewedBenchmark {
    /// A path to the N-Triples file. It is generated if it does not exist.
    dataset: PathBuf,
}

impl SkewedBenchmark {
    /// Creates a new [`SkewedBenchmark`].
    pub fn new(context: &BenchmarkContext) -> Self {
        Self {
            dataset: context.data_dir().join("skewed.nt"),
        }
    }

    /// Returns the queries of the benchmark as `(name, text)` pairs.
    pub fn queries() -> impl Iterator<Item = (&'static str, &'static str)> {
        QUERIES.into_iter()
    }
}

#[async_trait]
impl Benchmark for SkewedBenchmark {
    fn name(&self) -> BenchmarkName {
        BenchmarkName::Skewed
    }

    fn requirements(&self, _bench_files_path: &Path) -> Vec<BenchRequirement> {
        vec![]
    }

    async fn prepare_store(
        &self,
        ctx: &BenchmarkContext<'_>,
        print_info: bool,
    ) -> anyhow::Result<Store> {
        if !self.dataset.exists() {
            tokio::fs::create_dir_all(ctx.data_dir()).await?;
            tokio::fs::write(&self.dataset, generate_ntriples()?).await?;
        }
        ctx.prepare_store_from_ntriples(&self.dataset, print_info)
            .await
    }

    async fn execute(
        &self,
        ctx: &BenchmarkContext<'_>,
    ) -> anyhow::Result<Box<dyn BenchmarkReport>> {
        let store = self.prepare_store(ctx, true).await?;
        let operations = Self::queries()
            .map(|(name, text)| SparqlOperation::new(name, text))
            .collect();
        let report = execute_operations(ctx, operations, &store).await?;
        Ok(Box::new(report))
    }
}

/// A small deterministic random number generator (SplitMix64).
struct Random(u64);

impl Random {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// Returns a uniformly distributed number below `n`.
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }

    /// Returns a number below `n`. The probability of `k` is roughly proportional to `1 / (k + 1)`.
    fn zipf(&mut self, n: u64) -> u64 {
        let uniform = (self.next() >> 11) as f64 / (1_u64 << 53) as f64;
        let value = ((n + 1) as f64).powf(uniform) - 1.0;
        (value as u64).min(n - 1)
    }
}

/// Writes N-Triples in the namespace of the benchmark.
struct Triples(String);

impl Triples {
    fn iri(&mut self, s: &str, p: &str, o: &str) -> std::fmt::Result {
        const NS: &str = "http://example.com/skewed/";
        writeln!(self.0, "<{NS}{s}> <{NS}{p}> <{NS}{o}> .")
    }

    fn class(&mut self, s: &str, class: &str) -> std::fmt::Result {
        const NS: &str = "http://example.com/skewed/";
        const RDF_TYPE: &str = "http://www.w3.org/1999/02/22-rdf-syntax-ns#type";
        writeln!(self.0, "<{NS}{s}> <{RDF_TYPE}> <{NS}{class}> .")
    }

    fn integer(&mut self, s: &str, p: &str, o: u64) -> std::fmt::Result {
        const NS: &str = "http://example.com/skewed/";
        const INTEGER: &str = "http://www.w3.org/2001/XMLSchema#integer";
        writeln!(self.0, "<{NS}{s}> <{NS}{p}> \"{o}\"^^<{INTEGER}> .")
    }

    fn string(&mut self, s: &str, p: &str, o: &str) -> std::fmt::Result {
        const NS: &str = "http://example.com/skewed/";
        writeln!(self.0, "<{NS}{s}> <{NS}{p}> \"{o}\" .")
    }
}

/// Generates the dataset (about 860,000 triples).
fn generate_ntriples() -> Result<String, std::fmt::Error> {
    let mut random = Random(42);
    let mut out = Triples(String::new());

    for tag in 0..TAGS {
        let s = format!("tag{tag}");
        out.class(&s, "Tag")?;
        out.string(&s, "label", &format!("Tag {tag}"))?;
        out.iri(&s, "broader", &format!("topic{}", tag % 20))?;
    }
    for city in 0..CITIES {
        let s = format!("city{city}");
        out.class(&s, "City")?;
        out.string(&s, "label", &format!("City {city}"))?;
        out.iri(&s, "country", &format!("country{}", city % 15))?;
    }
    for person in 0..PERSONS {
        let s = format!("person{person}");
        out.class(&s, "Person")?;
        out.string(&s, "label", &format!("Person {person}"))?;
        out.integer(&s, "age", 16 + random.below(70))?;
        out.iri(&s, "livesIn", &format!("city{}", random.zipf(CITIES)))?;
        for _ in 0..1 + random.below(4) {
            out.iri(&s, "interestedIn", &format!("tag{}", random.zipf(TAGS)))?;
        }
        // Moderators are not among the most followed persons.
        if person % 1_000 == 777 {
            out.class(&s, "Moderator")?;
            out.iri(&s, "moderates", &format!("tag{}", random.below(TAGS)))?;
        }
        if person < 200 {
            out.class(&s, "VerifiedPerson")?;
            out.string(&s, "badge", if person < 10 { "gold" } else { "blue" })?;
        }
    }
    for _ in 0..FOLLOWS {
        let follower = random.below(PERSONS);
        let followed = random.zipf(PERSONS);
        out.iri(
            &format!("person{follower}"),
            "follows",
            &format!("person{followed}"),
        )?;
    }
    for post in 0..POSTS {
        let s = format!("post{post}");
        out.class(&s, "Post")?;
        out.string(&s, "title", &format!("Post {post}"))?;
        out.iri(&s, "creator", &format!("person{}", random.zipf(PERSONS)))?;
        out.integer(&s, "views", random.zipf(1_000_000))?;
        let language = match random.below(1_000) {
            0 => "la",
            1..=100 => "de",
            _ => "en",
        };
        out.string(&s, "language", language)?;
        out.iri(&s, "hasTag", &format!("tag{}", random.zipf(TAGS)))?;
        if random.below(500) == 0 {
            out.iri(
                &s,
                "reportedBy",
                &format!("person{}", random.below(PERSONS)),
            )?;
        }
    }
    for _ in 0..LIKES {
        let person = random.below(PERSONS);
        let post = random.zipf(POSTS);
        out.iri(&format!("person{person}"), "likes", &format!("post{post}"))?;
    }
    Ok(out.0)
}
