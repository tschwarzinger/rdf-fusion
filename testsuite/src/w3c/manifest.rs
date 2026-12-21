use crate::vocab::*;
use crate::w3c::files::{W3CTestRuntime, guess_rdf_format};
use anyhow::{Context, Result, bail};
use rdf_fusion::common::vocab::{rdf, rdfs};
use rdf_fusion::common::{
    Graph, NamedNode, NamedNodeRef, NamedOrBlankNodeRef, Term, TermRef, TripleRef,
};
use std::collections::VecDeque;
use std::fmt;

#[derive(Clone)]
pub struct Test {
    pub id: NamedNode,
    pub kind: NamedNode,
    pub name: Option<String>,
    pub comment: Option<String>,
    pub action: Option<String>,
    pub query: Option<String>,
    pub update: Option<String>,
    pub data: Option<String>,
    pub graph_data: Vec<(NamedNode, String)>,
    pub service_data: Vec<(String, String)>,
    pub result: Option<String>,
    pub result_graph_data: Vec<(NamedNode, String)>,
    /// The HTTP requests of a protocol test, which must be sent in order.
    pub protocol_requests: Vec<ProtocolRequest>,
}

/// An HTTP request of a protocol test and the expectations on its response.
#[derive(Clone, Debug)]
pub struct ProtocolRequest {
    pub method: String,
    /// The path and the query string of the request, always starting with `/sparql/`.
    pub absolute_path: String,
    pub headers: Vec<(String, String)>,
    pub body: Option<ProtocolRequestBody>,
    /// The accepted status code classes (e.g., `hts:StatusCode2xx`).
    pub expected_status: Vec<NamedNode>,
    /// One of `boolean`, `tabular`, or `RDF`.
    pub expected_format: Option<String>,
    pub expected_boolean: Option<bool>,
}

/// The body of a [`ProtocolRequest`].
#[derive(Clone, Debug)]
pub struct ProtocolRequestBody {
    pub chars: String,
    pub character_encoding: String,
}

impl fmt::Display for Test {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.kind)?;
        if let Some(name) = &self.name {
            write!(f, " named \"{name}\"")?;
        }
        if let Some(comment) = &self.comment {
            write!(f, " with comment \"{comment}\"")?;
        }
        if let Some(action) = &self.action {
            write!(f, " on file \"{action}\"")?;
        }
        if let Some(query) = &self.query {
            write!(f, " on query {query}")?;
        }
        if let Some(data) = &self.data {
            write!(f, " with data {data}")?;
        }
        for (_, data) in &self.graph_data {
            write!(f, " and graph data {data}")?;
        }
        if let Some(result) = &self.result {
            write!(f, " and expected result {result}")?;
        }
        Ok(())
    }
}

pub struct TestManifests {
    graph: Graph,
    tests_to_do: VecDeque<Term>,
    manifests_to_do: VecDeque<String>,
}

impl TestManifests {
    pub fn new<S: ToString>(manifest_urls: impl IntoIterator<Item = S>) -> Self {
        Self {
            graph: Graph::new(),
            tests_to_do: VecDeque::new(),
            manifests_to_do: manifest_urls
                .into_iter()
                .map(|url| url.to_string())
                .collect(),
        }
    }

    pub async fn next(&mut self, runtime: &W3CTestRuntime) -> Option<Result<Test>> {
        loop {
            if let Some(next) = self.next_test().transpose() {
                return Some(next);
            }
            match self.load_next_manifest(runtime).await {
                Ok(Some(())) => (),
                Ok(None) => return None,
                Err(e) => return Some(Err(e)),
            }
        }
    }

    fn next_test(&mut self) -> Result<Option<Test>> {
        loop {
            let Some(test_node) = self.tests_to_do.pop_front() else {
                return Ok(None);
            };
            let Term::NamedNode(test_node) = test_node else {
                bail!("Invalid test identifier. Got {test_node}");
            };

            if self.graph.contains(TripleRef::new(
                &test_node,
                rdft::APPROVAL,
                rdft::REJECTED,
            )) {
                continue; // We do not run rejected tests
            }
            let name = if let Some(TermRef::Literal(c)) = self
                .graph
                .object_for_subject_predicate(&test_node, mf::NAME)
            {
                Some(c.value().to_owned())
            } else {
                None
            };
            let kind = if let Some(TermRef::NamedNode(c)) = self
                .graph
                .object_for_subject_predicate(&test_node, rdf::TYPE)
            {
                c.into_owned()
            } else {
                bail!(
                    "The test {test_node} named {} has no rdf:type",
                    name.as_deref().unwrap_or("")
                );
            };
            let comment = if let Some(TermRef::Literal(c)) = self
                .graph
                .object_for_subject_predicate(&test_node, rdfs::COMMENT)
            {
                Some(c.value().to_owned())
            } else {
                None
            };
            let (action, query, update, data, mut graph_data, service_data) = match self
                .graph
                .object_for_subject_predicate(&test_node, mf::ACTION)
            {
                Some(TermRef::NamedNode(n)) => (
                    Some(n.as_str().to_owned()),
                    None,
                    None,
                    None,
                    vec![],
                    vec![],
                ),
                Some(TermRef::BlankNode(n)) => {
                    let query =
                        match self.graph.object_for_subject_predicate(n, qt::QUERY) {
                            Some(TermRef::NamedNode(q)) => Some(q.as_str().to_owned()),
                            _ => None,
                        };
                    let update =
                        match self.graph.object_for_subject_predicate(n, ut::REQUEST) {
                            Some(TermRef::NamedNode(q)) => Some(q.as_str().to_owned()),
                            _ => None,
                        };
                    let data = match self
                        .graph
                        .object_for_subject_predicate(n, qt::DATA)
                        .or_else(|| self.graph.object_for_subject_predicate(n, ut::DATA))
                    {
                        Some(TermRef::NamedNode(q)) => Some(q.as_str().to_owned()),
                        _ => None,
                    };
                    let graph_data =
                        self.graph_data(n.into(), &[qt::GRAPH_DATA, ut::GRAPH_DATA])?;
                    let service_data = self
                        .graph
                        .objects_for_subject_predicate(n, qt::SERVICE_DATA)
                        .filter_map(|g| match g {
                            TermRef::NamedNode(g) => Some(g.into()),
                            TermRef::BlankNode(g) => Some(g.into()),
                            TermRef::Literal(_) => None,
                        })
                        .filter_map(|g: NamedOrBlankNodeRef<'_>| {
                            if let (
                                Some(TermRef::NamedNode(endpoint)),
                                Some(TermRef::NamedNode(data)),
                            ) = (
                                self.graph.object_for_subject_predicate(g, qt::ENDPOINT),
                                self.graph.object_for_subject_predicate(g, qt::DATA),
                            ) {
                                Some((
                                    endpoint.as_str().to_owned(),
                                    data.as_str().to_owned(),
                                ))
                            } else {
                                None
                            }
                        })
                        .collect();
                    (None, query, update, data, graph_data, service_data)
                }
                Some(_) => bail!("invalid action"),
                None => {
                    bail!("action not found for test {test_node}");
                }
            };
            let (result, result_graph_data) = match self
                .graph
                .object_for_subject_predicate(&test_node, mf::RESULT)
            {
                Some(TermRef::NamedNode(n)) => (Some(n.as_str().to_owned()), Vec::new()),
                Some(TermRef::BlankNode(n)) => (
                    if let Some(TermRef::NamedNode(result)) =
                        self.graph.object_for_subject_predicate(n, ut::DATA)
                    {
                        Some(result.as_str().to_owned())
                    } else {
                        None
                    },
                    self.graph_data(n.into(), &[ut::GRAPH_DATA])?,
                ),
                Some(_) => bail!("invalid result"),
                None => (None, Vec::new()),
            };

            // Protocol tests describe their requests with the HTTP vocabulary. Their graph data is
            // attached to the test itself instead of to the action.
            let protocol_requests = match self
                .graph
                .object_for_subject_predicate(&test_node, mf::ACTION)
                .and_then(|action| match action {
                    TermRef::BlankNode(action) => self
                        .graph
                        .object_for_subject_predicate(action, ht::REQUESTS),
                    _ => None,
                }) {
                Some(TermRef::BlankNode(list)) => {
                    RdfListIterator::iter(&self.graph, list.into())
                        .map(|request| self.protocol_request(&request))
                        .collect::<Result<Vec<_>>>()?
                }
                Some(term) => bail!("Invalid list of requests. Got term {term}"),
                None => Vec::new(),
            };
            if !protocol_requests.is_empty() {
                graph_data
                    .extend(self.graph_data((&test_node).into(), &[ut::GRAPH_DATA])?);
            }

            return Ok(Some(Test {
                id: test_node,
                kind,
                name,
                comment,
                action,
                query,
                update,
                data,
                graph_data,
                service_data,
                result,
                result_graph_data,
                protocol_requests,
            }));
        }
    }

    /// Returns the graphs (name and file) that are attached to `node` with any of `predicates`.
    ///
    /// The name of a graph is its `rdfs:label`, if present, and its file otherwise.
    fn graph_data(
        &self,
        node: NamedOrBlankNodeRef<'_>,
        predicates: &[NamedNodeRef<'_>],
    ) -> Result<Vec<(NamedNode, String)>> {
        let mut result = Vec::new();
        for predicate in predicates {
            for g in self.graph.objects_for_subject_predicate(node, *predicate) {
                match g {
                    TermRef::NamedNode(q) => {
                        result.push((q.into_owned(), q.as_str().to_owned()));
                    }
                    TermRef::BlankNode(node) => {
                        let Some(TermRef::NamedNode(graph)) =
                            self.graph.object_for_subject_predicate(node, ut::GRAPH)
                        else {
                            continue;
                        };
                        let name = match self
                            .graph
                            .object_for_subject_predicate(node, rdfs::LABEL)
                        {
                            Some(TermRef::Literal(name)) => NamedNode::new(name.value())?,
                            _ => graph.into_owned(),
                        };
                        result.push((name, graph.as_str().to_owned()));
                    }
                    TermRef::Literal(_) => {}
                }
            }
        }
        Ok(result)
    }

    /// Parses an `ht:Request` of a protocol test.
    fn protocol_request(&self, request: &Term) -> Result<ProtocolRequest> {
        let request: NamedOrBlankNodeRef<'_> = match request {
            Term::NamedNode(n) => n.into(),
            Term::BlankNode(n) => n.into(),
            Term::Literal(_) => bail!("Invalid request. Got {request}"),
        };
        let node = |subject: NamedOrBlankNodeRef<'_>, predicate| match self
            .graph
            .object_for_subject_predicate(subject, predicate)
        {
            Some(TermRef::NamedNode(n)) => Some(NamedOrBlankNodeRef::from(n)),
            Some(TermRef::BlankNode(n)) => Some(NamedOrBlankNodeRef::from(n)),
            _ => None,
        };
        let string = |subject: NamedOrBlankNodeRef<'_>, predicate| match self
            .graph
            .object_for_subject_predicate(subject, predicate)
        {
            Some(TermRef::Literal(l)) => Some(l.value().to_owned()),
            _ => None,
        };

        let method =
            string(request, ht::METHOD_NAME).context("Request without method")?;
        let absolute_path =
            string(request, ht::ABSOLUTE_PATH).context("Request without path")?;

        let mut headers = Vec::new();
        if let Some(list) = node(request, ht::HEADERS) {
            for header in RdfListIterator::iter(&self.graph, list) {
                let header: NamedOrBlankNodeRef<'_> = match &header {
                    Term::NamedNode(n) => n.into(),
                    Term::BlankNode(n) => n.into(),
                    Term::Literal(_) => bail!("Invalid header. Got {header}"),
                };
                headers.push((
                    string(header, ht::FIELD_NAME).context("Header without name")?,
                    string(header, ht::FIELD_VALUE).context("Header without value")?,
                ));
            }
        }

        let body = node(request, ht::BODY)
            .map(|body| -> Result<_> {
                Ok(ProtocolRequestBody {
                    chars: string(body, cnt::CHARS).context("Body without content")?,
                    character_encoding: string(body, cnt::CHARACTER_ENCODING)
                        .unwrap_or_else(|| "UTF-8".to_owned()),
                })
            })
            .transpose()?;

        let response = node(request, ht::RESP).context("Request without response")?;
        let expected_status = self
            .graph
            .objects_for_subject_predicate(response, mf::EXPECTED_STATUS)
            .filter_map(|s| match s {
                TermRef::NamedNode(s) => Some(s.into_owned()),
                _ => None,
            })
            .collect();
        let expected_format = string(response, mf::EXPECTED_FORMAT);
        let expected_boolean = string(response, mf::EXPECTED_BOOLEAN)
            .map(|b| match b.as_str() {
                "true" | "1" => Ok(true),
                "false" | "0" => Ok(false),
                _ => bail!("Invalid boolean {b}"),
            })
            .transpose()?;

        Ok(ProtocolRequest {
            method,
            absolute_path,
            headers,
            body,
            expected_status,
            expected_format,
            expected_boolean,
        })
    }

    async fn load_next_manifest(
        &mut self,
        runtime: &W3CTestRuntime,
    ) -> Result<Option<()>> {
        let Some(url) = self.manifests_to_do.pop_front() else {
            return Ok(None);
        };
        self.graph.clear();
        runtime
            .load_to_graph(&url, &mut self.graph, guess_rdf_format(&url)?, None, false)
            .await?;

        let manifests = self
            .graph
            .subjects_for_predicate_object(rdf::TYPE, mf::MANIFEST)
            .collect::<Vec<_>>();
        if manifests.len() != 1 {
            bail!("The file should contain a single manifest");
        }
        let mut manifest = manifests[0];
        if let Some(base_iri) = self
            .graph
            .object_for_subject_predicate(manifest, mf::ASSUMED_TEST_BASE)
        {
            let Term::NamedNode(base_iri) = base_iri.into_owned() else {
                bail!("Invalid base IRI: {base_iri}");
            };
            self.graph.clear();
            runtime
                .load_to_graph(
                    &url,
                    &mut self.graph,
                    guess_rdf_format(&url)?,
                    Some(base_iri.as_str()),
                    false,
                )
                .await?;
            manifest = self
                .graph
                .subject_for_predicate_object(rdf::TYPE, mf::MANIFEST)
                .context("no manifest found")?;
        }

        match self
            .graph
            .object_for_subject_predicate(manifest, mf::INCLUDE)
        {
            Some(TermRef::BlankNode(list)) => {
                self.manifests_to_do.extend(
                    RdfListIterator::iter(&self.graph, list.into()).filter_map(
                        |m| match m {
                            Term::NamedNode(nm) => Some(nm.into_string()),
                            _ => None,
                        },
                    ),
                );
            }
            Some(_) => bail!("invalid tests list"),
            None => (),
        }

        // New tests
        match self
            .graph
            .object_for_subject_predicate(manifest, mf::ENTRIES)
        {
            Some(TermRef::BlankNode(list)) => {
                self.tests_to_do
                    .extend(RdfListIterator::iter(&self.graph, list.into()));
            }
            Some(term) => {
                bail!("Invalid tests list. Got term {term}");
            }
            None => (),
        }
        Ok(Some(()))
    }
}

struct RdfListIterator<'a> {
    graph: &'a Graph,
    current_node: Option<NamedOrBlankNodeRef<'a>>,
}

impl<'a> RdfListIterator<'a> {
    fn iter(graph: &'a Graph, root: NamedOrBlankNodeRef<'a>) -> RdfListIterator<'a> {
        RdfListIterator {
            graph,
            current_node: Some(root),
        }
    }
}

impl Iterator for RdfListIterator<'_> {
    type Item = Term;

    fn next(&mut self) -> Option<Self::Item> {
        match self.current_node {
            Some(current) => {
                let result = self
                    .graph
                    .object_for_subject_predicate(current, rdf::FIRST)
                    .map(TermRef::into_owned);
                self.current_node =
                    match self.graph.object_for_subject_predicate(current, rdf::REST) {
                        Some(TermRef::NamedNode(n)) if n == rdf::NIL => None,
                        Some(TermRef::NamedNode(n)) => Some(n.into()),
                        Some(TermRef::BlankNode(n)) => Some(n.into()),
                        _ => None,
                    };
                result
            }
            None => None,
        }
    }
}
