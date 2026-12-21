pub mod rs {
    use rdf_fusion::common::NamedNodeRef;

    pub const RESULT_SET: NamedNodeRef<'_> = NamedNodeRef::new_unchecked(
        "http://www.w3.org/2001/sw/DataAccess/tests/result-set#ResultSet",
    );
    pub const RESULT_VARIABLE: NamedNodeRef<'_> = NamedNodeRef::new_unchecked(
        "http://www.w3.org/2001/sw/DataAccess/tests/result-set#resultVariable",
    );
    pub const SOLUTION: NamedNodeRef<'_> = NamedNodeRef::new_unchecked(
        "http://www.w3.org/2001/sw/DataAccess/tests/result-set#solution",
    );
    pub const BINDING: NamedNodeRef<'_> = NamedNodeRef::new_unchecked(
        "http://www.w3.org/2001/sw/DataAccess/tests/result-set#binding",
    );
    pub const VALUE: NamedNodeRef<'_> = NamedNodeRef::new_unchecked(
        "http://www.w3.org/2001/sw/DataAccess/tests/result-set#value",
    );
    pub const VARIABLE: NamedNodeRef<'_> = NamedNodeRef::new_unchecked(
        "http://www.w3.org/2001/sw/DataAccess/tests/result-set#variable",
    );
    pub const INDEX: NamedNodeRef<'_> = NamedNodeRef::new_unchecked(
        "http://www.w3.org/2001/sw/DataAccess/tests/result-set#index",
    );
    pub const BOOLEAN: NamedNodeRef<'_> = NamedNodeRef::new_unchecked(
        "http://www.w3.org/2001/sw/DataAccess/tests/result-set#boolean",
    );
}

pub mod mf {
    use rdf_fusion::common::NamedNodeRef;

    pub const INCLUDE: NamedNodeRef<'_> = NamedNodeRef::new_unchecked(
        "http://www.w3.org/2001/sw/DataAccess/tests/test-manifest#include",
    );
    pub const ENTRIES: NamedNodeRef<'_> = NamedNodeRef::new_unchecked(
        "http://www.w3.org/2001/sw/DataAccess/tests/test-manifest#entries",
    );
    pub const MANIFEST: NamedNodeRef<'_> = NamedNodeRef::new_unchecked(
        "http://www.w3.org/2001/sw/DataAccess/tests/test-manifest#Manifest",
    );
    pub const NAME: NamedNodeRef<'_> = NamedNodeRef::new_unchecked(
        "http://www.w3.org/2001/sw/DataAccess/tests/test-manifest#name",
    );
    pub const ACTION: NamedNodeRef<'_> = NamedNodeRef::new_unchecked(
        "http://www.w3.org/2001/sw/DataAccess/tests/test-manifest#action",
    );
    pub const ASSUMED_TEST_BASE: NamedNodeRef<'_> = NamedNodeRef::new_unchecked(
        "http://www.w3.org/2001/sw/DataAccess/tests/test-manifest#assumedTestBase",
    );
    pub const RESULT: NamedNodeRef<'_> = NamedNodeRef::new_unchecked(
        "http://www.w3.org/2001/sw/DataAccess/tests/test-manifest#result",
    );
    pub const EXPECTED_STATUS: NamedNodeRef<'_> = NamedNodeRef::new_unchecked(
        "http://www.w3.org/2001/sw/DataAccess/tests/test-manifest#expectedStatus",
    );
    pub const EXPECTED_BOOLEAN: NamedNodeRef<'_> = NamedNodeRef::new_unchecked(
        "http://www.w3.org/2001/sw/DataAccess/tests/test-manifest#expectedBoolean",
    );
    pub const EXPECTED_FORMAT: NamedNodeRef<'_> = NamedNodeRef::new_unchecked(
        "http://www.w3.org/2001/sw/DataAccess/tests/test-manifest#expectedFormat",
    );
}

/// The HTTP vocabulary used by the protocol tests (<https://www.w3.org/TR/HTTP-in-RDF10/>).
pub mod ht {
    use rdf_fusion::common::NamedNodeRef;

    pub const REQUESTS: NamedNodeRef<'_> =
        NamedNodeRef::new_unchecked("http://www.w3.org/2011/http#requests");
    pub const ABSOLUTE_PATH: NamedNodeRef<'_> =
        NamedNodeRef::new_unchecked("http://www.w3.org/2011/http#absolutePath");
    pub const METHOD_NAME: NamedNodeRef<'_> =
        NamedNodeRef::new_unchecked("http://www.w3.org/2011/http#methodName");
    pub const HEADERS: NamedNodeRef<'_> =
        NamedNodeRef::new_unchecked("http://www.w3.org/2011/http#headers");
    pub const FIELD_NAME: NamedNodeRef<'_> =
        NamedNodeRef::new_unchecked("http://www.w3.org/2011/http#fieldName");
    pub const FIELD_VALUE: NamedNodeRef<'_> =
        NamedNodeRef::new_unchecked("http://www.w3.org/2011/http#fieldValue");
    pub const BODY: NamedNodeRef<'_> =
        NamedNodeRef::new_unchecked("http://www.w3.org/2011/http#body");
    pub const RESP: NamedNodeRef<'_> =
        NamedNodeRef::new_unchecked("http://www.w3.org/2011/http#resp");
}

/// The content vocabulary used by the protocol tests (<https://www.w3.org/TR/Content-in-RDF10/>).
pub mod cnt {
    use rdf_fusion::common::NamedNodeRef;

    pub const CHARS: NamedNodeRef<'_> =
        NamedNodeRef::new_unchecked("http://www.w3.org/2011/content#chars");
    pub const CHARACTER_ENCODING: NamedNodeRef<'_> =
        NamedNodeRef::new_unchecked("http://www.w3.org/2011/content#characterEncoding");
}

pub mod rdft {
    use rdf_fusion::common::NamedNodeRef;

    pub const APPROVAL: NamedNodeRef<'_> =
        NamedNodeRef::new_unchecked("http://www.w3.org/ns/rdftest#approval");
    pub const REJECTED: NamedNodeRef<'_> =
        NamedNodeRef::new_unchecked("http://www.w3.org/ns/rdftest#Rejected");
}

pub mod qt {
    use rdf_fusion::common::NamedNodeRef;

    pub const QUERY: NamedNodeRef<'_> = NamedNodeRef::new_unchecked(
        "http://www.w3.org/2001/sw/DataAccess/tests/test-query#query",
    );
    pub const DATA: NamedNodeRef<'_> = NamedNodeRef::new_unchecked(
        "http://www.w3.org/2001/sw/DataAccess/tests/test-query#data",
    );
    pub const GRAPH_DATA: NamedNodeRef<'_> = NamedNodeRef::new_unchecked(
        "http://www.w3.org/2001/sw/DataAccess/tests/test-query#graphData",
    );
    pub const SERVICE_DATA: NamedNodeRef<'_> = NamedNodeRef::new_unchecked(
        "http://www.w3.org/2001/sw/DataAccess/tests/test-query#serviceData",
    );
    pub const ENDPOINT: NamedNodeRef<'_> = NamedNodeRef::new_unchecked(
        "http://www.w3.org/2001/sw/DataAccess/tests/test-query#endpoint",
    );
}

pub mod ut {
    use rdf_fusion::common::NamedNodeRef;

    pub const DATA: NamedNodeRef<'_> = NamedNodeRef::new_unchecked(
        "http://www.w3.org/2009/sparql/tests/test-update#data",
    );
    pub const GRAPH_DATA: NamedNodeRef<'_> = NamedNodeRef::new_unchecked(
        "http://www.w3.org/2009/sparql/tests/test-update#graphData",
    );
    pub const GRAPH: NamedNodeRef<'_> = NamedNodeRef::new_unchecked(
        "http://www.w3.org/2009/sparql/tests/test-update#graph",
    );
    pub const REQUEST: NamedNodeRef<'_> = NamedNodeRef::new_unchecked(
        "http://www.w3.org/2009/sparql/tests/test-update#request",
    );
}
