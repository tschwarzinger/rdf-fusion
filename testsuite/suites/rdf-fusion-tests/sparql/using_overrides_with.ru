PREFIX : <http://example.org/>

# USING overrides the effect of WITH on the dataset
WITH :g1
INSERT { ?s :using ?o }
USING :g2
WHERE { ?s ?p ?o } ;

# There is no graph for the default graph of the dataset
WITH :g1
INSERT { ?s :default ?o . ?a :named ?b }
USING NAMED :g2
WHERE { { ?s ?p ?o } UNION { GRAPH :g2 { ?a ?p ?b } } }
