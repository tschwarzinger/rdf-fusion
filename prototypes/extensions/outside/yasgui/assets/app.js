// Relative to the page, so it also works behind a reverse proxy with another prefix.
const endpoint = new URL("../../repositories/default/query", location.href).href;

// By default, YASGUI sends the typed text to Linked Open Vocabularies. These completions use the
// classes and properties of the dataset instead.
for (const kind of ["class", "property"]) {
  Yasgui.Yasqe.forkAutocompleter(kind, {
    name: `local-${kind}`,
    persistenceId: null,
    bulk: false,
    get: async (_, token) => {
      const url = new URL(`complete/${kind}`, location.href);
      url.searchParams.set("text", token?.autocompletionString ?? token?.string ?? "");
      const response = await fetch(url);
      return response.ok ? response.json() : [];
    },
  });
}
Yasgui.Yasqe.defaults.autocompleters = [
  "prefixes",
  "variables",
  "local-class",
  "local-property",
];

window.yasgui = new Yasgui(document.getElementById("yasgui"), {
  requestConfig: { endpoint },
  copyEndpointOnNewTab: false,
  endpointCatalogueOptions: { getData: () => [{ endpoint }] },
});
