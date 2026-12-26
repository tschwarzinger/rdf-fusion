// Relative to the page, so it also works behind a reverse proxy with another prefix.
const endpoint = new URL("../../repositories/default/query", location.href).href;

// The tokens of the grammar that are not keywords.
const terminals =
  /^(VAR\d|IRI_REF|PNAME_.*|STRING_LITERAL.*|(INTEGER|DECIMAL|DOUBLE).*|BLANK_NODE_LABEL|ANON|NIL|LANGTAG)$/;

// The keywords that the grammar allows at the cursor and that start with the typed text.
function keywords(yasqe) {
  const { string, state } = yasqe.getCompleteToken();
  if (!/^[a-z]\w*$/i.test(string)) return [];
  const text = string.toUpperCase();
  return (state.possibleCurrent ?? [])
    .filter((token) => /^[A-Z]/.test(token) && !terminals.test(token))
    .filter((token) => token.startsWith(text) && token !== text)
    .sort();
}

Yasgui.Yasqe.registerAutocompleter({
  name: "keywords",
  autoShow: true,
  bulk: false,
  persistenceId: null,
  isValidCompletionPosition: (yasqe) => keywords(yasqe).length > 0,
  get: keywords,
});
// All other completions are disabled. By default, YASGUI sends the typed text to Linked Open
// Vocabularies.
Yasgui.Yasqe.defaults.autocompleters = ["keywords"];

window.yasgui = new Yasgui(document.getElementById("yasgui"), {
  requestConfig: { endpoint },
  copyEndpointOnNewTab: false,
  endpointCatalogueOptions: { getData: () => [{ endpoint }] },
});
