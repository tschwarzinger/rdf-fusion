// Relative to the page, so it also works behind a reverse proxy with another prefix.
const endpoint = new URL("../../repositories/default/query", location.href).href;

// The tokens of the grammar that are not keywords.
const terminals =
  /^(VAR\d|IRI_REF|PNAME_.*|STRING_LITERAL.*|(INTEGER|DECIMAL|DOUBLE).*|BLANK_NODE_LABEL|ANON|NIL|LANGTAG)$/;

// The word before the cursor. The editor splits a word like `STRS` into the keyword `STR` and `S`, so
// its own token is not sufficient.
function currentWord(yasqe) {
  const { line, ch } = yasqe.getDoc().getCursor();
  const text = yasqe.getDoc().getLine(line);
  // Not a part of a variable, IRI, prefixed name, string, or language tag.
  const word = /(?<![\w?$<:"'@#/.-])[a-z]\w*$/i.exec(text.slice(0, ch))?.[0];
  if (!word || /^[\w:]/.test(text.slice(ch))) return undefined;
  const start = ch - word.length;
  // The editor does not recognize strings that are not closed yet.
  const before = text
    .slice(0, start)
    .replace(/"(?:[^"\\]|\\.)*"|'(?:[^'\\]|\\.)*'|<[^<>\s]*>/g, "");
  if (/["'#]/.test(before)) return undefined;
  return { line, start, text: word.toUpperCase() };
}

// The keywords that the grammar allows at the cursor and that start with the typed text.
function keywords(yasqe) {
  const word = currentWord(yasqe);
  if (!word) return [];
  const token = yasqe.getTokenAt({ line: word.line, ch: word.start + 1 });
  // Otherwise, the word is a part of a comment or string.
  if (token.start !== word.start) return [];
  return (token.state.possibleCurrent ?? [])
    .filter((name) => /^[A-Z]/.test(name) && !terminals.test(name))
    .filter((name) => name.startsWith(word.text) && name !== word.text)
    .sort();
}

Yasgui.Yasqe.registerAutocompleter({
  name: "keywords",
  autoShow: true,
  bulk: false,
  persistenceId: null,
  isValidCompletionPosition: (yasqe) => keywords(yasqe).length > 0,
  get: keywords,
  // Replaces the entire word.
  preProcessToken: (yasqe, token) => ({
    ...token,
    from: { ch: currentWord(yasqe)?.start ?? token.start },
  }),
});
// All other completions are disabled. By default, YASGUI sends the typed text to Linked Open
// Vocabularies.
Yasgui.Yasqe.defaults.autocompleters = ["keywords"];

window.yasgui = new Yasgui(document.getElementById("yasgui"), {
  requestConfig: { endpoint },
  copyEndpointOnNewTab: false,
  endpointCatalogueOptions: { getData: () => [{ endpoint }] },
});
