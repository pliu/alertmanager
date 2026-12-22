const reserved = new Set([
  "as", "break", "const", "continue", "else", "false", "for", "function",
  "if", "import", "in", "let", "loop", "namespace", "null", "package",
  "return", "true", "var", "void", "while",
]);

export function labelCondition(name, value) {
  const access = /^[A-Za-z_][A-Za-z0-9_]*$/.test(name) && !reserved.has(name)
    ? `labels.${name}`
    : `labels[${JSON.stringify(name)}]`;
  return `${access} == ${JSON.stringify(value)}`;
}

export function joinConditions(filter, condition) {
  if (!filter.trim()) return condition;
  // A line break keeps a trailing CEL comment from swallowing the new condition.
  const source = /\/\/[^\r\n]*$/.test(filter) ? `${filter}\n` : filter;
  const existing = filter.includes("||") || filter.includes("?") ? `(${source})` : source;
  return `${existing} && ${condition}`;
}

export function selectorForLabels(labels) {
  return Object.entries(labels)
    .map(([name, value]) => labelCondition(name, value))
    .join(" && ");
}

export function selectorForGroup({ labels, groupBy }) {
  // An empty grouping or a legacy response has no safe group shortcut.
  if (!groupBy?.length) return "";
  if (groupBy[0] === "...") {
    return joinConditions(selectorForLabels(labels), `labels.size() == ${Object.keys(labels).length}`);
  }
  return groupBy.map(name => labelCondition(name, Object.hasOwn(labels, name) ? labels[name] : "")).join(" && ");
}
