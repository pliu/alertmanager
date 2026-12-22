# Selector

## Responsibility

Compiles CEL source text into a checked selector and evaluates it against label sets. The only other code using `cel` is the private map adapter in `labels`. It knows nothing about routes, silences or HTTP.

The public selector and compilation cache live in `selector/mod.rs`. Both single and pair selectors use `compiler.rs` for parsing, validation and rewriting, and `environment.rs` for CEL functions, regex caching and execution budgets. `pair.rs` handles the source and target bindings and join optimizations.

## Interface

```rust
/// Over one alert. Variable: `labels`.
pub struct Selector { /* source, expression */ }
impl Selector {
    pub fn compile(source: &str) -> Result<Selector, SelectorError>;
    pub fn source(&self) -> &str;
    pub fn matches(&self, labels: &LabelSet) -> Result<bool, EvalError>;
}

/// Over two alerts. Variables: `source.labels` and `target.labels`.
pub struct PairSelector { /* source, conjuncts by kind */ }
impl PairSelector {
    pub fn compile(source: &str) -> Result<PairSelector, SelectorError>;
    pub fn source(&self) -> &str;
    /// Label pairs (source label, target label) that must be equal.
    pub fn join_labels(&self) -> &[(String, String)];
    pub fn source_matches(&self, source: &LabelSet) -> Result<bool, EvalError>;
    pub fn target_matches(&self, target: &LabelSet) -> Result<bool, EvalError>;
    /// The complete expression.
    pub fn matches(&self, source: &LabelSet, target: &LabelSet) -> Result<bool, EvalError>;
}

/// The labels of one alert, prepared for CEL. Opaque to other modules.
pub struct LabelMap { /* CEL map value */ }
impl LabelMap { pub fn new(labels: &BTreeMap<String, String>) -> LabelMap; }

pub struct SelectorError { pub message: String, pub line: Option<u32>, pub column: Option<u32> }
pub struct EvalError { pub message: String }
```

All types are `Send + Sync`, and evaluation is synchronous. `SelectorError` displays as `line 1, column 8: <message>`, or only the message if there is no position.

### Language

A selector is a standard CEL expression that returns a `bool`. The environment is deliberately small:

| Element | Available |
|---|---|
| Variables | `labels`, or in inhibition rules `source.labels` and `target.labels`; each is a map from string to string |
| Operators | `==` `!=` `<` `<=` `>` `>=` `&&` `\|\|` `!` `in` `? :` `+` `-` `*` `/` `%`, indexing |
| Macros | `has`, `all`, `exists`, `exists_one`, `map`, `filter` |
| Functions | `contains`, `startsWith`, `endsWith`, `matches`, `size`, `int`, `uint`, `double`, `string`, `bool` |
| Literals | Strings, numbers, booleans, `null`, lists |

There is nothing that depends on the time or on anything other than labels.

| Old matcher | CEL |
|---|---|
| `team="db"` | `labels.team == "db"` |
| `team!="db"` | `labels.team != "db"` |
| `service=~"api\|web"` | `labels.service.matches("^(?:api\|web)$")`, or `labels.service in ["api", "web"]` |
| `service!~"test-.*"` | `!labels.service.matches("^(?:test-.*)$")` |
| `team=""` | `labels.team == ""`, or `!has(labels.team)` |

As in standard CEL, `matches` finds a match anywhere in the text. The old `=~` had to match the whole value, so translated expressions need `^(?:...)$`. Patterns use the syntax of the Rust `regex` crate, which runs in linear time.

Labels whose names are not CEL identifiers, or are reserved words, need an index: `labels["app.kubernetes.io/name"]`, `labels["in"]`. The `has` macro does not accept an index, so use `"app.kubernetes.io/name" in labels` for these.

### One deviation from standard CEL

Reading a missing label gives `""` instead of an error. This applies to `labels.name` and `labels[expression]`, including reads through compound expressions that return the label map. `has(labels.name)` and `"name" in labels` still report whether the label exists.

## Interactions

- `config` compiles the selectors of routes and inhibition rules.
- `silences` compiles and evaluates silence selectors. `dispatch` evaluates route selectors and `api` filters.
- `inhibition` uses the parts of a `PairSelector` to avoid comparing all pairs.
- `LabelSet` from [alerts](alerts.md) stores sorted names and values in a packed UTF-8 buffer. Routing creates one temporary `LabelMap` per evaluation and shares it across branches.

## Behavior

### Compilation

Two parser threads share a bounded queue of 16 jobs. Filters and silences have separate 256-entry LRU caches. Async callers wait for a bounded blocking worker slot before compiling filters, validating silences or refreshing cold snapshots.

1. Reject source that is longer than 4096 bytes, empty or only whitespace.
2. Parse with the parser of the shared CEL environment, with optional syntax disabled. Return the first parse error with its position. The parser itself limits nesting depth.
3. Walk the syntax tree and reject:
   - a variable that is neither allowed nor bound by a macro. For a bare name such as `severity`, the message suggests `labels.severity`.
   - any use of `source` or `target` other than through `.labels`
   - a macro variable named `labels`, `source` or `target`
   - a function that is not in the table above. The parser's internal operators, such as `@in` and `@not_strictly_false`, are allowed.
   - `matches` whose pattern is not a string literal, or is not a valid regular expression
   - map and struct literals
4. Rewrite the tree. `source.labels` and `target.labels` become the internal variables `@source` and `@target`. Reading a label becomes a call of the internal function `@label(map, string)`, which returns the value or `""`. Leave `has(...)` and `in` alone.
5. Evaluate once with empty label sets. Reject the selector if the result is not a `bool`, or if the error is `NoSuchOverload`, `UndeclaredReference` or `UnexpectedType`. Accept other errors, because `int(labels.port) > 80` fails on an empty label but is valid. This is a check for common mistakes, not a complete type check.

Steps 4 and 5 use only public parts of `cel` 0.16.1: `Env::parser`, the fields of `common::ast`, `Value::resolve`, `Env::add_overload` and `Context::set_variable_resolver`. This approach was tried against that version and works. A simple selector takes about half a microsecond.

### Environment

There is one `Env` per process, made from `Env::stdlib()` with these changes:

- `cel` is used with `default-features = false`. Its own `matches` compiles the pattern on every call, so the `regex` feature stays off and this module registers its own `matches(string, string)` member overload.
- That overload uses a process-wide LRU cache of 1024 `Arc<Regex>`. Patterns have a compiled size limit of 1 MiB.
- `RuntimeOptions::with_max_iterations(10_000)` bounds nested macros.

### Evaluation

- Comprehensions over label maps visit keys in sorted order, including maps returned by expressions. List iteration preserves the input order.
- Each evaluation creates a `Context` with a resolver that borrows the label maps. Nothing is shared or locked except the regex cache.
- As in standard CEL, `true || <error>` is true and `false && <error>` is false, in either order.
- Any remaining error, a non-boolean result or an exceeded iteration limit gives an `EvalError`. Callers treat it as "does not match", and count and log it as described in [server](server.md).

### Splitting a pair selector

The rewritten tree is split at its top-level `&&` operators, recursively. Each part is put into the first class that fits:

| Class | Condition |
|---|---|
| Join | `==` between one literal-named label of `source` and one of `target`, in either order |
| Source only | Refers to `source` but not `target` |
| Target only | Refers to `target` but not `source` |
| Full expression only | Everything else, including parts that refer to neither |

Compilation extracts required label equalities and single-alert filters. They can exclude candidate pairs. Only evaluation of the full expression establishes a match within the shared iteration and value budgets. A top-level `||` skips extraction. Tests check that every matching pair passes the extracted filters and joins.
