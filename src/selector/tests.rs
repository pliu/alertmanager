use super::*;
use crate::alerts::test_support::labels;

fn assert_matches(source: &str, labels: &LabelSet, expected: bool) {
    let selector = Selector::compile(source).unwrap_or_else(|error| panic!("{source}: {error}"));
    assert_eq!(selector.source(), source);
    assert_eq!(selector.matches(labels), Ok(expected), "{source}");
}

#[test]
fn supported_language() {
    let labels = labels(&[("team", "db"), ("port", "81"), ("enabled", "true")]);
    for source in [
        r#"labels.team == "db" && labels.team != "web""#,
        r#"labels.port > "80" && labels.port >= "81" && labels.port < "82" && labels.port <= "81""#,
        r#"true || false && !true"#,
        r#""team" in labels && labels.team in ["web", "db"]"#,
        r#"has(labels.team) ? labels["team"] == "db" : false"#,
        r#"(6 + 4 - 2) * 2 / 4 % 3 == 1 && -(1 + 1) == -2"#,
        r#"[null, false, "db"][0] == null && [1u, 2u][1] == 2u"#,
        r#"labels.team.contains("d") && labels.team.startsWith("d") && labels.team.endsWith("b")"#,
        r#"labels.team.matches("b") && matches(labels.team, "d")"#,
        r#"size(labels.team) == 2 && labels.size() == 3"#,
        r#"int(labels.port) > 80 && uint(labels.port) == 81u && double(labels.port) == 81.0"#,
        r#"string(81) == labels.port && bool(labels.enabled)"#,
        r#"labels.exists(k, labels[k] == "db")"#,
        r#"labels.all(k, has(labels.team) && labels[k] != "")"#,
        r#"labels.exists_one(k, labels[k] == "db")"#,
        r#"labels.map(k, labels[k]).exists(v, v == "db")"#,
        r#"labels.map(k, k == "team", labels[k]) == ["db"]"#,
        r#"labels.filter(k, labels[k] == "db") == ["team"]"#,
        r#"["team"].all(k, [k].exists(k, labels[k] == "db"))"#,
    ] {
        assert_matches(source, &labels, true);
    }
}

#[test]
fn old_matcher_translations_and_label_presence() {
    let db = labels(&[
        ("team", "db"),
        ("service", "api"),
        ("a.b", "x"),
        ("in", "yes"),
    ]);
    let other = labels(&[("team", "ops"), ("service", "test-api")]);
    let empty = LabelSet::empty();
    let cases = [
        (r#"labels.team == "db""#, [true, false, false]),
        (r#"labels.team != "db""#, [false, true, true]),
        (
            r#"labels.service.matches("^(?:api|web)$")"#,
            [true, false, false],
        ),
        (r#"labels.service in ["api", "web"]"#, [true, false, false]),
        (
            r#"!labels.service.matches("^(?:test-.*)$")"#,
            [true, false, true],
        ),
        (r#"labels.team == """#, [false, false, true]),
        (r#"!has(labels.team)"#, [false, false, true]),
        (
            r#""a.b" in labels && labels["a.b"] == "x" && labels["in"] == "yes""#,
            [true, false, false],
        ),
        (r#"labels["a" + ".b"] == """#, [false, true, true]),
    ];
    for (source, expected) in cases {
        for (labels, expected) in [&db, &other, &empty].into_iter().zip(expected) {
            assert_matches(source, labels, expected);
        }
    }
}

#[test]
fn rejects_disallowed_language_even_in_skipped_or_empty_branches() {
    let cases = [
        (r#"severity == "x""#, "labels.severity"),
        ("source == null", "unknown variable"),
        ("false && source.labels.team == \"\"", "unknown variable"),
        ("target.team == \"\"", "unknown variable"),
        ("labels.exists(labels, true)", "reserved"),
        ("[].map(source, true) == []", "reserved"),
        ("[].map(.labels, true) == []", "reserved"),
        ("[].all(target, true)", "reserved"),
        ("[].all(x, true) && x == 1", "unknown variable"),
        ("[x].exists(x, true)", "unknown variable"),
        ("foo(labels)", "unknown function"),
        ("false && foo()", "unknown function"),
        ("false && labels.foo()", "unknown function"),
        ("false && type(labels) == null", "unknown function"),
        (r#"labels.a.matches("(")"#, "invalid regular expression"),
        (r#"labels.a.matches(labels.b)"#, "string literal"),
        (r#"labels.a.matches("a" + "b")"#, "string literal"),
        (r#"labels.a.matches()"#, "expects a string and a pattern"),
        (r#"(1).matches("x")"#, "overload"),
        (r#"matches(1, "x")"#, "overload"),
        (
            r#"false && labels.a.matches("(")"#,
            "invalid regular expression",
        ),
        (r#"false && {"a": 1} == null"#, "map and struct"),
        ("false && Thing{a: 1} == null", "map and struct"),
        (r#"false && b"x" == null"#, "byte literals"),
        ("has(labels[\"name\"])", "invalid argument"),
        ("labels.?name == null", "unsupported syntax"),
        ("labels[?\"name\"] == null", "unsupported syntax"),
        ("[?true] == []", "unsupported syntax"),
        ("labels.severity", "must return a boolean"),
        ("1", "must return a boolean"),
        ("labels.severity > 3", "overload"),
        ("labels[1] == \"\"", "overload"),
        ("true ? size() == 0 : false", "overload"),
    ];
    for (source, expected) in cases {
        let error = Selector::compile(source).unwrap_err();
        assert!(
            error.message.to_lowercase().contains(expected),
            "{source}: {error}"
        );
    }
}

#[test]
fn errors_have_original_positions() {
    for (source, line, column) in [
        ("  severity == \"x\"", 1, 3),
        ("\n    severity == \"x\"", 2, 5),
        ("\"東京\" == unknown", 1, 9),
        ("\"東京\" == has(labels[\"team\"])", 1, 19),
        ("\"東京\" == @", 1, 9),
        ("true &&\n  @", 2, 3),
        ("true &&\n  labels[", 2, 3),
        ("\n  1", 2, 3),
        ("\n  labels.severity > 3", 2, 19),
        ("\n  labels.a.matches(\"(\")", 2, 20),
    ] {
        let error = Selector::compile(source).unwrap_err();
        assert_eq!(
            (error.line, error.column),
            (Some(line), Some(column)),
            "{source}: {error}"
        );
        assert!(
            error
                .to_string()
                .starts_with(&format!("line {line}, column {column}: "))
        );
    }
}

#[test]
fn validates_regex_size_and_reuses_compiled_patterns() {
    let first = cached_regex("selector-cache-test").unwrap();
    let second = cached_regex("selector-cache-test").unwrap();
    assert!(Arc::ptr_eq(&first, &second));

    let error =
        Selector::compile(r#"false && labels.a.matches(r"(?:\w{1000}){1000}")"#).unwrap_err();
    assert!(error.message.contains("invalid regular expression"));
    assert!(error.message.contains("size limit"));
}

#[test]
fn eval_errors_and_boolean_short_circuiting() {
    let empty = LabelSet::empty();
    let selector = Selector::compile("int(labels.port) > 80").unwrap();
    assert!(
        selector
            .matches(&empty)
            .unwrap_err()
            .message
            .contains("int")
    );
    assert_eq!(selector.matches(&labels(&[("port", "81")])), Ok(true));
    assert_eq!(selector.matches(&labels(&[("port", "80")])), Ok(false));

    for (source, expected) in [
        ("true || int(labels.port) > 80", true),
        ("int(labels.port) > 80 || true", true),
        ("false && int(labels.port) > 80", false),
        ("int(labels.port) > 80 && false", false),
    ] {
        assert_matches(source, &empty, expected);
    }

    let selector = Selector::compile(r#"has(labels.team) ? labels.team : false"#).unwrap();
    let error = selector.matches(&labels(&[("team", "db")])).unwrap_err();
    assert!(error.message.contains("must return a boolean"));
}

#[test]
fn bounds_source_size_and_expression_depth() {
    for input in ["", " \t\n", &"é".repeat(2049), &" ".repeat(4097)] {
        let error = Selector::compile(input).unwrap_err();
        assert_eq!((error.line, error.column), (None, None));
        assert_eq!(error.to_string(), error.message);
    }
    assert_matches(
        &format!("{}true", " ".repeat(4092)),
        &LabelSet::empty(),
        true,
    );

    for input in [
        format!("{}true{}", "(".repeat(1400), ")".repeat(1400)),
        format!("{}0 == 0", "1+".repeat(1700)),
        format!("labels{} == 0", ".a".repeat(1600)),
        format!("labels{} == 0", "[0]".repeat(1000)),
        format!("{}true{}", "[".repeat(1400), "]".repeat(1400)),
        format!("{}true{}", "[true].all(x,".repeat(120), ")".repeat(120)),
        format!("{}true{}", "size(".repeat(600), ")".repeat(600)),
    ] {
        let error = Selector::compile(&input).unwrap_err();
        assert_eq!(error.message, "selector is nested too deeply", "{error}");
        assert_eq!(error.line, Some(1), "{error}");
        assert!(error.column.is_some_and(|col| col > 0), "{error}");
    }

    for input in [
        format!("{}true", "true ? ".repeat(500)),
        format!("{}(", "1+".repeat(1600)),
        format!("labels{}[", ".a".repeat(1600)),
        "?:-(".repeat(20),
        "true?[".repeat(20),
        "foo{a:?".repeat(20),
        "?:-(".repeat(1024),
        "true?[".repeat(682),
        "foo{a:?".repeat(585),
    ] {
        assert!(
            Selector::compile(&input).is_err(),
            "accepted {}",
            &input[..32]
        );
    }
}

#[test]
fn accepts_long_operator_chains_on_a_two_mib_stack() {
    thread::Builder::new()
        .stack_size(2 * 1024 * 1024)
        .spawn(|| {
            let labels = labels(&[("a", "x"), ("b", "y"), ("c", "z"), ("d", "w"), ("e", "v")]);
            assert_matches(
                r#"labels.a + "/" + labels.b + "/" + labels.c + "/" + labels.d + "/" + labels.e == "x/y/z/w/v""#,
                &labels,
                true,
            );
            assert_matches(
                &format!("{}false", r#"labels.team == "q" ? true : "#.repeat(8)),
                &labels,
                false,
            );
            assert_matches(&format!("{}0 == 95", "1 + ".repeat(95)), &labels, true);
            assert_matches(&format!("{}true", "false ? false : ".repeat(95)), &labels, true);
            assert_matches(
                &format!("{}true{}", "[true].all(x,".repeat(32), ")".repeat(32)),
                &labels,
                true,
            );
        })
        .unwrap()
        .join()
        .unwrap();
}

#[test]
fn bounds_nested_macro_iterations_across_the_whole_evaluation() {
    let pairs: BTreeMap<_, _> = (0..105).map(|i| (format!("k{i}"), "x".into())).collect();
    let labels = LabelSet::new(pairs).unwrap();
    let selector =
        Selector::compile("labels.all(k, labels.all(j, labels[j] == labels[k]))").unwrap();
    assert!(
        selector
            .matches(&labels)
            .unwrap_err()
            .message
            .contains("iteration budget of 10000 exceeded")
    );
    assert_eq!(selector.matches(&LabelSet::empty()), Ok(true));
}

#[test]
fn rejects_intermediate_string_and_list_growth_during_compilation() {
    for (item, levels) in [("a+a", 31), ("a+a+a+a+a+a+a+a+a+a", 8), ("[a, a]", 24)] {
        let nested = |levels| {
            format!(
                r#"["x"].all(a, {}size(a) > 0{})"#,
                format!("[{item}].all(a, ").repeat(levels),
                ")".repeat(levels),
            )
        };
        assert_matches(&nested(3), &LabelSet::empty(), true);

        let error = Selector::compile(&nested(levels)).unwrap_err();
        assert!(
            error.message.contains("intermediate value size budget"),
            "{error}"
        );
        assert_eq!(error.line, Some(1));
        assert!(error.column.is_some());
        assert_matches(
            &format!("true || {}", nested(levels)),
            &LabelSet::empty(),
            true,
        );
    }
}

#[test]
fn bounds_intermediate_values_that_depend_on_labels() {
    let labels = labels(&[("seed", "x")]);
    for (item, levels) in [("a+a", 31), ("[a, a]", 24)] {
        let source = format!(
            "has(labels.seed) && [labels.seed].all(a, {}size(a) > 0{})",
            format!("[{item}].all(a, ").repeat(levels),
            ")".repeat(levels),
        );
        let selector = Selector::compile(&source).unwrap();
        let error = selector.matches(&labels).unwrap_err();
        assert!(
            error.message.contains("intermediate value size budget"),
            "{error}"
        );
        assert_eq!(selector.matches(&LabelSet::empty()), Ok(false));
    }
}

#[test]
fn charges_each_append_in_list_macros() {
    let mut entries = (0..64)
        .map(|n| (format!("key{n}"), "x".to_owned()))
        .collect::<BTreeMap<_, _>>();
    entries.insert("payload".into(), "x".repeat(256 * 1024));
    let labels = LabelSet::new(entries).unwrap();
    let selector = Selector::compile("labels.map(k, labels.payload).size() > 0 || true").unwrap();
    let error = selector.matches(&labels).unwrap_err();
    assert!(
        error.message.contains("intermediate value size budget"),
        "{error}"
    );
}

#[test]
fn selector_types_are_send_and_sync() {
    fn assert_send_and_sync<T: Send + Sync>() {}
    assert_send_and_sync::<Selector>();
    assert_send_and_sync::<PairSelector>();
    assert_send_and_sync::<SelectorError>();
    assert_send_and_sync::<EvalError>();
    assert_send_and_sync::<LabelMap>();
}

#[test]
fn pair_selector_splits_the_overview_rule() {
    let expression = r#"
      source.labels.severity == "critical" && target.labels.severity == "warning"
      && source.labels.cluster == target.labels.cluster"#;
    let selector = PairSelector::compile(expression).unwrap();
    let critical = labels(&[("severity", "critical"), ("cluster", "east")]);
    let warning = labels(&[("severity", "warning"), ("cluster", "east")]);
    let other_cluster = labels(&[("severity", "warning"), ("cluster", "west")]);
    let critical_without_cluster = labels(&[("severity", "critical")]);
    let warning_without_cluster = labels(&[("severity", "warning")]);

    assert_eq!(selector.source(), expression);
    assert_eq!(
        selector.join_labels(),
        &[("cluster".into(), "cluster".into())]
    );
    assert_eq!(selector.source_matches(&critical), Ok(true));
    assert_eq!(selector.source_matches(&warning), Ok(false));
    assert_eq!(selector.target_matches(&warning), Ok(true));
    assert_eq!(selector.target_matches(&critical), Ok(false));
    assert_eq!(selector.residual_matches(&warning, &critical), Ok(true));
    assert_eq!(selector.matches(&critical, &warning), Ok(true));
    assert_eq!(selector.matches(&warning, &critical), Ok(false));
    assert_eq!(selector.matches(&critical, &other_cluster), Ok(false));
    assert_eq!(
        selector.matches(&critical, &warning_without_cluster),
        Ok(false)
    );
    assert_eq!(
        selector.matches(&critical_without_cluster, &warning_without_cluster),
        Ok(true)
    );
}

#[test]
fn pair_selector_recognizes_literal_joins_and_other_conjuncts() {
    let selector = PairSelector::compile(
        r#"(target.labels["target.id"] == source.labels["source.id"] &&
             (source.labels.a == source.labels.b && target.labels.a == "x")) &&
             (source.labels.cluster == target.labels.region &&
              source.labels.a != target.labels.a && false)"#,
    )
    .unwrap();
    assert_eq!(
        selector.join_labels(),
        &[
            ("source.id".into(), "target.id".into()),
            ("cluster".into(), "region".into())
        ],
    );
    let equal = labels(&[("a", "x"), ("b", "x")]);
    let unequal = labels(&[("a", "y"), ("b", "x")]);
    let empty = LabelSet::empty();
    assert_eq!(selector.source_matches(&equal), Ok(true));
    assert_eq!(selector.source_matches(&unequal), Ok(false));
    assert_eq!(selector.target_matches(&equal), Ok(true));
    assert_eq!(selector.target_matches(&unequal), Ok(false));
    assert_eq!(selector.residual_matches(&unequal, &equal), Ok(false));
    assert_eq!(selector.matches(&empty, &empty), Ok(false));

    let join = PairSelector::compile("source.labels.a == target.labels.b").unwrap();
    assert_eq!(join.join_labels(), &[("a".into(), "b".into())]);
    assert_eq!(empty.get("a"), empty.get("b"));
    assert_eq!(join.source_matches(&empty), Ok(true));
    assert_eq!(join.target_matches(&empty), Ok(true));
    assert_eq!(join.residual_matches(&equal, &empty), Ok(true));
    assert_eq!(join.matches(&empty, &empty), Ok(true));

    for (expression, expected) in [
        (r#"source.labels["a" + ""] == target.labels.a"#, true),
        ("source.labels[target.labels.key] == target.labels.a", false),
        ("source.labels.a != target.labels.a", false),
    ] {
        let selector = PairSelector::compile(expression).unwrap();
        assert!(selector.join_labels().is_empty(), "{expression}");
        assert_eq!(selector.source_matches(&equal), Ok(true), "{expression}");
        assert_eq!(selector.target_matches(&empty), Ok(true), "{expression}");
        assert_eq!(
            selector.residual_matches(&equal, &equal),
            Ok(expected),
            "{expression}"
        );
    }
}

#[test]
fn pair_selector_does_not_split_inside_other_operators_or_macros() {
    let source = labels(&[("a", "x")]);
    let target = labels(&[("b", "y")]);
    for (expression, expected) in [
        (
            r#"(source.labels.a == target.labels.a && false) || target.labels.b == "y""#,
            true,
        ),
        ("!(source.labels.a == target.labels.a && false)", true),
        (
            r#"["a"].exists(k, source.labels[k] == target.labels[k] && true)"#,
            false,
        ),
        (
            r#"source.labels.a == "y" || (source.labels.a == "z" && true)"#,
            false,
        ),
    ] {
        let selector = PairSelector::compile(expression).unwrap();
        assert!(selector.join_labels().is_empty(), "{expression}");
        assert_eq!(selector.source_matches(&source), Ok(true), "{expression}");
        assert_eq!(selector.target_matches(&target), Ok(true), "{expression}");
        assert_eq!(
            selector.residual_matches(&source, &target),
            Ok(expected),
            "{expression}"
        );
        assert_eq!(
            selector.matches(&source, &target),
            Ok(expected),
            "{expression}"
        );
    }

    let selector = PairSelector::compile(
        r#"["a"].all(k, has(source.labels.a) && source.labels[k] == "x") &&
           "b" in target.labels && !has(target.labels.a)"#,
    )
    .unwrap();
    assert!(selector.join_labels().is_empty());
    assert_eq!(selector.source_matches(&source), Ok(true));
    assert_eq!(selector.source_matches(&target), Ok(false));
    assert_eq!(selector.target_matches(&target), Ok(true));
    assert_eq!(selector.target_matches(&source), Ok(false));
    assert_eq!(selector.residual_matches(&target, &source), Ok(true));
}

#[test]
fn pair_selector_rejects_invalid_variables_and_results() {
    for (expression, expected) in [
        ("false && source != null", "`source.labels`"),
        ("source.x == null", "`source.labels`"),
        (r#"target["labels"] == null"#, "`target.labels`"),
        ("labels.x == null", "`source.labels` or `target.labels`"),
        ("has(source.labels)", "has requires a label field"),
        ("false && has(target.labels)", "has requires a label field"),
        ("[].all(source, true)", "reserved"),
        ("[].all(target, true)", "reserved"),
        ("[].all(labels, true)", "reserved"),
        ("source.labels.x", "must return a boolean"),
        ("source.labels.x > 3", "overload"),
    ] {
        let error = PairSelector::compile(expression).unwrap_err();
        assert!(error.message.contains(expected), "{expression}: {error}");
        assert_eq!(error.line, Some(1), "{expression}: {error}");
        assert!(error.column.is_some(), "{expression}: {error}");
    }
}

#[test]
fn pair_selector_reports_runtime_errors_in_full_and_partial_checks() {
    let empty = LabelSet::empty();
    let with_a = labels(&[("a", "text")]);
    for expression in [
        "has(source.labels.a) ? source.labels.a : false",
        "has(target.labels.a) ? target.labels.a : false",
        "has(source.labels.a) ? target.labels.a : false",
    ] {
        let selector = PairSelector::compile(expression).unwrap();
        let partial_errors: Vec<_> = [
            selector.source_matches(&with_a),
            selector.target_matches(&with_a),
            selector.residual_matches(&with_a, &with_a),
        ]
        .into_iter()
        .filter_map(Result::err)
        .collect();
        assert_eq!(partial_errors.len(), 1, "{expression}");
        for error in [
            &partial_errors[0],
            &selector.matches(&with_a, &with_a).unwrap_err(),
        ] {
            assert!(
                error.message.contains("must return a boolean"),
                "{expression}: {error}"
            );
        }
    }

    let selector = PairSelector::compile("int(source.labels.a) > 0").unwrap();
    assert!(
        selector
            .source_matches(&empty)
            .unwrap_err()
            .message
            .contains("int")
    );
    for (expression, expected) in [
        ("int(source.labels.a) > 0 && false", false),
        ("false && int(source.labels.a) > 0", false),
        ("true || int(source.labels.a) > 0", true),
        ("int(source.labels.a) > 0 || true", true),
    ] {
        let selector = PairSelector::compile(expression).unwrap();
        assert_eq!(selector.matches(&empty, &empty), Ok(expected));
    }
}

#[test]
fn pair_selector_partial_checks_agree_with_the_full_expression() {
    let label_sets = [
        LabelSet::empty(),
        labels(&[
            ("a", "x"),
            ("b", "y"),
            ("key", "a"),
            ("severity", "critical"),
            ("cluster", "east"),
        ]),
        labels(&[
            ("a", "x"),
            ("b", "x"),
            ("key", "b"),
            ("severity", "warning"),
            ("cluster", "east"),
        ]),
        labels(&[("b", "x"), ("severity", "critical"), ("cluster", "west")]),
        labels(&[("severity", "critical")]),
        labels(&[("severity", "warning")]),
    ];
    for expression in [
        "true",
        "false",
        "source.labels.cluster == target.labels.cluster",
        r#"target.labels["b"] == source.labels.a && source.labels.b == target.labels["a"]"#,
        r#"source.labels.severity == "critical" && target.labels.severity == "warning" &&
           source.labels.cluster == target.labels.cluster"#,
        "source.labels.a == source.labels.b && target.labels.a != target.labels.b",
        "source.labels.a != target.labels.a",
        r#"source.labels["a" + ""] == target.labels.a"#,
        "source.labels[target.labels.key] == target.labels.a",
        "!(source.labels.a == target.labels.a && has(source.labels.a))",
        "(source.labels.a == target.labels.a && has(target.labels.a)) || !has(source.labels.a)",
        r#"["a", "b"].exists(k, source.labels[k] == target.labels[k] && k in target.labels)"#,
        r#"("a" in source.labels && !has(target.labels.b)) && size("static") > 0"#,
        "source.labels.a == target.labels.a && false",
    ] {
        let selector = PairSelector::compile(expression).unwrap();
        for source in &label_sets {
            for target in &label_sets {
                let joins_equal = selector
                    .join_labels()
                    .iter()
                    .all(|(s, t)| source.get(s) == target.get(t));
                let source_matches = selector.source_matches(source).unwrap();
                let target_matches = selector.target_matches(target).unwrap();
                let residual_matches = selector.residual_matches(source, target).unwrap();
                assert_eq!(
                    selector.matches(source, target),
                    Ok(joins_equal && source_matches && target_matches && residual_matches),
                    "{expression}, source {source:?}, target {target:?}",
                );
            }
        }
    }
}

#[test]
fn reports_original_positions_for_excessive_nesting() {
    for (source, column) in [
        (format!("\n  {}true{}", "(".repeat(98), ")".repeat(98)), 99),
        (
            format!("\n  {}true{}", "[true].all(x,".repeat(120), ")".repeat(120)),
            1239,
        ),
        (
            format!("\n  {}true{}", "[true].all(x,".repeat(55), ")".repeat(55)),
            627,
        ),
    ] {
        let error = Selector::compile(&source).unwrap_err();
        assert_eq!(
            error.to_string(),
            format!("line 2, column {column}: selector is nested too deeply")
        );
    }
}

#[test]
fn comprehensions_use_sorted_map_keys_and_preserve_list_order() {
    for expr in [
        r#"labels.map(k, k) == ["alertname", "team"]"#,
        r#"(true ? labels : labels).filter(k, true) == ["alertname", "team"]"#,
        r#"["z","a"].map(k,k) == ["z","a"]"#,
    ] {
        let selector = Selector::compile(expr).unwrap();
        for _ in 0..64 {
            assert_eq!(
                selector.matches(&labels(&[("team", "db"), ("alertname", "Down")])),
                Ok(true)
            );
        }
    }
}

#[test]
fn computed_label_maps_keep_missing_key_and_presence_semantics() {
    let data = labels(&[("team", "db")]);
    for source in [
        r#"(true ? labels : labels).missing == """#,
        r#"[labels][0]["missing"] == """#,
        r#"[labels][0].team == "db" && !has([labels][0].missing)"#,
        r#"[labels].all(m, m.missing == "" && m["team"] == "db")"#,
        r#"["db"][0u] == labels.team && ["db"][0.0] == "db""#,
    ] {
        assert_matches(source, &data, true);
    }
    let out_of_bounds = Selector::compile(r#"["db"][1] == """#).unwrap();
    assert!(out_of_bounds.matches(&data).is_err());
    let pair = PairSelector::compile(
        r#"(source.labels.team == "db" ? target.labels : source.labels).team == """#,
    )
    .unwrap();
    assert_eq!(pair.matches(&data, &LabelSet::empty()), Ok(true));
    assert_eq!(pair.matches(&data, &data), Ok(false));
    assert!(pair.join_labels().is_empty());
}
