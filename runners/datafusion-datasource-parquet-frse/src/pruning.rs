// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Shared predicate construction for row-group and page-index pruning.

use std::sync::Arc;

use datafusion_expr::Operator;
use datafusion_physical_expr::expressions::{BinaryExpr, IsNullExpr, NotExpr};
use datafusion_physical_expr::utils::collect_columns;
use datafusion_physical_expr::{PhysicalExpr, PhysicalExprSimplifier};
use datafusion_pruning::{PruningPredicate, PruningPredicateBuilder};

/// Build a null-safe inverse used to prove every row matches `predicate`.
///
/// Rows where a filter evaluates to NULL do not pass it, so nullable referenced
/// columns are included in the inverse. If the inverse can be pruned, every row
/// is guaranteed to satisfy the original predicate.
pub(crate) fn build_inverted_predicate(
    predicate: &PruningPredicate,
) -> Option<PruningPredicate> {
    // Some pruning rewrites preserve only whether rows can be TRUE, while
    // full-match inference must distinguish FALSE from UNKNOWN.
    if !predicate.can_be_inverted_for_full_match() {
        return None;
    }
    let predicate_schema = predicate.schema();
    let mut inverted_expr: Arc<dyn PhysicalExpr> =
        Arc::new(NotExpr::new(Arc::clone(predicate.orig_expr())));

    let mut columns = collect_columns(predicate.orig_expr())
        .into_iter()
        .filter(|column| {
            predicate_schema
                .fields()
                .get(column.index())
                .is_none_or(|field| field.is_nullable())
        })
        .collect::<Vec<_>>();
    columns.sort_by(|a, b| {
        a.index()
            .cmp(&b.index())
            .then_with(|| a.name().cmp(b.name()))
    });

    for column in columns {
        inverted_expr = Arc::new(BinaryExpr::new(
            inverted_expr,
            Operator::Or,
            Arc::new(IsNullExpr::new(Arc::new(column))),
        ));
    }

    let simplifier = PhysicalExprSimplifier::new(predicate_schema.as_ref());
    let inverted_expr = simplifier.simplify(inverted_expr).ok()?;
    PruningPredicateBuilder::new()
        .with_file_schema(Arc::clone(predicate_schema))
        .with_max_in_list_size(predicate.max_in_list_size())
        .try_build(inverted_expr)
        .ok()
}
