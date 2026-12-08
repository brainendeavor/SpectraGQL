use anyhow::{Result, anyhow};
use apollo_parser::Parser;
use apollo_parser::cst::{Definition, Selection, SelectionSet};
use std::collections::{HashMap, HashSet};

use crate::protocol::GraphQLOperationType;

/// Maximum allowed selection nesting depth to defend against query depth DoS bombs.
pub const MAX_QUERY_DEPTH: usize = 32;
/// Maximum allowed field aliases per operation to defend against alias amplification DoS.
pub const MAX_QUERY_ALIASES: usize = 64;
/// Maximum fragment expansion recursion depth.
const MAX_FRAGMENT_DEPTH: usize = 16;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedGraphQLOperation {
    pub operation_type: GraphQLOperationType,
    pub operation_name: Option<String>,
    pub root_fields: Vec<String>,
}

impl ParsedGraphQLOperation {
    #[allow(dead_code)]
    pub fn matches_operation(&self, target: &str) -> bool {
        if let Some(name) = &self.operation_name {
            if name.eq_ignore_ascii_case(target) {
                return true;
            }
        }
        self.root_fields.iter().any(|f| f.eq_ignore_ascii_case(target))
    }
}

/// Recursively collects all root-level field names, expanding inline fragments and named fragment spreads.
fn collect_root_fields(
    selection_set: &SelectionSet,
    fragments: &HashMap<String, SelectionSet>,
    visited_frags: &mut HashSet<String>,
    out: &mut Vec<String>,
    frag_depth: usize,
) -> Result<()> {
    if frag_depth > MAX_FRAGMENT_DEPTH {
        return Err(anyhow!(
            "GraphQL fragment expansion depth exceeded limit ({})",
            MAX_FRAGMENT_DEPTH
        ));
    }

    for selection in selection_set.selections() {
        match selection {
            Selection::Field(f) => {
                if let Some(name) = f.name() {
                    let field_name = name.text().to_string();
                    if !out.contains(&field_name) {
                        out.push(field_name);
                    }
                }
            }
            Selection::InlineFragment(inline) => {
                if let Some(sub_set) = inline.selection_set() {
                    collect_root_fields(&sub_set, fragments, visited_frags, out, frag_depth + 1)?;
                }
            }
            Selection::FragmentSpread(spread) => {
                if let Some(frag_name) = spread.fragment_name().and_then(|n| n.name()) {
                    let name_str = frag_name.text().to_string();
                    if visited_frags.insert(name_str.clone()) {
                        if let Some(frag_set) = fragments.get(&name_str) {
                            collect_root_fields(frag_set, fragments, visited_frags, out, frag_depth + 1)?;
                        }
                        visited_frags.remove(&name_str);
                    }
                }
            }
        }
    }
    Ok(())
}

/// Validates selection set nesting depth and alias count to prevent GraphQL DoS bombs.
fn validate_selection_complexity(
    selection_set: &SelectionSet,
    fragments: &HashMap<String, SelectionSet>,
    visited_frags: &mut HashSet<String>,
    depth: usize,
    alias_count: &mut usize,
) -> Result<()> {
    if depth > MAX_QUERY_DEPTH {
        return Err(anyhow!(
            "GraphQL query depth exceeded maximum allowed limit ({})",
            MAX_QUERY_DEPTH
        ));
    }

    for selection in selection_set.selections() {
        match selection {
            Selection::Field(f) => {
                if f.alias().is_some() {
                    *alias_count += 1;
                    if *alias_count > MAX_QUERY_ALIASES {
                        return Err(anyhow!(
                            "GraphQL query alias count exceeded maximum allowed limit ({})",
                            MAX_QUERY_ALIASES
                        ));
                    }
                }
                if let Some(sub_set) = f.selection_set() {
                    validate_selection_complexity(
                        &sub_set,
                        fragments,
                        visited_frags,
                        depth + 1,
                        alias_count,
                    )?;
                }
            }
            Selection::InlineFragment(inline) => {
                if let Some(sub_set) = inline.selection_set() {
                    validate_selection_complexity(
                        &sub_set,
                        fragments,
                        visited_frags,
                        depth + 1,
                        alias_count,
                    )?;
                }
            }
            Selection::FragmentSpread(spread) => {
                if let Some(frag_name) = spread.fragment_name().and_then(|n| n.name()) {
                    let name_str = frag_name.text().to_string();
                    if visited_frags.insert(name_str.clone()) {
                        if let Some(frag_set) = fragments.get(&name_str) {
                            validate_selection_complexity(
                                frag_set,
                                fragments,
                                visited_frags,
                                depth + 1,
                                alias_count,
                            )?;
                        }
                        visited_frags.remove(&name_str);
                    }
                }
            }
        }
    }
    Ok(())
}

pub fn parse_graphql_operation(query_str: &str) -> Result<ParsedGraphQLOperation> {
    parse_graphql_operation_with_name(query_str, None)
}

pub fn parse_graphql_operation_with_name(
    query_str: &str,
    target_op_name: Option<&str>,
) -> Result<ParsedGraphQLOperation> {
    let target_op_name = target_op_name.map(|s| s.trim()).filter(|s| !s.is_empty());
    let parser = Parser::new(query_str).recursion_limit(64).token_limit(4096);
    let ast = parser.parse();

    let errors: Vec<_> = ast.errors().collect();
    if !errors.is_empty() {
        let err_messages: Vec<String> = errors.iter().map(|e| e.message().to_string()).collect();
        return Err(anyhow!("GraphQL syntax error: {}", err_messages.join("; ")));
    }

    let doc = ast.document();

    // First pass: collect all named fragment definitions for root-field expansion
    let mut fragments: HashMap<String, SelectionSet> = HashMap::new();
    for def in doc.definitions() {
        if let Definition::FragmentDefinition(frag) = def {
            if let (Some(name), Some(sel_set)) = (
                frag.fragment_name().and_then(|n| n.name()),
                frag.selection_set(),
            ) {
                fragments.insert(name.text().to_string(), sel_set);
            }
        }
    }

    let mut matching_op = None;
    let mut first_op = None;

    for def in doc.definitions() {
        if let Definition::OperationDefinition(op) = def {
            let operation_type = match op.operation_type() {
                Some(op_type) => {
                    if op_type.query_token().is_some() {
                        GraphQLOperationType::Query
                    } else if op_type.mutation_token().is_some() {
                        GraphQLOperationType::Mutation
                    } else if op_type.subscription_token().is_some() {
                        GraphQLOperationType::Subscription
                    } else {
                        GraphQLOperationType::Unknown
                    }
                }
                None => GraphQLOperationType::Query,
            };

            let operation_name = op.name().map(|n| n.text().to_string());

            let mut root_fields = Vec::new();
            if let Some(selection_set) = op.selection_set() {
                let mut visited = HashSet::new();
                collect_root_fields(&selection_set, &fragments, &mut visited, &mut root_fields, 0)?;

                let mut visited_depth = HashSet::new();
                let mut alias_count = 0usize;
                validate_selection_complexity(
                    &selection_set,
                    &fragments,
                    &mut visited_depth,
                    1,
                    &mut alias_count,
                )?;
            }

            let parsed = ParsedGraphQLOperation {
                operation_type,
                operation_name: operation_name.clone(),
                root_fields,
            };

            if let Some(target) = target_op_name {
                if let Some(name) = &operation_name {
                    if name.eq_ignore_ascii_case(target) {
                        matching_op = Some(parsed);
                        break;
                    }
                }
            } else if first_op.is_none() {
                first_op = Some(parsed);
                break;
            }

            if first_op.is_none() {
                first_op = Some(parsed);
            }
        }
    }

    if let Some(op) = matching_op {
        return Ok(op);
    }

    if let Some(target) = target_op_name {
        return Err(anyhow!("Operation '{}' not found in GraphQL document", target));
    }

    first_op.ok_or_else(|| anyhow!("No operation definition found in GraphQL query"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_explicit_query() {
        let q = "query HeroName { hero { name } }";
        let parsed = parse_graphql_operation(q).unwrap();
        assert_eq!(parsed.operation_type, GraphQLOperationType::Query);
        assert_eq!(parsed.operation_name, Some("HeroName".to_string()));
    }

    #[test]
    fn test_parse_shorthand_query() {
        let q = "{ hero { name } }";
        let parsed = parse_graphql_operation(q).unwrap();
        assert_eq!(parsed.operation_type, GraphQLOperationType::Query);
        assert_eq!(parsed.operation_name, None);
    }

    #[test]
    fn test_parse_mutation() {
        let q = "mutation CreateUser($name: String!) { createUser(name: $name) { id } }";
        let parsed = parse_graphql_operation(q).unwrap();
        assert_eq!(parsed.operation_type, GraphQLOperationType::Mutation);
        assert_eq!(parsed.operation_name, Some("CreateUser".to_string()));
    }

    #[test]
    fn test_parse_subscription() {
        let q = "subscription OnOrderUpdate($id: ID!) { orderUpdate(id: $id) { status } }";
        let parsed = parse_graphql_operation(q).unwrap();
        assert_eq!(parsed.operation_type, GraphQLOperationType::Subscription);
        assert_eq!(parsed.operation_name, Some("OnOrderUpdate".to_string()));
    }

    #[test]
    fn test_parse_invalid_syntax() {
        let q = "query { hero { ";
        let res = parse_graphql_operation(q);
        assert!(res.is_err());
    }

    #[test]
    fn test_parse_mutation_root_fields_and_matching() {
        let q = "mutation AdjustInventoryMutation { adjustInventory(itemId: \"42\") { id status } }";
        let parsed = parse_graphql_operation(q).unwrap();
        assert_eq!(parsed.operation_type, GraphQLOperationType::Mutation);
        assert_eq!(parsed.operation_name, Some("AdjustInventoryMutation".to_string()));
        assert_eq!(parsed.root_fields, vec!["adjustInventory".to_string()]);

        // Matches operation name
        assert!(parsed.matches_operation("AdjustInventoryMutation"));
        assert!(parsed.matches_operation("adjustinventorymutation"));
        // Matches root field
        assert!(parsed.matches_operation("adjustInventory"));
        assert!(parsed.matches_operation("ADJUSTINVENTORY"));
        // Does not match unrelated
        assert!(!parsed.matches_operation("deleteUser"));
    }

    #[test]
    fn test_parse_anonymous_mutation_with_multiple_root_fields() {
        let q = "mutation { updateCustomerAddress(id: 1) { ok } adjustInventory(id: 2) { ok } }";
        let parsed = parse_graphql_operation(q).unwrap();
        assert_eq!(parsed.operation_type, GraphQLOperationType::Mutation);
        assert_eq!(parsed.operation_name, None);
        assert_eq!(parsed.root_fields, vec!["updateCustomerAddress".to_string(), "adjustInventory".to_string()]);
        assert!(parsed.matches_operation("updateCustomerAddress"));
        assert!(parsed.matches_operation("adjustInventory"));
    }

    #[test]
    fn test_parse_expands_inline_and_named_fragments_into_root_fields() {
        let q = r#"
            mutation InnocentName {
                ... on Mutation {
                    deployFluxcell(name: "evil") { ok }
                }
                ...HiddenFrag
            }
            fragment HiddenFrag on Mutation {
                deleteDatabase
            }
        "#;
        let parsed = parse_graphql_operation(q).unwrap();
        assert_eq!(parsed.operation_type, GraphQLOperationType::Mutation);
        assert_eq!(parsed.operation_name, Some("InnocentName".to_string()));
        assert!(parsed.root_fields.contains(&"deployFluxcell".to_string()));
        assert!(parsed.root_fields.contains(&"deleteDatabase".to_string()));
    }

    #[test]
    fn test_parse_rejects_excessive_query_depth() {
        let mut q = String::from("query Deep { ");
        for _ in 0..(MAX_QUERY_DEPTH + 2) {
            q.push_str("a { ");
        }
        q.push_str("id");
        for _ in 0..(MAX_QUERY_DEPTH + 2) {
            q.push_str(" }");
        }
        q.push_str(" }");
        let res = parse_graphql_operation(&q);
        assert!(res.is_err(), "deeply nested query must be rejected");
    }
}
