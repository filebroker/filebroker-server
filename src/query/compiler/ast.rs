use super::{
    Cte, Error, Location, Log,
    dict::{Scope, Type},
    lexer::Tag,
};
use crate::query::{Direction, Ordering, QueryParameters};
use crate::tag;
use crate::tag::cache::{CachedTag, PopulationEstimates, TagCacheSnapshot, fuzzy_word_count};
use downcast_rs::{Downcast, impl_downcast};
use itertools::Itertools;
use std::sync::{Arc, LazyLock};
use std::{
    collections::{HashMap, HashSet},
    fmt::Debug,
};

const TAG_EXPANSION_LIMIT: usize = 128;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Operator {
    And,
    Divide,
    Equal,
    FuzzyEqual,
    FuzzyMatch,
    Greater,
    GreaterEqual,
    Less,
    LessEqual,
    Minus,
    Modulo,
    Not,
    Or,
    Plus,
    Times,
    Unequal,
}

impl Operator {
    pub fn for_unary_operator_tag(tag: Tag) -> Option<Self> {
        match tag {
            Tag::Not => Some(Operator::Not),
            Tag::Plus => Some(Operator::Plus),
            Tag::Minus => Some(Operator::Minus),
            _ => None,
        }
    }

    pub fn for_math_term_operator_tag(tag: Tag) -> Option<Self> {
        match tag {
            Tag::Times => Some(Operator::Times),
            Tag::Divide => Some(Operator::Divide),
            Tag::Modulo => Some(Operator::Modulo),
            _ => None,
        }
    }

    pub fn for_simple_math_operator_tag(tag: Tag) -> Option<Self> {
        match tag {
            Tag::Plus => Some(Operator::Plus),
            Tag::Minus => Some(Operator::Minus),
            _ => None,
        }
    }

    pub fn for_compare_operator_tag(tag: Tag) -> Option<Self> {
        match tag {
            Tag::Equal => Some(Operator::Equal),
            Tag::FuzzyEqual => Some(Operator::FuzzyEqual),
            Tag::FuzzyMatch => Some(Operator::FuzzyMatch),
            Tag::Unequal => Some(Operator::Unequal),
            Tag::Less => Some(Operator::Less),
            Tag::LessEqual => Some(Operator::LessEqual),
            Tag::Greater => Some(Operator::Greater),
            Tag::GreaterEqual => Some(Operator::GreaterEqual),
            _ => None,
        }
    }

    pub fn get_sql_string(&self, binary_types: Option<(Type, Type)>) -> &str {
        match self {
            Self::And => "AND",
            Self::Divide => "/",
            Self::Equal => {
                if let Some((_, Type::Null)) = binary_types {
                    "IS"
                } else {
                    "="
                }
            }
            // this has special handling BinaryExpressionNode rather than just printing the operator
            Self::FuzzyMatch => "<<%",
            Self::FuzzyEqual => "ILIKE",
            Self::Greater => ">",
            Self::GreaterEqual => ">=",
            Self::Less => "<",
            Self::LessEqual => "<=",
            Self::Minus => "-",
            Self::Modulo => "%",
            Self::Not => "NOT",
            Self::Or => "OR",
            Self::Plus => {
                if let Some((Type::String, Type::String)) = binary_types {
                    "||"
                } else {
                    "+"
                }
            }
            Self::Times => "*",
            Self::Unequal => {
                if let Some((_, Type::Null)) = binary_types {
                    "IS NOT"
                } else {
                    "!="
                }
            }
        }
    }

    pub fn accepts_binary_expression(&self, left: Type, right: Type) -> Option<Type> {
        match self {
            Self::And if both_of_type_or_null(left, right, Type::Boolean) => Some(Type::Boolean),
            Self::Divide if both_of_type_or_null(left, right, Type::Number) => Some(Type::Number),
            Self::Equal if left == right || left == Type::Null || right == Type::Null => {
                Some(Type::Boolean)
            }
            Self::FuzzyEqual if left == Type::String && right == Type::String => {
                Some(Type::Boolean)
            }
            Self::FuzzyMatch if left == Type::String && right == Type::String => {
                Some(Type::Boolean)
            }
            Self::Greater if both_of_type_or_null(left, right, Type::Number) => Some(Type::Boolean),
            Self::GreaterEqual if both_of_type_or_null(left, right, Type::Number) => {
                Some(Type::Boolean)
            }
            Self::Less if both_of_type_or_null(left, right, Type::Number) => Some(Type::Boolean),
            Self::LessEqual if both_of_type_or_null(left, right, Type::Number) => {
                Some(Type::Boolean)
            }
            Self::Greater if both_of_type_or_null(left, right, Type::String) => Some(Type::Boolean),
            Self::GreaterEqual if both_of_type_or_null(left, right, Type::String) => {
                Some(Type::Boolean)
            }
            Self::Less if both_of_type_or_null(left, right, Type::String) => Some(Type::Boolean),
            Self::LessEqual if both_of_type_or_null(left, right, Type::String) => {
                Some(Type::Boolean)
            }
            Self::Minus if both_of_type_or_null(left, right, Type::Number) => Some(Type::Number),
            Self::Modulo if both_of_type_or_null(left, right, Type::Number) => Some(Type::Number),
            // Not is a unary operator only
            Self::Not => None,
            Self::Or if left == Type::Boolean && right == Type::Boolean => Some(Type::Boolean),
            Self::Plus if both_of_type_or_null(left, right, Type::Number) => Some(Type::Number),
            Self::Plus if both_of_type_or_null(left, right, Type::String) => Some(Type::String),
            Self::Times if both_of_type_or_null(left, right, Type::Number) => Some(Type::Number),
            Self::Unequal if left == right || left == Type::Null || right == Type::Null => {
                Some(Type::Boolean)
            }
            // allow date to string comparisons (validated in #visit_binary_expression_node)
            Self::Greater
            | Self::GreaterEqual
            | Self::Less
            | Self::LessEqual
            | Self::Equal
            | Self::Unequal
                if type_is_date_or_string(left) && type_is_date_or_string(right) =>
            {
                Some(Type::Boolean)
            }
            // allow interval to string comparisons (validated in #visit_binary_expression_node)
            Self::Greater
            | Self::GreaterEqual
            | Self::Less
            | Self::LessEqual
            | Self::Equal
            | Self::Unequal
                if (is_type_or_null(left, Type::Interval)
                    || is_type_or_null(left, Type::String))
                    && (is_type_or_null(right, Type::Interval)
                        || is_type_or_null(right, Type::String)) =>
            {
                Some(Type::Boolean)
            }
            // allow date interval additions and subtractions (validated in #visit_binary_expression_node)
            Self::Minus | Self::Plus
                if (left == Type::Date || left == Type::DateTime || left == Type::Interval)
                    && (right == Type::String || right == Type::Interval) =>
            {
                Some(left)
            }
            _ => None,
        }
    }

    pub fn accepts_unary_expression(&self, expression_type: Type) -> Option<Type> {
        match self {
            Self::Not if expression_type == Type::Boolean => Some(Type::Boolean),
            Self::Minus if expression_type == Type::Number => Some(Type::Number),
            _ => None,
        }
    }
}

#[inline]
fn type_is_date_or_string(t: Type) -> bool {
    is_type_or_null(t, Type::String)
        || is_type_or_null(t, Type::Date)
        || is_type_or_null(t, Type::DateTime)
}

#[inline]
fn is_type_or_null(s: Type, t: Type) -> bool {
    s == t || s == Type::Null
}

#[inline]
fn both_of_type_or_null(l: Type, r: Type, t: Type) -> bool {
    is_type_or_null(l, t) && is_type_or_null(r, t)
}

/// Returns true when an ILIKE pattern contains at least one contiguous run
/// of three literal characters.
///
/// PostgreSQL's trigram index needs an actual trigram to narrow the search.
/// `%` and `_` break literal runs.
///
/// For fuzzy equals without explicit wildcards the compiler implicitly adds
/// surrounding `%`, so:
///
///     "e"       -> "%e%"       -> false
///     "ab"      -> "%ab%"      -> false
///     "abc"     -> "%abc%"     -> true
///     "%foo%"                  -> true
///     "ab%cd"                  -> false
///     "ab%cde"                 -> true
fn fuzzy_equal_pattern_has_trigram(pattern: &str) -> bool {
    let mut literal_run = 0;

    for c in pattern.chars() {
        if c == '%' || c == '_' {
            literal_run = 0;
        } else {
            literal_run += 1;

            if literal_run >= 3 {
                return true;
            }
        }
    }

    false
}

/// Mirrors the existing FuzzyMatch decision for enabling its trigram part.
fn fuzzy_match_term_is_selective(search_term: &str) -> bool {
    search_term.chars().filter(|c| !c.is_whitespace()).count() >= 3
}

pub trait Visitor {
    fn visit_query_node(
        &mut self,
        query_node: &mut QueryNode,
        scope: &Scope,
        log: &mut Log,
        location: Location,
    );

    fn visit_expression_statement(
        &mut self,
        expression_statement: &mut ExpressionStatement,
        scope: &Scope,
        log: &mut Log,
        location: Location,
    );

    fn visit_post_tag_node(
        &mut self,
        post_tag_node: &mut PostTagNode,
        scope: &Scope,
        log: &mut Log,
        location: Location,
    );

    fn visit_binary_expression_node(
        &mut self,
        binary_expression_node: &mut BinaryExpressionNode,
        scope: &Scope,
        log: &mut Log,
        location: Location,
    );

    fn visit_integer_literal_node(
        &mut self,
        integer_literal_node: &mut IntegerLiteralNode,
        log: &mut Log,
        location: Location,
    );

    fn visit_string_literal_node(
        &mut self,
        string_literal_node: &mut StringLiteralNode,
        log: &mut Log,
        location: Location,
    );

    fn visit_boolean_literal_node(
        &mut self,
        boolean_literal_node: &mut BooleanLiteralNode,
        log: &mut Log,
        location: Location,
    );

    fn visit_null_literal_node(
        &mut self,
        null_literal_node: &mut NullLiteralNode,
        log: &mut Log,
        location: Location,
    );

    fn visit_unary_expression_node(
        &mut self,
        unary_expression_node: &mut UnaryExpressionNode,
        scope: &Scope,
        log: &mut Log,
        location: Location,
    );

    fn visit_attribute_node(
        &mut self,
        attribute_node: &mut AttributeNode,
        scope: &Scope,
        log: &mut Log,
        location: Location,
    );

    fn visit_function_call_node(
        &mut self,
        function_call_node: &mut FunctionCallNode,
        scope: &Scope,
        log: &mut Log,
        location: Location,
    );

    fn visit_modifier_node(
        &mut self,
        modifier_node: &mut ModifierNode,
        scope: &Scope,
        log: &mut Log,
        location: Location,
    );

    fn visit_variable_node(
        &mut self,
        variable_node: &mut VariableNode,
        scope: &Scope,
        log: &mut Log,
        location: Location,
    );

    fn visit_fulltext_node(
        &mut self,
        fulltext_node: &mut FulltextNode,
        scope: &Scope,
        log: &mut Log,
        location: Location,
    );
}

pub struct SemanticAnalysisVisitor;

impl SemanticAnalysisVisitor {
    pub fn new() -> Self {
        Self {}
    }
}

impl Visitor for SemanticAnalysisVisitor {
    fn visit_query_node(
        &mut self,
        query_node: &mut QueryNode,
        scope: &Scope,
        log: &mut Log,
        _location: Location,
    ) {
        for node in query_node.statements.iter_mut() {
            node.accept(self, scope, log);
        }
    }

    fn visit_expression_statement(
        &mut self,
        expression_statement: &mut ExpressionStatement,
        scope: &Scope,
        log: &mut Log,
        location: Location,
    ) {
        expression_statement
            .expression_node
            .accept(self, scope, log);
        let return_type = expression_statement
            .expression_node
            .node_type
            .get_return_type(scope);
        if return_type != Type::Boolean && return_type != Type::Null {
            log.errors.push(Error {
                location,
                msg: format!("Expressions used as statement must evaluate to a boolean value but got type {return_type:?}")
            });
        }
    }

    fn visit_post_tag_node(
        &mut self,
        _post_tag_node: &mut PostTagNode,
        _scope: &Scope,
        _log: &mut Log,
        _location: Location,
    ) {
    }

    fn visit_binary_expression_node(
        &mut self,
        binary_expression_node: &mut BinaryExpressionNode,
        scope: &Scope,
        log: &mut Log,
        location: Location,
    ) {
        let op = binary_expression_node.op;
        let left = &mut binary_expression_node.left;
        let right = &mut binary_expression_node.right;
        let left_type = left.node_type.get_return_type(scope);
        let right_type = right.node_type.get_return_type(scope);

        left.accept(self, scope, log);
        right.accept(self, scope, log);

        if op
            .accepts_binary_expression(left_type, right_type)
            .is_none()
        {
            log.errors.push(Error {
                location,
                msg: format!("Operator {op:?} cannot be applied to expressions of type {left_type:?} and {right_type:?}"),
            });
        }

        if op == Operator::FuzzyEqual {
            // if the patter does not contain any wildcards (% or _) explicitly, then wrap it in % to make it a fuzzy search
            if let Some(string_literal) = right.node_type.downcast_mut::<StringLiteralNode>()
                && !string_literal.val.contains('%')
                && !string_literal.val.contains('_')
            {
                string_literal.val = format!("%{}%", string_literal.val);
            }
        }

        fn validate_date_string(
            expression_node: &Node<dyn ExpressionNode>,
            date_type: Type,
            log: &mut Log,
        ) {
            let string_location = expression_node.location;
            let string_literal = expression_node
                .node_type
                .downcast_ref::<StringLiteralNode>();
            if let Some(string_literal) = string_literal {
                if date_type == Type::Date && iso8601::date(&string_literal.val).is_err() {
                    log.errors.push(Error {
                        location: string_location,
                        msg: format!("'{}' is not a valid date", string_literal.val),
                    });
                } else if iso8601::datetime(&string_literal.val).is_err()
                    && iso8601::date(&string_literal.val).is_err()
                {
                    log.errors.push(Error {
                        location: string_location,
                        msg: format!("'{}' is not a valid date nor datetime", string_literal.val),
                    });
                }
            } else {
                log.errors.push(Error {
                    location: string_location,
                    msg: String::from("Strings compared with dates must be string literals"),
                });
            }
        }

        fn validate_interval_string(expression_node: &mut Node<dyn ExpressionNode>, log: &mut Log) {
            let string_literal = expression_node
                .node_type
                .downcast_mut::<StringLiteralNode>();

            static SQL_INTERVAL_REGEX: LazyLock<regex::Regex> = LazyLock::new(|| {
                regex::Regex::new(r#"^((\d{1,8}):)?([0-5]?\d):([0-5]?\d)$"#)
                    .expect("Failed to compile SQL_INTERVAL_REGEX")
            });
            static MM_SS_REGEX: LazyLock<regex::Regex> = LazyLock::new(|| {
                regex::Regex::new(r#"^(\d+):(\d+)$"#).expect("Failed to compile MM_SS_REGEX")
            });

            if let Some(string_literal) = string_literal {
                let is_sql_interval_regex = SQL_INTERVAL_REGEX.is_match(&string_literal.val);
                // convert interval '3:21' to '00:03:21', overriding the default sql behaviour that would make it '03:21:00' and making it MM:SS instead of HH:MM
                if is_sql_interval_regex {
                    let interval_string = MM_SS_REGEX.replace(&string_literal.val, "00:$1:$2");
                    log::debug!(
                        "Converted MM:SS interval string '{}' to '{interval_string}'",
                        string_literal.val,
                    );
                    string_literal.val = interval_string.to_string();
                }

                if !is_sql_interval_regex
                    && pg_interval::Interval::from_iso(&string_literal.val).is_err()
                    && pg_interval::Interval::from_postgres(&string_literal.val).is_err()
                {
                    log.errors.push(Error {
                        location: expression_node.location,
                        msg: format!(
                            "'{}' is not a valid postgres, SQL or ISO 8601 interval",
                            string_literal.val
                        ),
                    });
                }
            } else {
                log.errors.push(Error {
                    location: expression_node.location,
                    msg: String::from("Strings used as interval must be a string literal"),
                });
            }
        }

        // handle date comparisons and interval additions or subtractions
        if (op == Operator::Plus || op == Operator::Minus)
            && (left_type == Type::Date
                || left_type == Type::DateTime
                || left_type == Type::Interval)
            && right_type == Type::String
        {
            validate_interval_string(right, log);
        } else if left_type == Type::String
            && (right_type == Type::Date || right_type == Type::DateTime)
        {
            validate_date_string(left, right_type, log);
        } else if right_type == Type::String
            && (left_type == Type::Date || left_type == Type::DateTime)
        {
            validate_date_string(right, left_type, log);
        } else if left_type == Type::String && right_type == Type::Interval {
            validate_interval_string(left, log);
        } else if right_type == Type::String && left_type == Type::Interval {
            validate_interval_string(right, log);
        }
    }

    fn visit_integer_literal_node(
        &mut self,
        _integer_literal_node: &mut IntegerLiteralNode,
        _log: &mut Log,
        _location: Location,
    ) {
    }

    fn visit_string_literal_node(
        &mut self,
        _string_literal_node: &mut StringLiteralNode,
        _log: &mut Log,
        _location: Location,
    ) {
    }

    fn visit_boolean_literal_node(
        &mut self,
        _boolean_literal_node: &mut BooleanLiteralNode,
        _log: &mut Log,
        _location: Location,
    ) {
    }

    fn visit_null_literal_node(
        &mut self,
        _null_literal_node: &mut NullLiteralNode,
        _log: &mut Log,
        _location: Location,
    ) {
    }

    fn visit_unary_expression_node(
        &mut self,
        unary_expression_node: &mut UnaryExpressionNode,
        scope: &Scope,
        log: &mut Log,
        location: Location,
    ) {
        let operand = &mut unary_expression_node.operand;
        let expression_type = operand.node_type.get_return_type(scope);
        let op = unary_expression_node.op;

        operand.accept(self, scope, log);
        if op.accepts_unary_expression(expression_type).is_none() {
            log.errors.push(Error {
                location,
                msg: format!(
                    "Operator {op:?} cannot be applied to unary expression of type {expression_type:?}"
                ),
            });
        }
    }

    fn visit_attribute_node(
        &mut self,
        attribute_node: &mut AttributeNode,
        scope: &Scope,
        log: &mut Log,
        location: Location,
    ) {
        let identifier: &str = &attribute_node.identifier;
        if !scope.get_attributes().contains_key(identifier) {
            log.errors.push(Error {
                location,
                msg: format!("No such attribute '{identifier}'"),
            });
        }
    }

    fn visit_function_call_node(
        &mut self,
        function_call_node: &mut FunctionCallNode,
        scope: &Scope,
        log: &mut Log,
        location: Location,
    ) {
        for argument in function_call_node.arguments.iter_mut() {
            argument.accept(self, scope, log);
        }

        let identifier: &str = &function_call_node.identifier;
        if let Some(function) = scope.get_functions().get(identifier) {
            let arguments = &function_call_node.arguments;
            (function.accept_arguments)(&function.params, arguments, scope, location, log);
        } else {
            log.errors.push(Error {
                location,
                msg: format!("No such function '{identifier}'"),
            });
        }
    }

    fn visit_modifier_node(
        &mut self,
        modifier_node: &mut ModifierNode,
        scope: &Scope,
        log: &mut Log,
        location: Location,
    ) {
        for argument in modifier_node.arguments.iter_mut() {
            argument.accept(self, scope, log);
        }

        let identifier: &str = &modifier_node.identifier;
        if let Some(modifier) = scope.get_modifiers().get(identifier) {
            let arguments = &modifier_node.arguments;
            (modifier.accept_arguments)(&modifier.params, arguments, scope, location, log);
        } else {
            log.errors.push(Error {
                location,
                msg: format!("No such modifier '{identifier}'"),
            });
        }
    }

    fn visit_variable_node(
        &mut self,
        variable_node: &mut VariableNode,
        scope: &Scope,
        log: &mut Log,
        location: Location,
    ) {
        let identifier: &str = &variable_node.identifier;
        if !scope.get_variables().contains_key(identifier) {
            log.errors.push(Error {
                location,
                msg: format!("No such variable '{identifier}'"),
            });
        }
    }

    fn visit_fulltext_node(
        &mut self,
        _fulltext_node: &mut FulltextNode,
        scope: &Scope,
        log: &mut Log,
        location: Location,
    ) {
        if scope.get_fulltext_table().is_none() {
            log.errors.push(Error {
                location,
                msg: format!("No fulltext search available for scope: {scope}"),
            });
        }
    }
}

pub struct QueryBuilderVisitor<'p> {
    pub ctes: HashMap<String, Cte>,
    pub where_expressions: Vec<String>,
    pub query_parameters: &'p mut QueryParameters,
    buffer: Option<String>,
    // While rendering an OR-expansion candidate branch, referenced
    // attribute tables must belong to that branch rather than leaking into
    // query_parameters.encountered_tables for the outer query.
    local_encountered_tables: Option<HashSet<&'static str>>,
    allow_or_expansion: bool,
    tag_cache: Option<Arc<TagCacheSnapshot>>,
    population_estimates: Option<Arc<PopulationEstimates>>,
    allow_pk_array: bool,
}

impl<'p> QueryBuilderVisitor<'p> {
    pub fn new(query_parameters: &'p mut QueryParameters) -> Self {
        let enable_tag_cache = query_parameters.enable_tag_cache;
        QueryBuilderVisitor {
            ctes: HashMap::new(),
            where_expressions: Vec::new(),
            query_parameters,
            buffer: None,
            local_encountered_tables: None,
            allow_or_expansion: true,
            tag_cache: if enable_tag_cache {
                Some(tag::cache::snapshot())
            } else {
                None
            },
            population_estimates: if enable_tag_cache {
                Some(tag::cache::population_estimates())
            } else {
                None
            },
            allow_pk_array: true,
        }
    }
}

impl QueryBuilderVisitor<'_> {
    pub fn visit_limit_modifier(
        &mut self,
        arguments: &mut [Box<Node<dyn ExpressionNode>>],
        scope: &Scope,
        log: &mut Log,
    ) {
        if !arguments.is_empty() {
            self.buffer = Some(String::new());
            arguments[0].accept(self, scope, log);
            self.query_parameters
                .pagination
                .get_or_insert_default()
                .limit = self.buffer.take();
        }
    }

    pub fn visit_sort_modifier(
        &mut self,
        arguments: &mut [Box<Node<dyn ExpressionNode>>],
        scope: &Scope,
        log: &mut Log,
        location: Location,
    ) {
        if !arguments.is_empty() {
            if !self.query_parameters.ordering.is_empty() {
                log.errors.push(Error {
                    location,
                    msg: String::from(
                        "Ordering already defined, duplicate sort modifiers are not allowed",
                    ),
                });
                return;
            }
            self.buffer = Some(String::new());
            let scope_attributes = scope.get_attributes();
            let attr_arg = &arguments[0];
            let attribute_node = attr_arg.node_type.downcast_ref::<AttributeNode>();
            let attribute = attribute_node.and_then(|attribute_node| {
                scope_attributes
                    .get(attribute_node.identifier.as_str())
                    .cloned()
            });
            let is_string = attr_arg.node_type.get_return_type(scope) == Type::String;
            let nullable = attribute
                .as_ref()
                .is_some_and(|attribute| attribute.nullable);
            let table = attribute
                .as_ref()
                .map_or("--invalid--", |attribute| attribute.table);

            if is_string {
                self.write_buff("LOWER(");
            }
            arguments[0].accept(self, scope, log);
            if is_string {
                self.write_buff(")");
            }
            let expression = self.buffer.take().unwrap();

            let direction = if arguments.len() > 1 {
                match arguments[1].node_type.downcast_ref::<StringLiteralNode>() {
                    Some(string_literal)
                        if "desc".eq_ignore_ascii_case(&string_literal.val)
                            || "descending".eq_ignore_ascii_case(&string_literal.val) =>
                    {
                        Direction::Descending
                    }
                    _ => Direction::Ascending,
                }
            } else {
                Direction::Ascending
            };

            self.query_parameters.ordering.push(Ordering {
                expression,
                direction,
                nullable,
                table,
            });

            let secondary_ordering_attributes = attribute
                .as_ref()
                .and_then(|attr| attr.secondary_ordering_attributes.as_ref());
            if let Some(secondary_ordering_attributes) = secondary_ordering_attributes {
                for secondary_ordering_attribute in secondary_ordering_attributes {
                    let attribute = scope_attributes.get(secondary_ordering_attribute);
                    if let Some(attribute) = attribute {
                        let expression = if attribute.return_type == Type::String {
                            format!("LOWER({})", attribute.selection_expression)
                        } else {
                            attribute.selection_expression.clone()
                        };

                        self.query_parameters.ordering.push(Ordering {
                            expression,
                            direction,
                            nullable: attribute.nullable,
                            table: attribute.table,
                        });
                    } else {
                        log.errors.push(Error {
                            location,
                            msg: format!("Internal error: Secondary ordering attribute {secondary_ordering_attribute} not found"),
                        });
                    }
                }
            }
        }
    }

    fn write_or_expansion(
        &mut self,
        binary_expression_node: &mut BinaryExpressionNode,
        scope: &Scope,
        log: &mut Log,
    ) {
        let mut branches = Vec::new();

        write_or_expansion_branches(
            self,
            &mut binary_expression_node.left,
            scope,
            log,
            &mut branches,
        );

        write_or_expansion_branches(
            self,
            &mut binary_expression_node.right,
            scope,
            log,
            &mut branches,
        );

        // Branch rendering may itself have produced tag/fulltext/nested-OR CTEs.
        // Allocate this CTE afterwards, so all of its dependencies have lower indexes
        // and are emitted before it.
        let idx = self.ctes.len();
        let cte_name = format!("or_expansion_cte{idx}");

        self.ctes.insert(
            format!("or'expansion:{idx}"),
            Cte {
                idx,
                expression: format!(
                    "{cte_name} AS NOT MATERIALIZED (\n{}\n)",
                    branches.join("\n\nUNION ALL\n\n"),
                ),
            },
        );

        let root_table = self.root_table_name();

        // UNION ALL duplicates are irrelevant because candidate membership
        // is tested using EXISTS.
        self.write_buff(&format!(
            "EXISTS(SELECT * FROM {cte_name} WHERE {cte_name}.pk = {root_table}.pk)"
        ));
    }

    /// Build the candidate branch FROM expression using all mandatory joins,
    /// plus optional joins referenced by attributes which actually remained
    /// in this branch after nested OR expansion.
    fn build_from_and_joins_for_tables(&self, tables: &HashSet<&'static str>) -> String {
        let root_table = self.root_table_name();

        let joins = self
            .query_parameters
            .join_statements
            .iter()
            .filter(|join_statement| {
                !join_statement.optional || tables.contains(join_statement.table_alias)
            })
            .map(|join_statement| join_statement.statement.as_str())
            .join(" ");

        if joins.is_empty() {
            root_table.to_string()
        } else {
            format!("{root_table} {joins}")
        }
    }

    // This is the table whose PK identifies a candidate row.
    //
    // Usually this is base_table_name, but CollectionItem queries use post_collection_item as their
    // actual FROM/root table.
    fn root_table_name(&self) -> &'static str {
        self.query_parameters
            .from_table_override
            .unwrap_or(self.query_parameters.base_table_name)
    }

    // Attribute table references go either to the normal outer query or,
    // while rendering an OR candidate branch, to that branch's local set.
    fn encounter_table(&mut self, table: &'static str) {
        if let Some(local_encountered_tables) = self.local_encountered_tables.as_mut() {
            local_encountered_tables.insert(table);
        } else {
            self.query_parameters.encountered_tables.insert(table);
        }
    }

    /// Render an expression into its own temporary buffer while collecting
    /// only the direct attribute tables which remain in that rendered branch.
    ///
    /// This is nestable: if rendering this expression causes another OR expansion,
    /// the nested candidate branch gets its own local table set and does not leak those tables
    /// into this branch.
    fn render_branch_expression(
        &mut self,
        expression: &mut Node<dyn ExpressionNode>,
        scope: &Scope,
        log: &mut Log,
    ) -> (String, HashSet<&'static str>) {
        let previous_buffer = self.buffer.replace(String::new());

        let previous_local_encountered_tables =
            self.local_encountered_tables.replace(HashSet::new());

        expression.accept(self, scope, log);

        let expression = self.buffer.take().expect("No current querybuilder buffer");

        let encountered_tables = self
            .local_encountered_tables
            .take()
            .expect("No local encountered table set");

        // Restore the parent rendering context.
        self.buffer = previous_buffer;
        self.local_encountered_tables = previous_local_encountered_tables;

        (expression, encountered_tables)
    }

    fn build_or_candidate_branch(
        &mut self,
        expression: &mut Node<dyn ExpressionNode>,
        scope: &Scope,
        log: &mut Log,
    ) -> String {
        let (predicate, encountered_tables) = self.render_branch_expression(expression, scope, log);

        let root_table = self.root_table_name();
        let from_and_joins = self.build_from_and_joins_for_tables(&encountered_tables);

        // Include predefined conditions in the candidate branch.
        //
        // This is important for CollectionItem searches, where fk_post_collection limits the
        // candidates to the current collection. The condition remains in the outer query as well;
        // pushing it here simply avoids generating irrelevant candidates.
        let mut conditions = self
            .query_parameters
            .predefined_where_conditions
            .clone()
            .unwrap_or_default();

        conditions.push(predicate);

        let where_clause = conditions
            .iter()
            .map(|condition| format!("({condition})"))
            .join(" AND ");

        format!("SELECT {root_table}.pk AS pk FROM {from_and_joins} WHERE {where_clause}")
    }

    pub(crate) fn write_buff(&mut self, s: &str) {
        self.buffer
            .as_mut()
            .expect("No current querybuilder buffer")
            .push_str(s);
    }
}

impl Visitor for QueryBuilderVisitor<'_> {
    fn visit_query_node(
        &mut self,
        query_node: &mut QueryNode,
        scope: &Scope,
        log: &mut Log,
        _location: Location,
    ) {
        for node in query_node.statements.iter_mut() {
            node.accept(self, scope, log);
        }
    }

    fn visit_expression_statement(
        &mut self,
        expression_statement: &mut ExpressionStatement,
        scope: &Scope,
        log: &mut Log,
        _location: Location,
    ) {
        self.buffer = Some(String::new());
        expression_statement
            .expression_node
            .accept(self, scope, log);
        let expression_string = self.buffer.take().unwrap();
        self.where_expressions.push(expression_string);
    }

    fn visit_post_tag_node(
        &mut self,
        post_tag_node: &mut PostTagNode,
        scope: &Scope,
        _log: &mut Log,
        _location: Location,
    ) {
        fn build_tag_match_sql(
            base_table_name: &str,
            tag_keys: &str,
            use_pk_array: bool,
        ) -> String {
            if use_pk_array {
                format!(
                    "{base_table_name}.pk = ANY(ARRAY(SELECT fk_{base_table_name} FROM {base_table_name}_tag WHERE fk_tag IN({tag_keys})))"
                )
            } else {
                format!(
                    "EXISTS(SELECT * FROM {base_table_name}_tag WHERE fk_{base_table_name} = {base_table_name}.pk AND fk_tag IN({tag_keys}))"
                )
            }
        }

        let base_table_name = self.query_parameters.base_table_name;
        let cached_tag = self
            .tag_cache
            .as_ref()
            .and_then(|tag_cache| tag_cache.get_by_name(&post_tag_node.identifier));

        let use_pk_array = self.allow_pk_array
            && cached_tag
                .as_ref()
                .zip(self.population_estimates.as_ref())
                .is_some_and(|(cached_tag, population_estimates)| {
                    should_use_pk_array(scope, cached_tag, population_estimates)
                });

        if let Some(cached_tag) = cached_tag {
            let effective_tag_pks = cached_tag.effective_pks();
            let effective_tag_count = effective_tag_pks.len();

            if effective_tag_count > 0 && effective_tag_count <= TAG_EXPANSION_LIMIT {
                let effective_tag_pk_str = effective_tag_pks.into_iter().join(", ");

                self.write_buff(&build_tag_match_sql(
                    base_table_name,
                    &effective_tag_pk_str,
                    use_pk_array,
                ));
                return;
            }
        }

        let idx = self.ctes.len();
        let tag_name = sanitize_string_literal(&post_tag_node.identifier);

        let cte = self
            .ctes
            .entry(tag_name)
            .or_insert_with_key(|tag_name| Cte {
                idx,
                expression: build_tag_search_cte(
                    &format!("tag_cte{idx}"),
                    &format!("lower(tag.tag_name) = '{tag_name}'"),
                ),
            });

        let cte_name = format!("tag_cte{}", cte.idx);
        let tag_keys = format!("SELECT tag_key FROM {cte_name}");

        self.write_buff(&build_tag_match_sql(
            base_table_name,
            &tag_keys,
            use_pk_array,
        ));
    }

    fn visit_binary_expression_node(
        &mut self,
        binary_expression_node: &mut BinaryExpressionNode,
        scope: &Scope,
        log: &mut Log,
        _location: Location,
    ) {
        // Rewrite ORs with incompatible access paths across different tables
        // which PostgreSQL cannot efficiently combine with a BitmapOr scan
        // into independent candidate-producing UNION ALL branches.
        if self.allow_or_expansion && binary_expression_node.should_expand_or(scope) {
            self.write_or_expansion(binary_expression_node, scope, log);
            return;
        }

        let op = binary_expression_node.op;
        let left = &mut binary_expression_node.left;
        let left_type = left.node_type.get_return_type(scope);
        let right = &mut binary_expression_node.right;
        let right_type = right.node_type.get_return_type(scope);
        let binary_types = (left_type, right_type);

        self.write_buff("(");

        if (op == Operator::Plus || op == Operator::Minus)
            && (left_type == Type::Date
                || left_type == Type::DateTime
                || left_type == Type::Interval)
            && right_type == Type::String
        {
            // add explicit types for date interval addition / subtraction
            left.accept(self, scope, log);
            if left_type == Type::DateTime {
                self.write_buff("::timestamp ");
            } else if left_type == Type::Interval {
                self.write_buff("::interval ");
            } else {
                self.write_buff("::date ");
            }
            self.write_buff(op.get_sql_string(Some(binary_types)));
            self.write_buff(" interval ");
            right.accept(self, scope, log);
        } else if (op == Operator::Equal || op == Operator::Unequal)
            && left_type == Type::String
            && right_type == Type::String
        {
            // case insensitive matching for string equals
            self.write_buff("LOWER(");
            left.accept(self, scope, log);
            self.write_buff(") ");
            self.write_buff(op.get_sql_string(Some(binary_types)));
            self.write_buff(" LOWER(");
            right.accept(self, scope, log);
            self.write_buff(")");

            // when using the equals operator on post.description, add the LENGTH(description) < 2048 condition in order to use index post_description_idx
            // for fuzzy equals, the post_description_gin_idx GIN index may be used

            fn is_description_attribute(node: &Node<dyn ExpressionNode>) -> bool {
                match node.node_type.downcast_ref::<AttributeNode>() {
                    Some(attribute_node) => attribute_node.identifier == "description",
                    None => false,
                }
            }

            if op == Operator::Equal
                && (is_description_attribute(left) || is_description_attribute(right))
            {
                self.write_buff(" AND LENGTH(description) < 2048");
            }
        } else if op == Operator::FuzzyMatch {
            if let Some(string_literal) = right.node_type.downcast_mut::<StringLiteralNode>() {
                let search_term = string_literal.val.split_whitespace().join(" ");
                let use_trigram_search =
                    search_term.chars().filter(|c| !c.is_whitespace()).count() >= 3;
                let search_term = sanitize_string_literal(&search_term);
                self.write_buff("to_tsvector('simple', coalesce(");
                left.accept(self, scope, log);
                self.write_buff(", '')) @@ plainto_tsquery('simple', '");
                self.write_buff(&search_term);
                self.write_buff("')");
                if use_trigram_search {
                    self.write_buff(" OR '");
                    self.write_buff(&search_term);
                    self.write_buff("' <<% ");
                    left.accept(self, scope, log);
                }
            } else {
                self.write_buff("to_tsvector('simple', coalesce(");
                left.accept(self, scope, log);
                self.write_buff(", '')) @@ plainto_tsquery('simple', ");
                right.accept(self, scope, log);
                self.write_buff(")");
            }
        } else {
            left.accept(self, scope, log);
            self.write_buff(" ");
            self.write_buff(op.get_sql_string(Some(binary_types)));
            self.write_buff(" ");
            right.accept(self, scope, log);
        }

        self.write_buff(")");
    }

    fn visit_integer_literal_node(
        &mut self,
        integer_literal_node: &mut IntegerLiteralNode,
        _log: &mut Log,
        _location: Location,
    ) {
        self.write_buff(&integer_literal_node.val.to_string());
    }

    fn visit_string_literal_node(
        &mut self,
        string_literal_node: &mut StringLiteralNode,
        _log: &mut Log,
        _location: Location,
    ) {
        self.write_buff(&format!(
            "'{}'",
            sanitize_string_literal(&string_literal_node.val)
        ));
    }

    fn visit_boolean_literal_node(
        &mut self,
        boolean_literal_node: &mut BooleanLiteralNode,
        _log: &mut Log,
        _location: Location,
    ) {
        self.write_buff(&boolean_literal_node.val.to_string());
    }

    fn visit_null_literal_node(
        &mut self,
        _null_literal_node: &mut NullLiteralNode,
        _log: &mut Log,
        _location: Location,
    ) {
        self.write_buff("NULL");
    }

    fn visit_unary_expression_node(
        &mut self,
        unary_expression_node: &mut UnaryExpressionNode,
        scope: &Scope,
        log: &mut Log,
        _location: Location,
    ) {
        self.write_buff(unary_expression_node.op.get_sql_string(None));
        self.write_buff(" (");
        // Do not allow OR expansion in NOT expressions because it would change the boolean inversion
        // semantics for null values
        //
        // e.g. this query: `!(@title = "foo" OR @artist = "bar")` should not include rows where title is null.
        // `WHERE NOT(title = "foo")` does not return rows where title is null.
        //
        // However, when OR expansion converts `@title = "foo" OR @artist = "bar"` to a candidate CTE
        // and adds a `WHERE NOT EXISTS(SELECT * FROM candidate_cte...)`, this would then include rows
        // where title is null because those rows are not in the candidate set.
        //
        // Also, do not allow PK candidate arrays inside NOT expressions. Negating a selective tag
        // condition generally produces a non-selective predicate, and PostgreSQL may evaluate
        // `pk <> ALL(ARRAY(...))` for many candidate rows, resulting in severe regressions.
        if unary_expression_node.op == Operator::Not {
            let previous_allow_or_expansion = self.allow_or_expansion;
            let previous_allow_pk_array = self.allow_pk_array;
            self.allow_or_expansion = false;
            self.allow_pk_array = false;
            unary_expression_node.operand.accept(self, scope, log);
            self.write_buff(")");
            self.allow_or_expansion = previous_allow_or_expansion;
            self.allow_pk_array = previous_allow_pk_array;
        } else {
            unary_expression_node.operand.accept(self, scope, log);
            self.write_buff(")");
        }
    }

    fn visit_attribute_node(
        &mut self,
        attribute_node: &mut AttributeNode,
        scope: &Scope,
        _log: &mut Log,
        _location: Location,
    ) {
        let identifier: &str = &attribute_node.identifier;
        if let Some(attribute) = scope.get_attributes().get(identifier) {
            self.encounter_table(attribute.table);
            self.write_buff(&attribute.selection_expression);
        } else {
            self.write_buff("NULL");
        }
    }

    fn visit_function_call_node(
        &mut self,
        function_call_node: &mut FunctionCallNode,
        scope: &Scope,
        log: &mut Log,
        location: Location,
    ) {
        let identifier: &str = &function_call_node.identifier;
        if let Some(function) = scope.get_functions().get(identifier) {
            let arguments = &mut function_call_node.arguments;
            (function.write_expression_fn)(self, arguments, scope, location, log);
        } else {
            self.write_buff("NULL");
        }
    }

    fn visit_modifier_node(
        &mut self,
        modifier_node: &mut ModifierNode,
        scope: &Scope,
        log: &mut Log,
        location: Location,
    ) {
        let identifier: &str = &modifier_node.identifier;
        if let Some(modifier) = scope.get_modifiers().get(identifier) {
            (modifier.visit_query_builder)(
                self,
                &mut modifier_node.arguments,
                scope,
                log,
                location,
            );
        }
    }

    fn visit_variable_node(
        &mut self,
        variable_node: &mut VariableNode,
        scope: &Scope,
        _log: &mut Log,
        _location: Location,
    ) {
        let identifier: &str = &variable_node.identifier;
        if let Some(variable) = scope.get_variables().get(identifier) {
            let variable_expression =
                (variable.get_expression_fn)(&self.query_parameters.variables);
            self.write_buff(&variable_expression);
        } else {
            self.write_buff("NULL");
        }
    }

    fn visit_fulltext_node(
        &mut self,
        fulltext_node: &mut FulltextNode,
        scope: &Scope,
        _log: &mut Log,
        _location: Location,
    ) {
        fn apply_tag_fuzzy_match_cte(
            visitor: &mut QueryBuilderVisitor,
            search_term: &str,
            use_trigram_search: bool,
        ) -> String {
            let search_word_count = fuzzy_word_count(search_term);
            let search_term = sanitize_string_literal(search_term);

            let idx = visitor.ctes.len();
            let key = format!("fts'tag:{search_term}");

            let condition = if use_trigram_search {
                let word_match_condition = if search_word_count > 1 {
                    format!(" AND fuzzy_text_matches('{search_term}', tag.tag_name)")
                } else {
                    String::new()
                };

                format!("'{search_term}' <<% tag.tag_name{word_match_condition}")
            } else {
                format!("lower(tag.tag_name) = lower('{search_term}')")
            };

            let cte = visitor.ctes.entry(key).or_insert_with(|| Cte {
                idx,
                expression: build_tag_search_cte(&format!("tag_fuzzy_cte{idx}"), &condition),
            });

            format!("SELECT tag_key FROM tag_fuzzy_cte{}", cte.idx)
        }

        let search_term = fulltext_node.search_term.split_whitespace().join(" ");
        let use_trigram_search = search_term.chars().filter(|c| !c.is_whitespace()).count() >= 3;

        let base_table_name = self.query_parameters.base_table_name;
        let fulltext_table = scope.get_fulltext_table().unwrap_or("--invalid--");

        let (tag_pks_expression, correlated_tag_predicate) = if let Some(ref tag_cache) =
            self.tag_cache
        {
            let matching_tags = tag_cache.find_fuzzy(&search_term);

            let has_common_tag =
                self.population_estimates
                    .as_ref()
                    .is_some_and(|population_estimates| {
                        matching_tags
                            .iter()
                            .any(|tag| !is_tag_selective(scope, tag, population_estimates))
                    });

            let mut effective_tag_pks: Vec<i64> = matching_tags
                .into_iter()
                .flat_map(|tag| tag.effective_pks())
                .collect();
            effective_tag_pks.sort_unstable();
            effective_tag_pks.dedup();

            // Common tags are checked against individual candidate rows instead of enumerating all matching posts in the fulltext CTE.
            let use_correlated_tag_lookup = has_common_tag && !effective_tag_pks.is_empty();

            let tag_pks_expression = if effective_tag_pks.is_empty() {
                String::from("NULL")
            } else if effective_tag_pks.len() <= TAG_EXPANSION_LIMIT {
                effective_tag_pks.into_iter().join(", ")
            } else {
                apply_tag_fuzzy_match_cte(self, &search_term, use_trigram_search)
            };

            if use_correlated_tag_lookup {
                (
                    None,
                    Some(format!(
                        "EXISTS(SELECT * FROM {base_table_name}_tag WHERE fk_{base_table_name} = {base_table_name}.pk AND fk_tag IN ({tag_pks_expression}))"
                    )),
                )
            } else {
                (Some(tag_pks_expression), None)
            }
        } else {
            (
                Some(apply_tag_fuzzy_match_cte(
                    self,
                    &search_term,
                    use_trigram_search,
                )),
                None,
            )
        };

        let search_term = sanitize_string_literal(&search_term);

        let fulltext_cte_idx = {
            let idx = self.ctes.len();
            let key = format!("fts'match:{base_table_name}:{search_term}");

            self.ctes
                .entry(key)
                .or_insert_with(|| Cte {
                    idx,
                    expression: build_fulltext_match_cte(
                        &format!("fulltext_match_cte{idx}"),
                        base_table_name,
                        fulltext_table,
                        tag_pks_expression.as_deref(),
                        &search_term,
                        use_trigram_search,
                    ),
                })
                .idx
        };

        let fulltext_cte_name = format!("fulltext_match_cte{fulltext_cte_idx}");
        let fulltext_predicate = format!(
            "EXISTS(SELECT * FROM {fulltext_cte_name} WHERE {fulltext_cte_name}.pk = {base_table_name}.pk)"
        );

        if let Some(correlated_tag_predicate) = correlated_tag_predicate {
            self.write_buff(&format!(
                "({correlated_tag_predicate} OR {fulltext_predicate})"
            ));
        } else {
            self.write_buff(&fulltext_predicate);
        }
    }
}

fn build_fulltext_match_cte(
    cte_name: &str,
    base_table_name: &str,
    fulltext_table: &str,
    tag_pks_expression: Option<&str>,
    search_term: &str,
    use_trigram_search: bool,
) -> String {
    let fuzzy_condition = if use_trigram_search {
        let word_match_condition = if fuzzy_word_count(search_term) > 1 {
            format!(" AND fuzzy_text_matches('{search_term}', {fulltext_table}.search_text)")
        } else {
            String::new()
        };

        format!(
            "
            UNION ALL

            SELECT {fulltext_table}.fk_{base_table_name} AS pk
            FROM {fulltext_table}
            WHERE '{search_term}' <<% {fulltext_table}.search_text{word_match_condition}
            "
        )
    } else {
        String::new()
    };

    let tag_condition = if let Some(tag_pks_expression) = tag_pks_expression {
        format!(
            "
            UNION ALL

            SELECT {base_table_name}_tag.fk_{base_table_name} AS pk
            FROM {base_table_name}_tag
            WHERE {base_table_name}_tag.fk_tag IN ({tag_pks_expression})
            "
        )
    } else {
        String::new()
    };

    format!(
        "{cte_name} AS NOT MATERIALIZED (
            SELECT {fulltext_table}.fk_{base_table_name} AS pk
            FROM {fulltext_table}
            WHERE {fulltext_table}.search_vector
                @@ plainto_tsquery('simple', '{search_term}')

            {fuzzy_condition}

            {tag_condition}
        )"
    )
}

fn build_tag_search_cte(cte_name: &str, condition: &str) -> String {
    format!(
        "{cte_name} AS (
            WITH matched_tag AS (
                SELECT pk
                FROM tag
                WHERE {condition}
            )

            SELECT pk AS tag_key
            FROM matched_tag

            UNION

            SELECT tag_alias.fk_target
            FROM matched_tag
            INNER JOIN tag_alias
                ON tag_alias.fk_source = matched_tag.pk

            UNION

            SELECT tag_alias.fk_source
            FROM matched_tag
            INNER JOIN tag_alias
                ON tag_alias.fk_target = matched_tag.pk

            UNION

            SELECT tag_closure_table.fk_child
            FROM matched_tag
            INNER JOIN tag_closure_table
                ON tag_closure_table.fk_parent = matched_tag.pk
        )"
    )
}

#[inline]
pub fn sanitize_string_literal(val: &str) -> String {
    val.replace('\'', "''")
}

#[derive(Clone, Debug)]
pub struct Node<T: NodeType + Send + ?Sized> {
    pub location: Location,
    pub node_type: T,
}

impl<T: NodeType + Send + ?Sized> Node<T> {
    pub fn accept(&mut self, visitor: &mut dyn Visitor, scope: &Scope, log: &mut Log) {
        self.node_type.accept(visitor, scope, log, self.location);
    }
}

impl Node<dyn ExpressionNode> {
    pub fn clone_boxed_node(&self) -> Box<Node<dyn ExpressionNode>> {
        self.node_type.clone_boxed_node(self)
    }
}

pub trait NodeType: Downcast + Debug + Send {
    fn accept(
        &mut self,
        visitor: &mut dyn Visitor,
        scope: &Scope,
        log: &mut Log,
        location: Location,
    );
}

impl_downcast!(NodeType);

#[derive(Debug)]
pub struct QueryNode {
    pub statements: Vec<Box<Node<dyn StatementNode>>>,
}

impl NodeType for QueryNode {
    fn accept(
        &mut self,
        visitor: &mut dyn Visitor,
        scope: &Scope,
        log: &mut Log,
        location: Location,
    ) {
        visitor.visit_query_node(self, scope, log, location);
    }
}

pub trait StatementNode: NodeType + Downcast + Send + Sync {
    /// Return an iterator over the nested expressions inside this expression (e.g. left and right expression in binary expression).
    fn unnest(&self) -> UnnestIter<'_> {
        UnnestIter::Empty
    }
}

impl_downcast!(StatementNode);

#[derive(Debug)]
pub struct ExpressionStatement {
    pub expression_node: Box<Node<dyn ExpressionNode>>,
}

impl NodeType for ExpressionStatement {
    fn accept(
        &mut self,
        visitor: &mut dyn Visitor,
        scope: &Scope,
        log: &mut Log,
        location: Location,
    ) {
        visitor.visit_expression_statement(self, scope, log, location);
    }
}

impl StatementNode for ExpressionStatement {
    fn unnest(&self) -> UnnestIter<'_> {
        UnnestIter::ExpressionStatement {
            expression_statement: self,
            yielded: false,
        }
    }
}

#[derive(Debug)]
pub struct ModifierNode {
    pub identifier: String,
    pub arguments: Vec<Box<Node<dyn ExpressionNode>>>,
}

impl NodeType for ModifierNode {
    fn accept(
        &mut self,
        visitor: &mut dyn Visitor,
        scope: &Scope,
        log: &mut Log,
        location: Location,
    ) {
        visitor.visit_modifier_node(self, scope, log, location);
    }
}

impl StatementNode for ModifierNode {
    fn unnest(&self) -> UnnestIter<'_> {
        UnnestIter::ModifierNode {
            modifier_node: self,
            idx: 0,
        }
    }
}

pub trait ExpressionNode: NodeType + Downcast + Send + Sync {
    fn get_return_type(&self, scope: &Scope) -> Type;

    /// Return an iterator over the nested expressions inside this expression (e.g. left and right expression in binary expression).
    fn unnest(&self) -> UnnestIter<'_> {
        UnnestIter::Empty
    }

    fn clone_boxed_node(&self, node: &Node<dyn ExpressionNode>) -> Box<Node<dyn ExpressionNode>>;

    /// Get row-level dependencies for this expression. For example, [AttributeNode]s have a
    /// [ExpressionDependency::Attribute] dependency on the table they reference, while correlated
    /// lookups such as a [PostTagNode] or [FulltextNode] check if a result exists for the given row.
    /// Static expressions such as constants and uncorrelated lookups like `.find_user()` do not have
    /// row-level dependencies.
    fn dependencies(&self, scope: &Scope) -> HashSet<ExpressionDependency>;

    /// Static means "does not vary with the current row".
    ///
    /// This includes literals, variables and uncorrelated lookups such as `.find_user()`.
    fn is_static(&self, scope: &Scope) -> bool {
        self.dependencies(scope).is_empty()
    }

    /// Returns `true` if this expression compiles to a potentially expensive SQL query. For example,
    /// this is the case for OR conditions across different tables, meaning postgres cannot use a
    /// BitmapOr to combine indexes and must test all rows.
    ///
    /// Leaf nodes are cheap by default. Composite nodes override this where their operation can
    /// introduce an expensive execution shape.
    fn is_expensive(&self, _scope: &Scope) -> bool {
        false
    }

    /// Returns `true` when this expression is suitable for producing a candidate set during OR expansion.
    /// This is done to avoid creating an UNION ALL candidate set for expressions that are not selective
    /// and would return a massive candidate set.
    fn is_candidate_selective(&self, _scope: &Scope) -> bool {
        false
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ExpressionDependency {
    /// Direct access through an AttributeNode.The value is Attribute.table.
    Attribute(&'static str),

    /// Correlated lookup to a tag CTE by a [PostTagNode].
    PostTag,

    /// Correlated lookup to a Fulltext CTE by a [FulltextNode].
    Fulltext,

    /// Correlated lookup performed by `.shared_with_group()`.
    SharedWithGroup,
}

/// Returns true only if all row dependencies are ordinary attribute reads
/// from the same table.
///
/// Empty dependencies are also true: a static expression is trivially
/// compatible with a single-table expression.
fn dependencies_use_single_direct_table(dependencies: &HashSet<ExpressionDependency>) -> bool {
    let mut table = None;

    for dependency in dependencies {
        match dependency {
            ExpressionDependency::Attribute(dependency_table) => match table {
                None => table = Some(*dependency_table),

                Some(table) if table == *dependency_table => {}

                Some(_) => return false,
            },

            // A correlated lookup cannot participate in a normal BitmapOr against another expression.
            ExpressionDependency::PostTag
            | ExpressionDependency::Fulltext
            | ExpressionDependency::SharedWithGroup => {
                return false;
            }
        }
    }

    true
}

pub fn combine_expressions(
    left: Box<Node<dyn ExpressionNode>>,
    right: Box<Node<dyn ExpressionNode>>,
    op: Operator,
) -> Box<Node<dyn ExpressionNode>> {
    Box::new(Node {
        location: Location {
            start: left.location.start,
            end: right.location.end,
        },
        node_type: BinaryExpressionNode { left, op, right },
    })
}

impl_downcast!(ExpressionNode);

pub enum UnnestIter<'a> {
    BinaryExpression {
        binary_expression_node: &'a BinaryExpressionNode,
        yielded_left: bool,
        yielded_right: bool,
    },
    Empty,
    ExpressionStatement {
        expression_statement: &'a ExpressionStatement,
        yielded: bool,
    },
    FunctionCallNode {
        function_call_node: &'a FunctionCallNode,
        idx: usize,
    },
    ModifierNode {
        modifier_node: &'a ModifierNode,
        idx: usize,
    },
    UnaryExpression {
        unary_expression_node: &'a UnaryExpressionNode,
        yielded: bool,
    },
}

impl<'a> Iterator for UnnestIter<'a> {
    type Item = &'a Box<Node<dyn ExpressionNode>>;

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::BinaryExpression {
                binary_expression_node,
                yielded_left,
                yielded_right,
            } => {
                if !*yielded_left {
                    *yielded_left = true;
                    Some(&binary_expression_node.left)
                } else if !*yielded_right {
                    *yielded_right = true;
                    Some(&binary_expression_node.right)
                } else {
                    None
                }
            }
            Self::Empty => None,
            Self::ExpressionStatement {
                expression_statement,
                yielded,
            } => {
                if !*yielded {
                    *yielded = true;
                    Some(&expression_statement.expression_node)
                } else {
                    None
                }
            }
            Self::FunctionCallNode {
                function_call_node,
                idx,
            } => {
                if *idx < function_call_node.arguments.len() {
                    let argument_expr = &function_call_node.arguments[*idx];
                    *idx += 1;
                    Some(argument_expr)
                } else {
                    None
                }
            }
            Self::ModifierNode { modifier_node, idx } => {
                if *idx < modifier_node.arguments.len() {
                    let argument_expr = &modifier_node.arguments[*idx];
                    *idx += 1;
                    Some(argument_expr)
                } else {
                    None
                }
            }
            Self::UnaryExpression {
                unary_expression_node,
                yielded,
            } => {
                if !*yielded {
                    *yielded = true;
                    Some(&unary_expression_node.operand)
                } else {
                    None
                }
            }
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub struct PostTagNode {
    pub identifier: String,
}

impl NodeType for PostTagNode {
    fn accept(
        &mut self,
        visitor: &mut dyn Visitor,
        scope: &Scope,
        log: &mut Log,
        location: Location,
    ) {
        visitor.visit_post_tag_node(self, scope, log, location);
    }
}

impl ExpressionNode for PostTagNode {
    fn get_return_type(&self, _scope: &Scope) -> Type {
        Type::Boolean
    }

    fn clone_boxed_node(&self, node: &Node<dyn ExpressionNode>) -> Box<Node<dyn ExpressionNode>> {
        Box::new(Node {
            location: node.location,
            node_type: PostTagNode {
                identifier: self.identifier.clone(),
            },
        })
    }

    fn dependencies(&self, _scope: &Scope) -> HashSet<ExpressionDependency> {
        HashSet::from([ExpressionDependency::PostTag])
    }

    fn is_candidate_selective(&self, scope: &Scope) -> bool {
        let tag_cache = tag::cache::snapshot();
        let cached_tag = tag_cache.get_by_name(&self.identifier);
        if let Some(cached_tag) = cached_tag {
            let population_estimates = tag::cache::population_estimates();
            is_tag_selective(scope, &cached_tag, &population_estimates)
        } else {
            true
        }
    }
}

fn is_tag_selective(
    scope: &Scope,
    cached_tag: &CachedTag,
    population_estimates: &PopulationEstimates,
) -> bool {
    const COMMON_TAG_THRESHOLD: f64 = 0.05;

    fn is_count_selective(total_count: Option<i64>, matching_count: i64) -> bool {
        if let Some(total_count) = total_count
            && total_count > 0
        {
            (matching_count as f64) / (total_count as f64) < COMMON_TAG_THRESHOLD
        } else {
            true
        }
    }

    match scope {
        Scope::Post | Scope::TagAutoMatchPost | Scope::CollectionItem { .. } => {
            is_count_selective(population_estimates.posts, cached_tag.matching_post_count)
        }
        Scope::Collection | Scope::TagAutoMatchCollection => is_count_selective(
            population_estimates.post_collections,
            cached_tag.matching_post_collection_count,
        ),
        Scope::UserGroup => is_count_selective(
            population_estimates.user_groups,
            cached_tag.matching_user_group_count,
        ),
        Scope::Global => true,
    }
}

fn should_use_pk_array(
    scope: &Scope,
    cached_tag: &CachedTag,
    population_estimates: &PopulationEstimates,
) -> bool {
    const MAX_ARRAY_MATCHING_ENTITIES: i64 = 50_000;

    let matching_count = match scope {
        Scope::Post | Scope::TagAutoMatchPost | Scope::CollectionItem { .. } => {
            cached_tag.matching_post_count
        }
        Scope::Collection | Scope::TagAutoMatchCollection => {
            cached_tag.matching_post_collection_count
        }
        Scope::UserGroup => cached_tag.matching_user_group_count,
        Scope::Global => return false,
    };

    is_tag_selective(scope, cached_tag, population_estimates)
        && (0..=MAX_ARRAY_MATCHING_ENTITIES).contains(&matching_count)
}

#[derive(Debug, PartialEq, Eq)]
pub struct AttributeNode {
    pub identifier: String,
}

impl NodeType for AttributeNode {
    fn accept(
        &mut self,
        visitor: &mut dyn Visitor,
        scope: &Scope,
        log: &mut Log,
        location: Location,
    ) {
        visitor.visit_attribute_node(self, scope, log, location);
    }
}

impl ExpressionNode for AttributeNode {
    fn get_return_type(&self, scope: &Scope) -> Type {
        let identifier: &str = &self.identifier;
        if let Some(attribute) = scope.get_attributes().get(identifier) {
            attribute.return_type
        } else {
            Type::Void
        }
    }

    fn clone_boxed_node(&self, node: &Node<dyn ExpressionNode>) -> Box<Node<dyn ExpressionNode>> {
        Box::new(Node {
            location: node.location,
            node_type: AttributeNode {
                identifier: self.identifier.clone(),
            },
        })
    }

    fn dependencies(&self, scope: &Scope) -> HashSet<ExpressionDependency> {
        let identifier: &str = &self.identifier;
        if let Some(attribute) = scope.get_attributes().get(identifier) {
            HashSet::from([ExpressionDependency::Attribute(attribute.table)])
        } else {
            HashSet::new()
        }
    }
}

#[derive(Debug)]
pub struct FunctionCallNode {
    pub identifier: String,
    pub arguments: Vec<Box<Node<dyn ExpressionNode>>>,
}

impl NodeType for FunctionCallNode {
    fn accept(
        &mut self,
        visitor: &mut dyn Visitor,
        scope: &Scope,
        log: &mut Log,
        location: Location,
    ) {
        visitor.visit_function_call_node(self, scope, log, location);
    }
}

impl ExpressionNode for FunctionCallNode {
    fn get_return_type(&self, scope: &Scope) -> Type {
        let identifier: &str = &self.identifier;
        if let Some(function) = scope.get_functions().get(identifier) {
            function.return_type
        } else {
            Type::Void
        }
    }

    fn unnest(&self) -> UnnestIter<'_> {
        UnnestIter::FunctionCallNode {
            function_call_node: self,
            idx: 0,
        }
    }

    fn clone_boxed_node(&self, node: &Node<dyn ExpressionNode>) -> Box<Node<dyn ExpressionNode>> {
        Box::new(Node {
            location: node.location,
            node_type: FunctionCallNode {
                identifier: self.identifier.clone(),
                arguments: self
                    .arguments
                    .iter()
                    .map(|arg| arg.clone_boxed_node())
                    .collect(),
            },
        })
    }

    fn dependencies(&self, scope: &Scope) -> HashSet<ExpressionDependency> {
        let identifier: &str = &self.identifier;
        let mut dependencies = if let Some(function) = scope.get_functions().get(identifier) {
            function.intrinsic_dependencies.clone()
        } else {
            HashSet::new()
        };

        for argument in self.arguments.iter() {
            dependencies.extend(argument.node_type.dependencies(scope));
        }

        dependencies
    }

    fn is_expensive(&self, scope: &Scope) -> bool {
        // A function doesn't become expensive merely because it's correlated.
        // shared_with_group() by itself is fine.
        //
        // But an already-expensive argument remains expensive.
        self.arguments
            .iter()
            .any(|argument| argument.node_type.is_expensive(scope))
    }

    fn is_candidate_selective(&self, _scope: &Scope) -> bool {
        match self.identifier.as_str() {
            // Can safely assume a post being shared with a group is a selective condition.
            // It's unlikely in practice for a significant % of posts to be shared with the same group.
            "shared_with_group" => true,

            // This has an ILIKE '%value%' precondition before the regex.
            // Only treat a literal value as candidate-selective if that
            // precondition contains a usable trigram.
            "delimited_string_contains" => self
                .arguments
                .get(1)
                .and_then(|argument| argument.node_type.downcast_ref::<StringLiteralNode>())
                .is_some_and(|literal| fuzzy_equal_pattern_has_trigram(&literal.val)),

            _ => false,
        }
    }
}

#[derive(Debug)]
pub struct BinaryExpressionNode {
    pub left: Box<Node<dyn ExpressionNode>>,
    pub op: Operator,
    pub right: Box<Node<dyn ExpressionNode>>,
}

impl BinaryExpressionNode {
    /// Returns `true` if this OR expression has branches with incompatible access paths by having
    /// expressions with different dependent tables, making cheap BitmapOr query plans impossible.
    fn is_expensive_or_expression(&self, scope: &Scope) -> bool {
        if self.op != Operator::Or {
            return false;
        }

        !dependencies_use_single_direct_table(&self.dependencies(scope))
    }

    /// Returns `true` if this is [BinaryExpressionNode::is_expensive_or_expression] and neither side
    /// is a static expression. A static boolean expression would produce no candidates or the entire
    /// table, depending on whether it folds to `OR FALSE` or `OR TRUE`. Furthermore, only returns
    /// `true` if we can assume that both sides produce a selective candidate set.
    fn should_expand_or(&self, scope: &Scope) -> bool {
        self.is_expensive_or_expression(scope)
            && !self.left.node_type.is_static(scope)
            && !self.right.node_type.is_static(scope)
            && self.left.node_type.is_candidate_selective(scope)
            && self.right.node_type.is_candidate_selective(scope)
    }
}

impl NodeType for BinaryExpressionNode {
    fn accept(
        &mut self,
        visitor: &mut dyn Visitor,
        scope: &Scope,
        log: &mut Log,
        location: Location,
    ) {
        visitor.visit_binary_expression_node(self, scope, log, location);
    }
}

impl ExpressionNode for BinaryExpressionNode {
    fn get_return_type(&self, scope: &Scope) -> Type {
        self.op
            .accepts_binary_expression(
                self.left.node_type.get_return_type(scope),
                self.right.node_type.get_return_type(scope),
            )
            .unwrap_or(Type::Void)
    }

    fn unnest(&self) -> UnnestIter<'_> {
        UnnestIter::BinaryExpression {
            binary_expression_node: self,
            yielded_left: false,
            yielded_right: false,
        }
    }

    fn clone_boxed_node(&self, node: &Node<dyn ExpressionNode>) -> Box<Node<dyn ExpressionNode>> {
        Box::new(Node {
            location: node.location,
            node_type: BinaryExpressionNode {
                left: self.left.clone_boxed_node(),
                op: self.op,
                right: self.right.clone_boxed_node(),
            },
        })
    }

    fn dependencies(&self, scope: &Scope) -> HashSet<ExpressionDependency> {
        let mut dependencies = self.left.node_type.dependencies(scope);

        dependencies.extend(self.right.node_type.dependencies(scope));

        dependencies
    }

    fn is_expensive(&self, scope: &Scope) -> bool {
        let left_expensive = self.left.node_type.is_expensive(scope);
        let right_expensive = self.right.node_type.is_expensive(scope);

        if left_expensive || right_expensive {
            return true;
        }

        let left_static = self.left.node_type.is_static(scope);
        let right_static = self.right.node_type.is_static(scope);

        match self.op {
            Operator::FuzzyMatch | Operator::FuzzyEqual => {
                // Fuzzy operators are asymmetric: the search/pattern operand on the
                // right must be row-independent for the left-side attribute index to
                // be useful.
                !right_static
            }

            Operator::Equal | Operator::Unequal => {
                // Static-vs-row is fine.
                if left_static || right_static {
                    return false;
                }

                // Row-vs-row equality is considered normal if all direct
                // dependencies belong to one table.
                //
                // @title = @description -> normal
                // @title = @artist      -> expensive
                !dependencies_use_single_direct_table(&self.dependencies(scope))
            }

            Operator::Or => {
                if left_static || right_static {
                    false
                } else {
                    // An incompatible OR is only still expensive if we cannot
                    // lower it into the candidate UNION ALL representation.
                    self.is_expensive_or_expression(scope) && !self.should_expand_or(scope)
                }
            }

            _ => false,
        }
    }

    fn is_candidate_selective(&self, scope: &Scope) -> bool {
        let left_static = self.left.node_type.is_static(scope);
        let right_static = self.right.node_type.is_static(scope);

        match self.op {
            Operator::Equal => {
                // IS NULL is generally broad and cannot be assumed to be selective without statistics.
                if is_null_literal(&self.left) || is_null_literal(&self.right) {
                    return false;
                }

                // Equality against a row-independent value is generally a good indexed candidate source.
                //
                // Row-vs-row equality can't be known to be selective without statistics.
                //
                // Static-vs-static equality matches all or none, let postgres optimize it.
                left_static ^ right_static
            }

            Operator::Unequal => {
                // != and IS NOT NULL are generally broad predicates.
                false
            }

            Operator::FuzzyEqual => {
                if !right_static {
                    return false;
                }

                self.right
                    .node_type
                    .downcast_ref::<StringLiteralNode>()
                    .is_some_and(|literal| fuzzy_equal_pattern_has_trigram(&literal.val))
            }

            Operator::FuzzyMatch => {
                if !right_static {
                    return false;
                }

                self.right
                    .node_type
                    .downcast_ref::<StringLiteralNode>()
                    .is_some_and(|literal| fuzzy_match_term_is_selective(&literal.val))
            }

            Operator::And => {
                // An AND node is selective if one of the conditions is selective.
                self.left.node_type.is_candidate_selective(scope)
                    || self.right.node_type.is_candidate_selective(scope)
            }

            Operator::Or => {
                // If an OR survives as one candidate branch, every alternative needs to be suitable;
                // one broad alternative dominates the candidate set.
                self.left.node_type.is_candidate_selective(scope)
                    && self.right.node_type.is_candidate_selective(scope)
            }

            // Range comparisons can't be determined to be selective without statistics.
            Operator::Less | Operator::LessEqual | Operator::Greater | Operator::GreaterEqual => {
                false
            }

            // Arithmetic expressions aren't useful Boolean candidate roots by themselves.
            Operator::Plus
            | Operator::Minus
            | Operator::Times
            | Operator::Divide
            | Operator::Modulo
            | Operator::Not => false,
        }
    }
}

fn write_or_expansion_branches(
    visitor: &mut QueryBuilderVisitor,
    node: &mut Node<dyn ExpressionNode>,
    scope: &Scope,
    log: &mut Log,
    branches: &mut Vec<String>,
) {
    let should_flatten = node
        .node_type
        .downcast_ref::<BinaryExpressionNode>()
        .is_some_and(|binary_node| binary_node.should_expand_or(scope));

    if should_flatten {
        let binary_node = node
            .node_type
            .downcast_mut::<BinaryExpressionNode>()
            .unwrap();

        write_or_expansion_branches(visitor, &mut binary_node.left, scope, log, branches);
        write_or_expansion_branches(visitor, &mut binary_node.right, scope, log, branches);
    } else {
        branches.push(visitor.build_or_candidate_branch(node, scope, log));
    }
}

#[derive(Debug, PartialEq, Eq)]
pub struct IntegerLiteralNode {
    pub val: i32,
}

impl NodeType for IntegerLiteralNode {
    fn accept(
        &mut self,
        visitor: &mut dyn Visitor,
        _scope: &Scope,
        log: &mut Log,
        location: Location,
    ) {
        visitor.visit_integer_literal_node(self, log, location);
    }
}

impl ExpressionNode for IntegerLiteralNode {
    fn get_return_type(&self, _scope: &Scope) -> Type {
        Type::Number
    }

    fn clone_boxed_node(&self, node: &Node<dyn ExpressionNode>) -> Box<Node<dyn ExpressionNode>> {
        Box::new(Node {
            location: node.location,
            node_type: IntegerLiteralNode { val: self.val },
        })
    }

    fn dependencies(&self, _scope: &Scope) -> HashSet<ExpressionDependency> {
        HashSet::new()
    }
}

#[derive(Debug, PartialEq, Eq)]
pub struct StringLiteralNode {
    pub val: String,
}

impl NodeType for StringLiteralNode {
    fn accept(
        &mut self,
        visitor: &mut dyn Visitor,
        _scope: &Scope,
        log: &mut Log,
        location: Location,
    ) {
        visitor.visit_string_literal_node(self, log, location);
    }
}

impl ExpressionNode for StringLiteralNode {
    fn get_return_type(&self, _scope: &Scope) -> Type {
        Type::String
    }

    fn clone_boxed_node(&self, node: &Node<dyn ExpressionNode>) -> Box<Node<dyn ExpressionNode>> {
        Box::new(Node {
            location: node.location,
            node_type: StringLiteralNode {
                val: self.val.clone(),
            },
        })
    }

    fn dependencies(&self, _scope: &Scope) -> HashSet<ExpressionDependency> {
        HashSet::new()
    }
}

#[derive(Debug, PartialEq, Eq)]
pub struct BooleanLiteralNode {
    pub val: bool,
}

impl NodeType for BooleanLiteralNode {
    fn accept(
        &mut self,
        visitor: &mut dyn Visitor,
        _scope: &Scope,
        log: &mut Log,
        location: Location,
    ) {
        visitor.visit_boolean_literal_node(self, log, location);
    }
}

impl ExpressionNode for BooleanLiteralNode {
    fn get_return_type(&self, _scope: &Scope) -> Type {
        Type::Boolean
    }

    fn clone_boxed_node(&self, node: &Node<dyn ExpressionNode>) -> Box<Node<dyn ExpressionNode>> {
        Box::new(Node {
            location: node.location,
            node_type: BooleanLiteralNode { val: self.val },
        })
    }

    fn dependencies(&self, _scope: &Scope) -> HashSet<ExpressionDependency> {
        HashSet::new()
    }
}

#[derive(Debug, PartialEq, Eq)]
pub struct NullLiteralNode {}

impl NodeType for NullLiteralNode {
    fn accept(
        &mut self,
        visitor: &mut dyn Visitor,
        _scope: &Scope,
        log: &mut Log,
        location: Location,
    ) {
        visitor.visit_null_literal_node(self, log, location);
    }
}

impl ExpressionNode for NullLiteralNode {
    fn get_return_type(&self, _scope: &Scope) -> Type {
        Type::Null
    }

    fn clone_boxed_node(&self, node: &Node<dyn ExpressionNode>) -> Box<Node<dyn ExpressionNode>> {
        Box::new(Node {
            location: node.location,
            node_type: NullLiteralNode {},
        })
    }

    fn dependencies(&self, _scope: &Scope) -> HashSet<ExpressionDependency> {
        HashSet::new()
    }
}

fn is_null_literal(node: &Node<dyn ExpressionNode>) -> bool {
    node.node_type.downcast_ref::<NullLiteralNode>().is_some()
}

#[derive(Debug)]
pub struct UnaryExpressionNode {
    pub op: Operator,
    pub operand: Box<Node<dyn ExpressionNode>>,
}

impl NodeType for UnaryExpressionNode {
    fn accept(
        &mut self,
        visitor: &mut dyn Visitor,
        scope: &Scope,
        log: &mut Log,
        location: Location,
    ) {
        visitor.visit_unary_expression_node(self, scope, log, location);
    }
}

impl ExpressionNode for UnaryExpressionNode {
    fn get_return_type(&self, scope: &Scope) -> Type {
        self.op
            .accepts_unary_expression(self.operand.node_type.get_return_type(scope))
            .unwrap_or(Type::Void)
    }

    fn unnest(&self) -> UnnestIter<'_> {
        UnnestIter::UnaryExpression {
            unary_expression_node: self,
            yielded: false,
        }
    }

    fn clone_boxed_node(&self, node: &Node<dyn ExpressionNode>) -> Box<Node<dyn ExpressionNode>> {
        Box::new(Node {
            location: node.location,
            node_type: UnaryExpressionNode {
                op: self.op,
                operand: self.operand.clone_boxed_node(),
            },
        })
    }

    fn dependencies(&self, scope: &Scope) -> HashSet<ExpressionDependency> {
        self.operand.node_type.dependencies(scope)
    }

    /// `NOT()` expression nodes are never expanded as that would change boolean inversion semantics
    /// for null values, therefore they remain expensive. See [QueryBuilderVisitor::visit_unary_expression_node]
    fn is_expensive(&self, scope: &Scope) -> bool {
        self.operand.node_type.is_expensive(scope)
            || (self.op == Operator::Not && contains_expandable_or(&self.operand, scope))
    }
}

fn contains_expandable_or(node: &Node<dyn ExpressionNode>, scope: &Scope) -> bool {
    if let Some(binary) = node.node_type.downcast_ref::<BinaryExpressionNode>()
        && binary.should_expand_or(scope)
    {
        return true;
    }

    node.node_type
        .unnest()
        .any(|nested| contains_expandable_or(nested, scope))
}

#[derive(Debug, PartialEq, Eq)]
pub struct VariableNode {
    pub identifier: String,
}

impl NodeType for VariableNode {
    fn accept(
        &mut self,
        visitor: &mut dyn Visitor,
        scope: &Scope,
        log: &mut Log,
        location: Location,
    ) {
        visitor.visit_variable_node(self, scope, log, location);
    }
}

impl ExpressionNode for VariableNode {
    fn get_return_type(&self, scope: &Scope) -> Type {
        let identifier: &str = &self.identifier;
        if let Some(variable) = scope.get_variables().get(identifier) {
            variable.return_type
        } else {
            Type::Void
        }
    }

    fn clone_boxed_node(&self, node: &Node<dyn ExpressionNode>) -> Box<Node<dyn ExpressionNode>> {
        Box::new(Node {
            location: node.location,
            node_type: VariableNode {
                identifier: self.identifier.clone(),
            },
        })
    }

    fn dependencies(&self, _scope: &Scope) -> HashSet<ExpressionDependency> {
        HashSet::new()
    }
}

#[derive(Debug, PartialEq, Eq)]
pub struct FulltextNode {
    pub search_term: String,
}

impl NodeType for FulltextNode {
    fn accept(
        &mut self,
        visitor: &mut dyn Visitor,
        scope: &Scope,
        log: &mut Log,
        location: Location,
    ) {
        visitor.visit_fulltext_node(self, scope, log, location);
    }
}

impl ExpressionNode for FulltextNode {
    fn get_return_type(&self, _scope: &Scope) -> Type {
        Type::Boolean
    }

    fn clone_boxed_node(&self, node: &Node<dyn ExpressionNode>) -> Box<Node<dyn ExpressionNode>> {
        Box::new(Node {
            location: node.location,
            node_type: FulltextNode {
                search_term: self.search_term.clone(),
            },
        })
    }

    fn dependencies(&self, _scope: &Scope) -> HashSet<ExpressionDependency> {
        HashSet::from([ExpressionDependency::Fulltext])
    }

    fn is_candidate_selective(&self, _scope: &Scope) -> bool {
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::query::AccessFilter;

    enum TestExpression<'a> {
        ExactTag(&'a str),
        Fulltext(&'a str),
    }

    // Render directly using a local snapshot.
    // ExactTag identifiers must already be lowercase, as the lexer
    // normally performs that normalization.
    fn render(
        cache: Arc<TagCacheSnapshot>,
        expression: TestExpression<'_>,
    ) -> (String, Vec<String>) {
        let mut parameters = QueryParameters {
            pagination: None,
            ordering: Vec::new(),
            constriction: None,
            variables: HashMap::new(),
            shuffle: false,
            writable_only: false,
            base_table_name: "post",
            select_statements: Vec::new(),
            join_statements: Vec::new(),
            fallback_orderings: Vec::new(),
            from_table_override: None,
            predefined_where_conditions: None,
            include_full_count: false,
            privileged: true,
            access_filter: AccessFilter::All,
            share_link: None,
            enable_tag_cache: true,
            get_secure_query_condition: |_, _, _| None,
            encountered_tables: HashSet::new(),
        };

        let mut visitor = QueryBuilderVisitor::new(&mut parameters);
        visitor.tag_cache = Some(cache);
        visitor.buffer = Some(String::new());

        let mut log = Log::default();

        match expression {
            TestExpression::ExactTag(name) => {
                visitor.visit_post_tag_node(
                    &mut PostTagNode {
                        identifier: name.to_owned(),
                    },
                    &Scope::Post,
                    &mut log,
                    Location::default(),
                );
            }
            TestExpression::Fulltext(search_term) => {
                visitor.visit_fulltext_node(
                    &mut FulltextNode {
                        search_term: search_term.to_owned(),
                    },
                    &Scope::Post,
                    &mut log,
                    Location::default(),
                );
            }
        }

        assert!(log.errors.is_empty());

        let sql = visitor.buffer.take().unwrap();
        let ctes = visitor
            .ctes
            .into_values()
            .sorted_by_key(|cte| cte.idx)
            .map(|cte| cte.expression)
            .collect();

        (sql, ctes)
    }

    fn cache(rows: Vec<(i64, String, Vec<i64>)>) -> Arc<TagCacheSnapshot> {
        Arc::new(TagCacheSnapshot::for_tests(rows))
    }

    fn expanded_cache(effective_count: usize) -> Arc<TagCacheSnapshot> {
        assert!(effective_count >= 1);

        let related = (1_000..1_000 + (effective_count - 1) as i64).collect();

        cache(vec![(42, "Audio".to_owned(), related)])
    }

    #[test]
    fn exact_tag_with_apostrophe_uses_cache_before_sql_escaping() {
        let snapshot = cache(vec![(7, "Bob's Music".to_owned(), vec![11])]);

        // Identifier is already normalized by the lexer.
        let (sql, ctes) = render(snapshot, TestExpression::ExactTag("bob's music"));

        assert!(sql.contains("fk_tag IN(7, 11)"), "{sql}");
        assert!(ctes.is_empty());
    }

    #[test]
    fn unknown_exact_tag_fallback_escapes_apostrophes() {
        let (sql, ctes) = render(cache(vec![]), TestExpression::ExactTag("bob's music"));

        assert!(sql.contains("SELECT tag_key FROM tag_cte0"), "{sql}");
        assert_eq!(ctes.len(), 1);
        assert!(ctes[0].contains("lower(tag.tag_name) = 'bob''s music'"));
    }

    #[test]
    fn exact_tag_expands_up_to_and_including_128_ids() {
        let (sql, ctes) = render(expanded_cache(128), TestExpression::ExactTag("audio"));

        assert!(sql.contains("fk_tag IN(42, 1000, "), "{sql}");
        assert!(sql.contains("1126)"), "{sql}");
        assert!(ctes.is_empty());
    }

    #[test]
    fn exact_tag_over_128_ids_uses_fallback_cte() {
        let (sql, ctes) = render(expanded_cache(129), TestExpression::ExactTag("audio"));

        assert!(
            sql.contains("fk_tag IN(SELECT tag_key FROM tag_cte0)"),
            "{sql}"
        );
        assert_eq!(ctes.len(), 1);
        assert!(ctes[0].contains("lower(tag.tag_name) = 'audio'"));
    }

    #[test]
    fn unmatched_fulltext_term_keeps_content_search_without_tag_lookup() {
        let (_, ctes) = render(cache(vec![]), TestExpression::Fulltext("notfound"));

        assert_eq!(ctes.len(), 1);
        assert!(ctes[0].contains("fk_tag IN (NULL)"));
        assert!(ctes[0].contains("plainto_tsquery('simple', 'notfound')"));
        assert!(!ctes[0].contains("SELECT pk FROM tag"));
    }

    #[test]
    fn fulltext_apostrophe_is_escaped_in_all_sql_branches() {
        let (_, ctes) = render(cache(vec![]), TestExpression::Fulltext("Bob's Music"));

        assert_eq!(ctes.len(), 1);
        assert!(ctes[0].contains("'Bob''s Music'"));
        assert!(!ctes[0].contains("'Bob's Music'"));
    }

    #[test]
    fn multiword_fuzzy_fulltext_adds_word_matching_filter() {
        let (_, ctes) = render(cache(vec![]), TestExpression::Fulltext("linkin park numb"));

        assert_eq!(ctes.len(), 1);
        assert!(ctes[0].contains(
            "'linkin park numb' <<% post_search_index.search_text AND fuzzy_text_matches('linkin park numb', post_search_index.search_text)"
        ));
    }

    #[test]
    fn single_word_fuzzy_fulltext_does_not_use_word_matching_filter() {
        let (_, ctes) = render(cache(vec![]), TestExpression::Fulltext("audi"));

        assert_eq!(ctes.len(), 1);
        assert!(ctes[0].contains("'audi' <<% post_search_index.search_text"));
        assert!(!ctes[0].contains("fuzzy_text_matches("));
    }

    #[test]
    fn fuzzy_fulltext_expands_cached_matches_and_relations() {
        let snapshot = cache(vec![(7, "Audio".to_owned(), vec![9, 8, 8])]);

        let (_, ctes) = render(snapshot, TestExpression::Fulltext("audi"));

        assert_eq!(ctes.len(), 1);
        assert!(ctes[0].contains("fk_tag IN (7, 8, 9)"));
        assert!(!ctes[0].contains("tag_fuzzy_cte"));
    }

    #[test]
    fn multiword_fuzzy_fulltext_tag_fallback_adds_word_matching_filter() {
        let related = (1_000..1_128).collect();
        let snapshot = cache(vec![(42, "Family Guy Star Wars".to_owned(), related)]);

        let (_, ctes) = render(snapshot, TestExpression::Fulltext("family guy star wars"));

        assert_eq!(ctes.len(), 2);
        assert!(ctes.iter().any(|cte| cte.contains(
            "'family guy star wars' <<% tag.tag_name \
         AND fuzzy_text_matches('family guy star wars', tag.tag_name)"
        )));
    }

    #[test]
    fn fuzzy_fulltext_over_128_effective_ids_uses_fallback_cte() {
        let (_, ctes) = render(expanded_cache(129), TestExpression::Fulltext("audi"));

        assert_eq!(ctes.len(), 2);
        assert!(
            ctes.iter()
                .any(|cte| cte.contains("'audi' <<% tag.tag_name"))
        );
        assert!(
            ctes.iter()
                .any(|cte| cte.contains("SELECT tag_key FROM tag_fuzzy_cte0"))
        );
        assert!(ctes.iter().all(|cte| !cte.contains("fuzzy_text_matches(")));
    }

    #[test]
    fn tag_selectivity_respects_scope_and_threshold() {
        let tag = Arc::new(CachedTag {
            pk: 1,
            tag_name: "audio".to_owned(),
            matching_post_count: 50,
            matching_post_collection_count: 49,
            matching_user_group_count: 0,
            related_tag_pks: Box::new([]),
        });

        let estimates = Arc::new(PopulationEstimates {
            posts: Some(1000),
            post_collections: Some(1000),
            user_groups: None,
        });

        // Exactly 5% is common.
        assert!(!is_tag_selective(&Scope::Post, &tag, &estimates));

        // Just below 5% is selective.
        assert!(is_tag_selective(&Scope::Collection, &tag, &estimates));

        // Missing statistics retain the conservative fallback.
        assert!(is_tag_selective(&Scope::UserGroup, &tag, &estimates));
    }

    #[test]
    fn short_fulltext_search_is_case_insensitive_without_tag_cache() {
        use crate::query::compiler::{Junction, compile_ast, compile_conditions};
        use crate::query::{QueryParametersFilter, prepare_query_parameters};

        let query = r#"~"AI""#;

        // Verify that the lexer/parser preserves the case of string tokens.
        let mut log = Log::default();
        let ast = compile_ast(query.to_owned(), &mut log, true).unwrap();

        let statement = ast.node_type.statements[0]
            .node_type
            .downcast_ref::<ExpressionStatement>()
            .unwrap();

        let fulltext_node = statement
            .expression_node
            .node_type
            .downcast_ref::<FulltextNode>()
            .unwrap();

        assert_eq!(fulltext_node.search_term, "AI");

        // Compile the original query without using the tag cache.
        let mut parameters =
            prepare_query_parameters(&QueryParametersFilter::default(), &None, &Scope::Post)
                .unwrap();
        parameters.enable_tag_cache = false;

        let sql = compile_conditions(
            vec![query.to_owned()],
            Junction::And,
            parameters,
            &Scope::Post,
            &None,
        )
        .unwrap();

        assert!(sql.contains("lower(tag.tag_name) = lower('AI')"), "{sql}");
        assert!(sql.contains("SELECT tag_key FROM tag_fuzzy_cte0"), "{sql}");
    }

    #[test]
    fn multiword_fuzzy_fulltext_excludes_partial_tag_matches() {
        let snapshot = cache(vec![
            (151, "Aston Martin".to_owned(), vec![]),
            (875, "Martin O'Donnell".to_owned(), vec![]),
        ]);

        let (_, ctes) = render(snapshot, TestExpression::Fulltext("aston martin"));

        assert_eq!(ctes.len(), 1);
        assert!(ctes[0].contains("fk_tag IN (151)"));
        assert!(!ctes[0].contains("875"));
    }
}
