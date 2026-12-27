//! Expression parser and evaluator for filter expressions.
//!
//! Supports expressions like:
//! - `score > 90`
//! - `name == 'Alice'`
//! - `score > 90 AND name != 'Bob'`
//! - `(age >= 18) OR (has_permission == true)`
//! - `value IS NULL`
//! - `value IS NOT NULL`

use crate::column::{ColumnType, ColumnValue};
use std::collections::HashMap;

/// Deepest nesting of parentheses and NOTs that `parse_expr` accepts. Each
/// level recurses in the parser, so unbounded input would overflow the stack.
pub const MAX_EXPR_NESTING: usize = 128;

/// A parsed expression that can be evaluated against a row.
#[derive(Debug, Clone)]
pub enum Expr {
    /// Compare column to a literal value
    Compare {
        column: String,
        op: CompareOp,
        value: LiteralValue,
    },
    /// Check if column is NULL
    IsNull { column: String },
    /// Check if column is NOT NULL
    IsNotNull { column: String },
    /// Logical AND of two expressions
    And(Box<Expr>, Box<Expr>),
    /// Logical OR of two expressions
    Or(Box<Expr>, Box<Expr>),
    /// Logical NOT of an expression
    Not(Box<Expr>),
}

/// Comparison operators
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum CompareOp {
    Eq, // ==
    Ne, // !=
    Lt, // <
    Le, // <=
    Gt, // >
    Ge, // >=
}

/// Literal values that can appear in expressions
#[derive(Debug, Clone)]
pub enum LiteralValue {
    Int(i64),
    Float(f64),
    String(String),
    Bool(bool),
    Null,
}

/// Token types for lexing
#[derive(Debug, Clone, PartialEq)]
enum Token {
    Ident(String),
    Int(i64),
    Float(f64),
    String(String),
    Bool(bool),
    Null,
    // Operators
    Eq, // ==
    Ne, // !=
    Lt, // <
    Le, // <=
    Gt, // >
    Ge, // >=
    And,
    Or,
    Not,
    Is,
    LParen,
    RParen,
    Eof,
}

/// Lexer for tokenizing expression strings
struct Lexer {
    input: Vec<char>,
    pos: usize,
}

impl Lexer {
    fn new(input: &str) -> Self {
        Lexer {
            input: input.chars().collect(),
            pos: 0,
        }
    }

    fn peek(&self) -> Option<char> {
        self.input.get(self.pos).copied()
    }

    fn advance(&mut self) -> Option<char> {
        let c = self.peek();
        self.pos += 1;
        c
    }

    fn skip_whitespace(&mut self) {
        while let Some(c) = self.peek() {
            if c.is_whitespace() {
                self.advance();
            } else {
                break;
            }
        }
    }

    fn read_ident(&mut self) -> String {
        let mut ident = String::new();
        while let Some(c) = self.peek() {
            if c.is_alphanumeric() || c == '_' {
                ident.push(c);
                self.advance();
            } else {
                break;
            }
        }
        ident
    }

    fn read_number(&mut self) -> Result<Token, String> {
        let mut num_str = String::new();
        let mut is_float = false;

        while let Some(c) = self.peek() {
            if c.is_ascii_digit() {
                num_str.push(c);
                self.advance();
            } else if c == '.' && !is_float {
                is_float = true;
                num_str.push(c);
                self.advance();
            } else {
                break;
            }
        }

        if is_float {
            num_str
                .parse::<f64>()
                .map(Token::Float)
                .map_err(|e| format!("Invalid float literal '{}': {}", num_str, e))
        } else {
            num_str
                .parse::<i64>()
                .map(Token::Int)
                .map_err(|e| format!("Invalid integer literal '{}': {}", num_str, e))
        }
    }

    fn read_string(&mut self, quote: char) -> Result<Token, String> {
        self.advance(); // consume opening quote
        let mut s = String::new();

        while let Some(c) = self.peek() {
            if c == quote {
                self.advance(); // consume closing quote
                return Ok(Token::String(s));
            } else if c == '\\' {
                self.advance();
                if let Some(escaped) = self.advance() {
                    match escaped {
                        'n' => s.push('\n'),
                        't' => s.push('\t'),
                        '\\' => s.push('\\'),
                        '\'' => s.push('\''),
                        '"' => s.push('"'),
                        _ => s.push(escaped),
                    }
                }
            } else {
                s.push(c);
                self.advance();
            }
        }

        Err("Unterminated string".to_string())
    }

    fn next_token(&mut self) -> Result<Token, String> {
        self.skip_whitespace();

        match self.peek() {
            None => Ok(Token::Eof),
            Some(c) => {
                match c {
                    '(' => {
                        self.advance();
                        Ok(Token::LParen)
                    }
                    ')' => {
                        self.advance();
                        Ok(Token::RParen)
                    }
                    '=' => {
                        self.advance();
                        if self.peek() == Some('=') {
                            self.advance();
                            Ok(Token::Eq)
                        } else {
                            Ok(Token::Eq) // Single = also means ==
                        }
                    }
                    '!' => {
                        self.advance();
                        if self.peek() == Some('=') {
                            self.advance();
                            Ok(Token::Ne)
                        } else {
                            Ok(Token::Not)
                        }
                    }
                    '<' => {
                        self.advance();
                        if self.peek() == Some('=') {
                            self.advance();
                            Ok(Token::Le)
                        } else {
                            Ok(Token::Lt)
                        }
                    }
                    '>' => {
                        self.advance();
                        if self.peek() == Some('=') {
                            self.advance();
                            Ok(Token::Ge)
                        } else {
                            Ok(Token::Gt)
                        }
                    }
                    '\'' | '"' => self.read_string(c),
                    '-' if self
                        .input
                        .get(self.pos + 1)
                        .is_some_and(|c| c.is_ascii_digit() || *c == '.') =>
                    {
                        self.advance(); // consume '-'
                        match self.read_number()? {
                            Token::Int(v) => Ok(Token::Int(-v)),
                            Token::Float(v) => Ok(Token::Float(-v)),
                            other => Ok(other),
                        }
                    }
                    _ if c.is_ascii_digit() => self.read_number(),
                    _ if c.is_alphabetic() || c == '_' => {
                        let ident = self.read_ident();
                        // Check for keywords
                        match ident.to_uppercase().as_str() {
                            "AND" => Ok(Token::And),
                            "OR" => Ok(Token::Or),
                            "NOT" => Ok(Token::Not),
                            "IS" => Ok(Token::Is),
                            "NULL" => Ok(Token::Null),
                            "TRUE" => Ok(Token::Bool(true)),
                            "FALSE" => Ok(Token::Bool(false)),
                            _ => Ok(Token::Ident(ident)),
                        }
                    }
                    _ => Err(format!("Unexpected character: {}", c)),
                }
            }
        }
    }
}

/// Join a non-empty chain of terms into a balanced tree, keeping their order.
/// Evaluating or dropping a tree recurses to its depth, so a left-deep one
/// would overflow the stack on a long generated chain. AND and OR are
/// associative, and short-circuiting still runs left to right.
fn balanced(mut terms: Vec<Expr>, join: fn(Box<Expr>, Box<Expr>) -> Expr) -> Expr {
    while terms.len() > 1 {
        let mut pairs = Vec::with_capacity(terms.len().div_ceil(2));
        let mut rest = terms.into_iter();
        while let Some(left) = rest.next() {
            pairs.push(match rest.next() {
                Some(right) => join(Box::new(left), Box::new(right)),
                None => left,
            });
        }
        terms = pairs;
    }
    terms.pop().expect("a chain has at least one term")
}

/// Parser for building expression AST
struct Parser {
    lexer: Lexer,
    current: Token,
    nesting: usize,
}

impl Parser {
    fn new(input: &str) -> Result<Self, String> {
        let mut lexer = Lexer::new(input);
        let current = lexer.next_token()?;
        Ok(Parser {
            lexer,
            current,
            nesting: 0,
        })
    }

    fn advance(&mut self) -> Result<(), String> {
        self.current = self.lexer.next_token()?;
        Ok(())
    }

    fn expect(&mut self, expected: &Token) -> Result<(), String> {
        if &self.current == expected {
            self.advance()
        } else {
            Err(format!("Expected {:?}, got {:?}", expected, self.current))
        }
    }

    /// Enter one level of parentheses or NOT. The caller leaves it by
    /// decrementing `nesting`; an error abandons the parser.
    fn enter(&mut self) -> Result<(), String> {
        self.nesting += 1;
        if self.nesting > MAX_EXPR_NESTING {
            return Err(format!(
                "Expression is nested more than {MAX_EXPR_NESTING} levels deep"
            ));
        }
        Ok(())
    }

    /// Parse a full expression
    fn parse(&mut self) -> Result<Expr, String> {
        self.parse_or()
    }

    /// Parse OR expressions (lowest precedence)
    fn parse_or(&mut self) -> Result<Expr, String> {
        let mut terms = vec![self.parse_and()?];
        while self.current == Token::Or {
            self.advance()?;
            terms.push(self.parse_and()?);
        }
        Ok(balanced(terms, Expr::Or))
    }

    /// Parse AND expressions
    fn parse_and(&mut self) -> Result<Expr, String> {
        let mut terms = vec![self.parse_not()?];
        while self.current == Token::And {
            self.advance()?;
            terms.push(self.parse_not()?);
        }
        Ok(balanced(terms, Expr::And))
    }

    /// Parse NOT expressions
    fn parse_not(&mut self) -> Result<Expr, String> {
        if self.current == Token::Not {
            self.enter()?;
            self.advance()?;
            let expr = self.parse_not()?;
            self.nesting -= 1;
            Ok(Expr::Not(Box::new(expr)))
        } else {
            self.parse_comparison()
        }
    }

    /// Parse comparison expressions
    fn parse_comparison(&mut self) -> Result<Expr, String> {
        // Handle parentheses
        if self.current == Token::LParen {
            self.enter()?;
            self.advance()?;
            let expr = self.parse()?;
            self.expect(&Token::RParen)?;
            self.nesting -= 1;
            return Ok(expr);
        }

        // Expect a column name
        let column = match &self.current {
            Token::Ident(name) => name.clone(),
            _ => return Err(format!("Expected column name, got {:?}", self.current)),
        };
        self.advance()?;

        // Handle IS NULL / IS NOT NULL
        if self.current == Token::Is {
            self.advance()?;
            if self.current == Token::Not {
                self.advance()?;
                if self.current != Token::Null {
                    return Err("Expected NULL after IS NOT".to_string());
                }
                self.advance()?;
                return Ok(Expr::IsNotNull { column });
            } else if self.current == Token::Null {
                self.advance()?;
                return Ok(Expr::IsNull { column });
            } else {
                return Err("Expected NULL or NOT NULL after IS".to_string());
            }
        }

        // Parse comparison operator
        let op = match &self.current {
            Token::Eq => CompareOp::Eq,
            Token::Ne => CompareOp::Ne,
            Token::Lt => CompareOp::Lt,
            Token::Le => CompareOp::Le,
            Token::Gt => CompareOp::Gt,
            Token::Ge => CompareOp::Ge,
            _ => {
                return Err(format!(
                    "Expected comparison operator, got {:?}",
                    self.current
                ))
            }
        };
        self.advance()?;

        // Parse literal value
        let value = match &self.current {
            Token::Int(n) => LiteralValue::Int(*n),
            Token::Float(f) => LiteralValue::Float(*f),
            Token::String(s) => LiteralValue::String(s.clone()),
            Token::Bool(b) => LiteralValue::Bool(*b),
            Token::Null => LiteralValue::Null,
            _ => return Err(format!("Expected literal value, got {:?}", self.current)),
        };
        self.advance()?;

        Ok(Expr::Compare { column, op, value })
    }
}

/// Parse an expression string into an Expr AST. Input beyond
/// `MAX_EXPR_NESTING` is an error.
pub fn parse_expr(input: &str) -> Result<Expr, String> {
    let mut parser = Parser::new(input)?;
    let expr = parser.parse()?;

    // Ensure we consumed all input
    if parser.current != Token::Eof {
        return Err(format!(
            "Unexpected token after expression: {:?}",
            parser.current
        ));
    }

    Ok(expr)
}

/// Reject an expression that cannot mean what it says over `columns`: a column
/// that does not exist, or a comparison `compare_values` always answers false.
/// Evaluation treats both as "no match", which a live view would hide forever.
/// A column of unknown type (`None`) gets the name and NULL checks only.
pub fn check_expr(expr: &Expr, columns: &[(String, Option<ColumnType>)]) -> Result<(), String> {
    let find = |name: &str| {
        columns
            .iter()
            .find(|(column, _)| column == name)
            .map(|(_, column_type)| *column_type)
            .ok_or_else(|| {
                let available: Vec<&str> = columns.iter().map(|(c, _)| c.as_str()).collect();
                format!(
                    "Column '{name}' not found; available columns: {}",
                    available.join(", ")
                )
            })
    };
    match expr {
        Expr::Compare { column, op, value } => check_comparison(column, find(column)?, op, value),
        Expr::IsNull { column } | Expr::IsNotNull { column } => find(column).map(|_| ()),
        Expr::And(left, right) | Expr::Or(left, right) => {
            check_expr(left, columns)?;
            check_expr(right, columns)
        }
        Expr::Not(inner) => check_expr(inner, columns),
    }
}

fn check_comparison(
    column: &str,
    column_type: Option<ColumnType>,
    op: &CompareOp,
    value: &LiteralValue,
) -> Result<(), String> {
    let literal = match value {
        LiteralValue::Null => {
            return Err(format!(
                "Comparing column '{column}' with NULL never matches; \
                 use IS NULL or IS NOT NULL"
            ))
        }
        LiteralValue::Int(_) | LiteralValue::Float(_) => "a number",
        LiteralValue::String(_) => "a string",
        LiteralValue::Bool(_) => "a boolean",
    };
    let Some(column_type) = column_type else {
        return Ok(());
    };
    match (column_type, value) {
        (
            ColumnType::Int32 | ColumnType::Int64 | ColumnType::Float32 | ColumnType::Float64,
            LiteralValue::Int(_) | LiteralValue::Float(_),
        )
        | (ColumnType::String, LiteralValue::String(_)) => Ok(()),
        (ColumnType::Bool, LiteralValue::Bool(_)) => match op {
            CompareOp::Eq | CompareOp::Ne => Ok(()),
            _ => Err(format!(
                "Boolean column '{column}' supports only = and != comparisons"
            )),
        },
        (ColumnType::Date | ColumnType::DateTime, _) => Err(format!(
            "Column '{column}' has type {column_type:?}, which expressions cannot compare; \
             use a Python callable instead"
        )),
        _ => Err(format!(
            "Column '{column}' has type {column_type:?} and cannot be compared with {literal}"
        )),
    }
}

/// Evaluate an expression against a row.
pub fn eval_expr(expr: &Expr, row: &HashMap<String, ColumnValue>) -> bool {
    match expr {
        Expr::Compare { column, op, value } => {
            match row.get(column) {
                None => false, // Column not found
                Some(col_val) => compare_values(col_val, op, value),
            }
        }
        Expr::IsNull { column } => {
            matches!(row.get(column), Some(ColumnValue::Null) | None)
        }
        Expr::IsNotNull { column } => match row.get(column) {
            Some(ColumnValue::Null) | None => false,
            Some(_) => true,
        },
        Expr::And(left, right) => eval_expr(left, row) && eval_expr(right, row),
        Expr::Or(left, right) => eval_expr(left, row) || eval_expr(right, row),
        Expr::Not(inner) => !eval_expr(inner, row),
    }
}

/// Compare a column value to a literal value.
fn compare_values(col_val: &ColumnValue, op: &CompareOp, lit_val: &LiteralValue) -> bool {
    match (col_val, lit_val) {
        // NULL comparisons: any comparison involving NULL yields UNKNOWN (treated as false).
        // Use IS NULL / IS NOT NULL to test for nulls.
        (ColumnValue::Null, _) | (_, LiteralValue::Null) => false,

        // Integer comparisons
        (ColumnValue::Int32(a), LiteralValue::Int(b)) => compare_ord(*a as i64, *b, op),
        (ColumnValue::Int64(a), LiteralValue::Int(b)) => compare_ord(*a, *b, op),
        (ColumnValue::Int32(a), LiteralValue::Float(b)) => compare_ord(*a as f64, *b, op),
        (ColumnValue::Int64(a), LiteralValue::Float(b)) => compare_ord(*a as f64, *b, op),

        // Float comparisons
        (ColumnValue::Float32(a), LiteralValue::Float(b)) => compare_ord(*a as f64, *b, op),
        (ColumnValue::Float64(a), LiteralValue::Float(b)) => compare_ord(*a, *b, op),
        (ColumnValue::Float32(a), LiteralValue::Int(b)) => compare_ord(*a as f64, *b as f64, op),
        (ColumnValue::Float64(a), LiteralValue::Int(b)) => compare_ord(*a, *b as f64, op),

        // String comparisons
        (ColumnValue::String(a), LiteralValue::String(b)) => {
            compare_ord(a.as_str(), b.as_str(), op)
        }

        // Boolean comparisons
        (ColumnValue::Bool(a), LiteralValue::Bool(b)) => {
            match op {
                CompareOp::Eq => a == b,
                CompareOp::Ne => a != b,
                _ => false, // < > <= >= don't make sense for bools
            }
        }

        // Type mismatches return false
        _ => false,
    }
}

/// Compare two ordered values.
fn compare_ord<T: PartialOrd>(a: T, b: T, op: &CompareOp) -> bool {
    match op {
        CompareOp::Eq => a == b,
        CompareOp::Ne => a != b,
        CompareOp::Lt => a < b,
        CompareOp::Le => a <= b,
        CompareOp::Gt => a > b,
        CompareOp::Ge => a >= b,
    }
}

// ============================================================================
// Fast evaluation (zero-allocation) using direct column access
// ============================================================================

/// Evaluate an expression using a column lookup function.
/// This avoids allocating a HashMap per row - the lookup function
/// directly accesses column data.
pub fn eval_expr_fast<F>(expr: &Expr, get_column: &F) -> bool
where
    F: Fn(&str) -> Option<ColumnValue>,
{
    match expr {
        Expr::Compare { column, op, value } => match get_column(column) {
            None => false,
            Some(col_val) => compare_values(&col_val, op, value),
        },
        Expr::IsNull { column } => {
            matches!(get_column(column), Some(ColumnValue::Null) | None)
        }
        Expr::IsNotNull { column } => match get_column(column) {
            Some(ColumnValue::Null) | None => false,
            Some(_) => true,
        },
        Expr::And(left, right) => {
            eval_expr_fast(left, get_column) && eval_expr_fast(right, get_column)
        }
        Expr::Or(left, right) => {
            eval_expr_fast(left, get_column) || eval_expr_fast(right, get_column)
        }
        Expr::Not(inner) => !eval_expr_fast(inner, get_column),
    }
}

/// Extract all column names referenced in an expression.
pub fn extract_columns(expr: &Expr) -> Vec<String> {
    let mut columns = Vec::new();
    extract_columns_recursive(expr, &mut columns);
    columns.sort();
    columns.dedup();
    columns
}

fn extract_columns_recursive(expr: &Expr, columns: &mut Vec<String>) {
    match expr {
        Expr::Compare { column, .. } => columns.push(column.clone()),
        Expr::IsNull { column } => columns.push(column.clone()),
        Expr::IsNotNull { column } => columns.push(column.clone()),
        Expr::And(left, right) | Expr::Or(left, right) => {
            extract_columns_recursive(left, columns);
            extract_columns_recursive(right, columns);
        }
        Expr::Not(inner) => extract_columns_recursive(inner, columns),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_row() -> HashMap<String, ColumnValue> {
        let mut row = HashMap::new();
        row.insert("id".to_string(), ColumnValue::Int32(1));
        row.insert("name".to_string(), ColumnValue::String("Alice".to_string()));
        row.insert("score".to_string(), ColumnValue::Float64(95.5));
        row.insert("active".to_string(), ColumnValue::Bool(true));
        row.insert("nullable".to_string(), ColumnValue::Null);
        row
    }

    #[test]
    fn test_simple_comparison() {
        let row = make_row();

        let expr = parse_expr("score > 90").unwrap();
        assert!(eval_expr(&expr, &row));

        let expr = parse_expr("score < 90").unwrap();
        assert!(!eval_expr(&expr, &row));

        let expr = parse_expr("id == 1").unwrap();
        assert!(eval_expr(&expr, &row));

        let expr = parse_expr("name == 'Alice'").unwrap();
        assert!(eval_expr(&expr, &row));
    }

    #[test]
    fn test_and_or() {
        let row = make_row();

        let expr = parse_expr("score > 90 AND id == 1").unwrap();
        assert!(eval_expr(&expr, &row));

        let expr = parse_expr("score > 90 AND id == 2").unwrap();
        assert!(!eval_expr(&expr, &row));

        let expr = parse_expr("score < 90 OR id == 1").unwrap();
        assert!(eval_expr(&expr, &row));
    }

    #[test]
    fn test_not() {
        let row = make_row();

        let expr = parse_expr("NOT score < 90").unwrap();
        assert!(eval_expr(&expr, &row));

        let expr = parse_expr("NOT score > 90").unwrap();
        assert!(!eval_expr(&expr, &row));
    }

    #[test]
    fn test_is_null() {
        let row = make_row();

        let expr = parse_expr("nullable IS NULL").unwrap();
        assert!(eval_expr(&expr, &row));

        let expr = parse_expr("score IS NULL").unwrap();
        assert!(!eval_expr(&expr, &row));

        let expr = parse_expr("score IS NOT NULL").unwrap();
        assert!(eval_expr(&expr, &row));
    }

    #[test]
    fn test_parentheses() {
        let row = make_row();

        let expr = parse_expr("(score > 90) AND (id == 1)").unwrap();
        assert!(eval_expr(&expr, &row));

        let expr = parse_expr("(score < 90 OR id == 1) AND active == true").unwrap();
        assert!(eval_expr(&expr, &row));
    }

    #[test]
    fn test_integer_literal_overflow_errors() {
        // Integer literals exceeding i64 range must error, not silently become 0.
        // Previously `parse().unwrap_or(0)` meant `id == 99...` matched rows where id == 0.
        let result = parse_expr("id == 99999999999999999999999");
        assert!(
            result.is_err(),
            "Expected parse error for overflowing integer, got Ok({:?})",
            result
        );
    }

    #[test]
    fn test_negative_integer_overflow_errors() {
        let result = parse_expr("id == -99999999999999999999999");
        assert!(
            result.is_err(),
            "Expected parse error for overflowing negative integer, got Ok({:?})",
            result
        );
    }

    #[test]
    fn limits_nesting() {
        let nested = |open: &str, close: &str, n: usize| {
            format!("{}id == 1{}", open.repeat(n), close.repeat(n))
        };
        for (open, close) in [("(", ")"), ("NOT ", ""), ("!", "")] {
            assert!(parse_expr(&nested(open, close, MAX_EXPR_NESTING)).is_ok());
            let error = parse_expr(&nested(open, close, MAX_EXPR_NESTING + 1)).unwrap_err();
            assert!(error.contains("nested"), "{error}");
        }
        // Mixed kinds share one limit: each repeat is two levels.
        assert!(parse_expr(&nested("NOT (", ")", MAX_EXPR_NESTING / 2)).is_ok());
        assert!(parse_expr(&nested("NOT (", ")", MAX_EXPR_NESTING / 2 + 1)).is_err());
        // Siblings do not add up.
        let siblings = vec!["(id == 1)"; MAX_EXPR_NESTING * 2].join(" OR ");
        assert!(parse_expr(&siblings).is_ok());
    }

    #[test]
    fn long_and_deep_expressions_fit_a_small_stack() {
        std::thread::Builder::new()
            .stack_size(512 * 1024)
            .spawn(|| {
                let row = make_row();
                let columns = [("id".to_string(), Some(ColumnType::Int32))];
                let wide = vec!["id == 0"; 100_000].join(" OR ");
                let deep = format!(
                    "{}id == 0{}",
                    "NOT (".repeat(MAX_EXPR_NESTING / 2),
                    ")".repeat(MAX_EXPR_NESTING / 2)
                );
                for input in [wide, deep] {
                    let expr = parse_expr(&input).unwrap();
                    check_expr(&expr, &columns).unwrap();
                    assert!(!eval_expr(&expr, &row));
                    assert!(!eval_expr_fast(&expr, &|c: &str| row.get(c).cloned()));
                    assert_eq!(extract_columns(&expr), ["id"]);
                }
            })
            .unwrap()
            .join()
            .unwrap();
    }

    #[test]
    fn long_chains_keep_order_and_precedence() {
        fn leaves(expr: &Expr, out: &mut Vec<String>) {
            match expr {
                Expr::And(left, right) | Expr::Or(left, right) => {
                    leaves(left, out);
                    leaves(right, out);
                }
                Expr::Compare { column, .. } => out.push(column.clone()),
                other => panic!("unexpected {other:?}"),
            }
        }
        for n in 1..=17 {
            let names: Vec<String> = (0..n).map(|i| format!("c{i}")).collect();
            for join in [" AND ", " OR "] {
                let input: Vec<String> = names.iter().map(|c| format!("{c} = 1")).collect();
                let expr = parse_expr(&input.join(join)).unwrap();
                let mut order = Vec::new();
                leaves(&expr, &mut order);
                assert_eq!(order, names);
                // Exactly one term differs from the rest, at every position.
                for odd in 0..n {
                    let is_and = join == " AND ";
                    let row: HashMap<_, _> = (0..n)
                        .map(|i| {
                            let one = (i == odd) != is_and;
                            (format!("c{i}"), ColumnValue::Int32(i32::from(one)))
                        })
                        .collect();
                    assert_eq!(eval_expr(&expr, &row), !is_and, "{n} terms, odd {odd}");
                }
            }
        }
        let row = make_row();
        let mixed = parse_expr("id = 1 OR id = 2 AND id = 3 OR id = 4").unwrap();
        assert!(eval_expr(&mixed, &row));
    }

    #[test]
    fn check_reports_unknown_columns_and_null_comparisons() {
        let columns = [
            ("id".to_string(), Some(ColumnType::Int32)),
            ("day".to_string(), Some(ColumnType::Date)),
            ("dynamic".to_string(), None),
        ];
        let check = |input: &str| check_expr(&parse_expr(input).unwrap(), &columns);
        for ok in ["id > 1", "day IS NULL", "dynamic = 'x' OR dynamic > 1"] {
            assert_eq!(check(ok), Ok(()), "{ok}");
        }
        for (bad, part) in [
            ("idd > 1", "available columns: id, day, dynamic"),
            ("idd IS NULL", "'idd' not found"),
            ("idd IS NOT NULL", "'idd' not found"),
            ("id > 1 AND NOT (id < 5 OR idd = 1)", "'idd' not found"),
            ("id = NULL", "IS NULL"),
            ("dynamic != NULL", "IS NULL"),
            ("day > '2024-01-01'", "callable"),
        ] {
            let error = check(bad).unwrap_err();
            assert!(error.contains(part), "{bad}: {error}");
        }
    }

    /// The check rejects exactly the comparisons that can never be true.
    #[test]
    fn check_agrees_with_evaluation() {
        use ColumnValue as V;
        let samples = [
            (
                ColumnType::Int32,
                vec![V::Int32(0), V::Int32(1), V::Int32(2)],
            ),
            (
                ColumnType::Int64,
                vec![V::Int64(0), V::Int64(1), V::Int64(2)],
            ),
            (
                ColumnType::Float32,
                vec![V::Float32(0.0), V::Float32(1.0), V::Float32(2.0)],
            ),
            (
                ColumnType::Float64,
                vec![V::Float64(0.0), V::Float64(1.0), V::Float64(2.0)],
            ),
            (
                ColumnType::String,
                ["a", "b", "c"].map(|s| V::String(s.to_string())).to_vec(),
            ),
            (ColumnType::Bool, vec![V::Bool(false), V::Bool(true)]),
            (ColumnType::Date, vec![V::Date(0), V::Date(1), V::Date(2)]),
            (
                ColumnType::DateTime,
                vec![V::DateTime(0), V::DateTime(1), V::DateTime(2)],
            ),
        ];
        let literals = [
            LiteralValue::Int(1),
            LiteralValue::Float(1.0),
            LiteralValue::String("b".to_string()),
            LiteralValue::Bool(true),
            LiteralValue::Null,
        ];
        for (column_type, values) in &samples {
            for op in [
                CompareOp::Eq,
                CompareOp::Ne,
                CompareOp::Lt,
                CompareOp::Le,
                CompareOp::Gt,
                CompareOp::Ge,
            ] {
                for literal in &literals {
                    let can_match = values.iter().any(|v| compare_values(v, &op, literal));
                    let accepted = check_comparison("c", Some(*column_type), &op, literal).is_ok();
                    assert_eq!(accepted, can_match, "{column_type:?} {op:?} {literal:?}");
                }
            }
        }
    }
}
