use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};

use rustdb_protocol::{AttributeMap, AttributeValue, ErrorKind, ExpressionContext, ProtocolError};

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Path {
    segments: Vec<PathSegment>,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum PathSegment {
    Name(String),
    Index(usize),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct UpdateOutcome {
    pub item: AttributeMap,
    pub updated_paths: Vec<Path>,
}

pub(crate) fn parse_path(source: &str, context: &ExpressionContext) -> Result<Path, ProtocolError> {
    parse_path_with_names(source, &context.names)
}

pub(crate) fn parse_path_with_names(
    source: &str,
    names: &BTreeMap<String, String>,
) -> Result<Path, ProtocolError> {
    let mut parser = PathParser::new(source, names);
    let path = parser.parse()?;
    if path.segments.is_empty() {
        return validation_error("Expression attribute path must not be empty");
    }
    Ok(path)
}

pub(crate) fn evaluate_condition(
    source: &str,
    item: Option<&AttributeMap>,
    context: &ExpressionContext,
) -> Result<bool, ProtocolError> {
    let tokens = tokenize(source)?;
    let mut parser = ConditionParser::new(tokens, &context.names);
    let expr = parser.parse_expression()?;
    parser.expect_end()?;
    expr.eval(item, context)
}

pub(crate) fn apply_update(
    source: &str,
    old_item: Option<&AttributeMap>,
    context: &ExpressionContext,
) -> Result<UpdateOutcome, ProtocolError> {
    let mut item = old_item.cloned().unwrap_or_default();
    let mut updated_paths = Vec::new();

    for (section, body) in split_update_sections(source)? {
        match section {
            "SET" => {
                for action in split_top_level(body, ',') {
                    let (path, value) = action.split_once('=').ok_or_else(|| {
                        ProtocolError::new(
                            ErrorKind::ValidationException,
                            format!("Invalid SET update action: {action}"),
                        )
                    })?;
                    let path = parse_path(path.trim(), context)?;
                    let value = eval_update_value(value.trim(), &item, context)?;
                    set_path(&mut item, &path, value)?;
                    updated_paths.push(path);
                }
            }
            "REMOVE" => {
                for action in split_top_level(body, ',') {
                    let path = parse_path(action.trim(), context)?;
                    remove_path(&mut item, &path)?;
                    updated_paths.push(path);
                }
            }
            "ADD" => {
                for action in split_top_level(body, ',') {
                    let (path, value) = split_action_pair(action)?;
                    let path = parse_path(path, context)?;
                    let value = resolve_update_operand(value, &item, context)?;
                    add_value(&mut item, &path, value)?;
                    updated_paths.push(path);
                }
            }
            "DELETE" => {
                for action in split_top_level(body, ',') {
                    let (path, value) = split_action_pair(action)?;
                    let path = parse_path(path, context)?;
                    let value = resolve_update_operand(value, &item, context)?;
                    delete_value(&mut item, &path, value)?;
                    updated_paths.push(path);
                }
            }
            _ => unreachable!("section validated"),
        }
    }

    Ok(UpdateOutcome {
        item,
        updated_paths,
    })
}

pub(crate) fn project_item(item: &AttributeMap, projection: &[String]) -> AttributeMap {
    let mut projected = AttributeMap::new();
    let context = ExpressionContext::default();
    for source in projection {
        let Ok(path) = parse_path(source, &context) else {
            continue;
        };
        if let Some(value) = get_path(item, &path).cloned() {
            set_projected_path(&mut projected, &path, value);
        }
    }
    projected
}

pub(crate) fn filter_updated(item: &AttributeMap, updated_paths: &[Path]) -> AttributeMap {
    let projection = updated_paths
        .iter()
        .filter_map(|path| path.to_expression())
        .collect::<Vec<_>>();
    project_item(item, &projection)
}

fn split_action_pair(action: &str) -> Result<(&str, &str), ProtocolError> {
    let mut parts = action.split_whitespace();
    let path = parts.next().ok_or_else(|| {
        ProtocolError::new(
            ErrorKind::ValidationException,
            format!("Invalid update action: {action}"),
        )
    })?;
    let value = parts.next().ok_or_else(|| {
        ProtocolError::new(
            ErrorKind::ValidationException,
            format!("Invalid update action: {action}"),
        )
    })?;
    if parts.next().is_some() {
        return validation_error(format!("Invalid update action: {action}"));
    }
    Ok((path, value))
}

fn split_update_sections(source: &str) -> Result<Vec<(&str, &str)>, ProtocolError> {
    let mut sections = Vec::new();
    let mut starts = Vec::new();
    let mut depth = 0usize;
    let bytes = source.as_bytes();
    let mut index = 0usize;
    while index < bytes.len() {
        match bytes[index] as char {
            '(' | '[' => depth += 1,
            ')' | ']' => depth = depth.saturating_sub(1),
            _ if depth == 0 => {
                for section in ["SET", "REMOVE", "ADD", "DELETE"] {
                    if source[index..].starts_with(section)
                        && source[index + section.len()..]
                            .chars()
                            .next()
                            .is_none_or(char::is_whitespace)
                        && (index == 0
                            || source[..index]
                                .chars()
                                .next_back()
                                .is_none_or(char::is_whitespace))
                    {
                        starts.push((section, index));
                    }
                }
            }
            _ => {}
        }
        index += 1;
    }

    if starts.is_empty() {
        return validation_error("UpdateExpression must contain SET, REMOVE, ADD, or DELETE");
    }

    for (pos, (section, start)) in starts.iter().enumerate() {
        let body_start = start + section.len();
        let body_end = starts
            .get(pos + 1)
            .map(|(_, next_start)| *next_start)
            .unwrap_or(source.len());
        let body = source[body_start..body_end].trim();
        if body.is_empty() {
            return validation_error(format!("UpdateExpression section {section} is empty"));
        }
        sections.push((*section, body));
    }
    Ok(sections)
}

fn split_top_level(source: &str, delimiter: char) -> Vec<&str> {
    let mut parts = Vec::new();
    let mut depth = 0usize;
    let mut start = 0usize;
    for (index, ch) in source.char_indices() {
        match ch {
            '(' | '[' => depth += 1,
            ')' | ']' => depth = depth.saturating_sub(1),
            ch if ch == delimiter && depth == 0 => {
                parts.push(source[start..index].trim());
                start = index + ch.len_utf8();
            }
            _ => {}
        }
    }
    parts.push(source[start..].trim());
    parts.into_iter().filter(|part| !part.is_empty()).collect()
}

fn eval_update_value(
    source: &str,
    item: &AttributeMap,
    context: &ExpressionContext,
) -> Result<AttributeValue, ProtocolError> {
    if let Some((left, op, right)) = split_arithmetic(source) {
        let left = eval_update_value(left, item, context)?;
        let right = eval_update_value(right, item, context)?;
        return number_arithmetic(left, op, right);
    }

    if source.starts_with("if_not_exists(") && source.ends_with(')') {
        let inner = &source["if_not_exists(".len()..source.len() - 1];
        let parts = split_top_level(inner, ',');
        if parts.len() != 2 {
            return validation_error(format!("Invalid if_not_exists expression: {source}"));
        }
        let path = parse_path(parts[0], context)?;
        return match get_path(item, &path) {
            Some(value) => Ok(value.clone()),
            None => resolve_update_operand(parts[1], item, context),
        };
    }

    resolve_update_operand(source, item, context)
}

fn split_arithmetic(source: &str) -> Option<(&str, char, &str)> {
    let mut depth = 0usize;
    for (index, ch) in source.char_indices() {
        match ch {
            '(' | '[' => depth += 1,
            ')' | ']' => depth = depth.saturating_sub(1),
            '+' | '-' if depth == 0 && index > 0 => {
                return Some((source[..index].trim(), ch, source[index + 1..].trim()));
            }
            _ => {}
        }
    }
    None
}

fn resolve_update_operand(
    source: &str,
    item: &AttributeMap,
    context: &ExpressionContext,
) -> Result<AttributeValue, ProtocolError> {
    if source.starts_with(':') {
        return context.values.get(source).cloned().ok_or_else(|| {
            ProtocolError::new(
                ErrorKind::ValidationException,
                format!("Missing ExpressionAttributeValues entry for {source}"),
            )
        });
    }

    let path = parse_path(source, context)?;
    get_path(item, &path).cloned().ok_or_else(|| {
        ProtocolError::new(
            ErrorKind::ValidationException,
            format!("Expression path does not exist: {source}"),
        )
    })
}

fn number_arithmetic(
    left: AttributeValue,
    op: char,
    right: AttributeValue,
) -> Result<AttributeValue, ProtocolError> {
    let (AttributeValue::N(left), AttributeValue::N(right)) = (left, right) else {
        return validation_error("Arithmetic update expressions require Number operands");
    };
    let left = left.parse::<f64>().map_err(|_| {
        ProtocolError::new(ErrorKind::ValidationException, "Invalid number operand")
    })?;
    let right = right.parse::<f64>().map_err(|_| {
        ProtocolError::new(ErrorKind::ValidationException, "Invalid number operand")
    })?;
    let value = if op == '+' {
        left + right
    } else {
        left - right
    };
    Ok(AttributeValue::N(format_number(value)))
}

fn format_number(value: f64) -> String {
    if value.fract() == 0.0 {
        format!("{}", value as i64)
    } else {
        value.to_string()
    }
}

fn add_value(
    item: &mut AttributeMap,
    path: &Path,
    value: AttributeValue,
) -> Result<(), ProtocolError> {
    let existing = get_path(item, path).cloned();
    let value = match (existing, value) {
        (None, value) => value,
        (Some(AttributeValue::N(left)), AttributeValue::N(right)) => {
            number_arithmetic(AttributeValue::N(left), '+', AttributeValue::N(right))?
        }
        (Some(AttributeValue::Ss(left)), AttributeValue::Ss(right)) => {
            AttributeValue::Ss(union_set(left, right))
        }
        (Some(AttributeValue::Ns(left)), AttributeValue::Ns(right)) => {
            AttributeValue::Ns(union_set(left, right))
        }
        (Some(AttributeValue::Bs(left)), AttributeValue::Bs(right)) => {
            AttributeValue::Bs(union_set(left, right))
        }
        _ => return validation_error("ADD update action type mismatch"),
    };
    set_path(item, path, value)
}

fn delete_value(
    item: &mut AttributeMap,
    path: &Path,
    value: AttributeValue,
) -> Result<(), ProtocolError> {
    let Some(existing) = get_path(item, path).cloned() else {
        return Ok(());
    };
    let value = match (existing, value) {
        (AttributeValue::Ss(left), AttributeValue::Ss(right)) => {
            AttributeValue::Ss(diff_set(left, right))
        }
        (AttributeValue::Ns(left), AttributeValue::Ns(right)) => {
            AttributeValue::Ns(diff_set(left, right))
        }
        (AttributeValue::Bs(left), AttributeValue::Bs(right)) => {
            AttributeValue::Bs(diff_set(left, right))
        }
        _ => return validation_error("DELETE update action requires matching set operands"),
    };
    if is_empty_set(&value) {
        return remove_path(item, path);
    }
    set_path(item, path, value)
}

fn is_empty_set(value: &AttributeValue) -> bool {
    match value {
        AttributeValue::Ss(values) => values.is_empty(),
        AttributeValue::Ns(values) => values.is_empty(),
        AttributeValue::Bs(values) => values.is_empty(),
        _ => false,
    }
}

fn union_set<T: Ord>(left: Vec<T>, right: Vec<T>) -> Vec<T> {
    left.into_iter()
        .chain(right)
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect()
}

fn diff_set<T: Ord>(left: Vec<T>, right: Vec<T>) -> Vec<T> {
    let right = right.into_iter().collect::<BTreeSet<_>>();
    left.into_iter()
        .filter(|value| !right.contains(value))
        .collect()
}

fn get_path<'a>(item: &'a AttributeMap, path: &Path) -> Option<&'a AttributeValue> {
    let mut current = item.get(path.first_name()?)?;
    for segment in path.segments.iter().skip(1) {
        match (segment, current) {
            (PathSegment::Name(name), AttributeValue::M(map)) => current = map.get(name)?,
            (PathSegment::Index(index), AttributeValue::L(list)) => current = list.get(*index)?,
            _ => return None,
        }
    }
    Some(current)
}

fn set_path(
    item: &mut AttributeMap,
    path: &Path,
    value: AttributeValue,
) -> Result<(), ProtocolError> {
    set_in_map(item, &path.segments, value)
}

fn set_in_map(
    map: &mut AttributeMap,
    segments: &[PathSegment],
    value: AttributeValue,
) -> Result<(), ProtocolError> {
    match segments {
        [PathSegment::Name(name)] => {
            map.insert(name.clone(), value);
            Ok(())
        }
        [PathSegment::Name(name), rest @ ..] => {
            let entry = map
                .entry(name.clone())
                .or_insert_with(|| AttributeValue::M(AttributeMap::new()));
            set_in_attr(entry, rest, value)
        }
        _ => validation_error("Expression path must start with an attribute name"),
    }
}

fn set_in_attr(
    attr: &mut AttributeValue,
    segments: &[PathSegment],
    value: AttributeValue,
) -> Result<(), ProtocolError> {
    match segments {
        [PathSegment::Name(name)] => match attr {
            AttributeValue::M(map) => {
                map.insert(name.clone(), value);
                Ok(())
            }
            _ => validation_error("Cannot set map child on non-map attribute"),
        },
        [PathSegment::Name(name), rest @ ..] => match attr {
            AttributeValue::M(map) => {
                let entry = map
                    .entry(name.clone())
                    .or_insert_with(|| AttributeValue::M(AttributeMap::new()));
                set_in_attr(entry, rest, value)
            }
            _ => validation_error("Cannot set map child on non-map attribute"),
        },
        [PathSegment::Index(index)] => match attr {
            AttributeValue::L(list) => {
                if *index > list.len() {
                    return validation_error("List index is out of range");
                }
                if *index == list.len() {
                    list.push(value);
                } else {
                    list[*index] = value;
                }
                Ok(())
            }
            _ => validation_error("Cannot set list index on non-list attribute"),
        },
        [PathSegment::Index(index), rest @ ..] => match attr {
            AttributeValue::L(list) => {
                let Some(child) = list.get_mut(*index) else {
                    return validation_error("List index is out of range");
                };
                set_in_attr(child, rest, value)
            }
            _ => validation_error("Cannot set list index on non-list attribute"),
        },
        [] => validation_error("Expression path must not be empty"),
    }
}

fn remove_path(item: &mut AttributeMap, path: &Path) -> Result<(), ProtocolError> {
    remove_from_map(item, &path.segments)
}

fn remove_from_map(map: &mut AttributeMap, segments: &[PathSegment]) -> Result<(), ProtocolError> {
    match segments {
        [PathSegment::Name(name)] => {
            map.remove(name);
            Ok(())
        }
        [PathSegment::Name(name), rest @ ..] => {
            if let Some(attr) = map.get_mut(name) {
                remove_from_attr(attr, rest)?;
            }
            Ok(())
        }
        _ => validation_error("Expression path must start with an attribute name"),
    }
}

fn remove_from_attr(
    attr: &mut AttributeValue,
    segments: &[PathSegment],
) -> Result<(), ProtocolError> {
    match segments {
        [PathSegment::Name(name)] => {
            if let AttributeValue::M(map) = attr {
                map.remove(name);
            }
            Ok(())
        }
        [PathSegment::Name(name), rest @ ..] => {
            if let AttributeValue::M(map) = attr {
                if let Some(child) = map.get_mut(name) {
                    remove_from_attr(child, rest)?;
                }
            }
            Ok(())
        }
        [PathSegment::Index(index)] => {
            if let AttributeValue::L(list) = attr {
                if *index < list.len() {
                    list.remove(*index);
                }
            }
            Ok(())
        }
        [PathSegment::Index(index), rest @ ..] => {
            if let AttributeValue::L(list) = attr {
                if let Some(child) = list.get_mut(*index) {
                    remove_from_attr(child, rest)?;
                }
            }
            Ok(())
        }
        [] => Ok(()),
    }
}

fn set_projected_path(item: &mut AttributeMap, path: &Path, value: AttributeValue) {
    let _ = set_projected_segments(item, &path.segments, value);
}

fn set_projected_segments(
    map: &mut AttributeMap,
    segments: &[PathSegment],
    value: AttributeValue,
) -> Result<(), ProtocolError> {
    match segments {
        [PathSegment::Name(name)] => {
            map.insert(name.clone(), value);
            Ok(())
        }
        [PathSegment::Name(name), rest @ ..] => {
            let entry = map
                .entry(name.clone())
                .or_insert_with(|| projected_container_for(rest));
            set_projected_attr(entry, rest, value)
        }
        _ => validation_error("Projection path must start with an attribute name"),
    }
}

fn set_projected_attr(
    attr: &mut AttributeValue,
    segments: &[PathSegment],
    value: AttributeValue,
) -> Result<(), ProtocolError> {
    match segments {
        [PathSegment::Name(name)] => match attr {
            AttributeValue::M(map) => {
                map.insert(name.clone(), value);
                Ok(())
            }
            _ => validation_error("Cannot project map child into non-map attribute"),
        },
        [PathSegment::Name(name), rest @ ..] => match attr {
            AttributeValue::M(map) => {
                let entry = map
                    .entry(name.clone())
                    .or_insert_with(|| projected_container_for(rest));
                set_projected_attr(entry, rest, value)
            }
            _ => validation_error("Cannot project map child into non-map attribute"),
        },
        [PathSegment::Index(index)] => match attr {
            AttributeValue::L(list) => {
                ensure_projected_list_len(list, *index);
                list[*index] = value;
                Ok(())
            }
            _ => validation_error("Cannot project list index into non-list attribute"),
        },
        [PathSegment::Index(index), rest @ ..] => match attr {
            AttributeValue::L(list) => {
                ensure_projected_list_len(list, *index);
                if matches!(list[*index], AttributeValue::Null) {
                    list[*index] = projected_container_for(rest);
                }
                set_projected_attr(&mut list[*index], rest, value)
            }
            _ => validation_error("Cannot project list index into non-list attribute"),
        },
        [] => validation_error("Projection path must not be empty"),
    }
}

fn projected_container_for(segments: &[PathSegment]) -> AttributeValue {
    match segments.first() {
        Some(PathSegment::Index(_)) => AttributeValue::L(Vec::new()),
        _ => AttributeValue::M(AttributeMap::new()),
    }
}

fn ensure_projected_list_len(list: &mut Vec<AttributeValue>, index: usize) {
    while list.len() <= index {
        list.push(AttributeValue::Null);
    }
}

impl Path {
    fn first_name(&self) -> Option<&String> {
        match self.segments.first()? {
            PathSegment::Name(name) => Some(name),
            PathSegment::Index(_) => None,
        }
    }

    fn to_expression(&self) -> Option<String> {
        let mut out = String::new();
        for segment in &self.segments {
            match segment {
                PathSegment::Name(name) if out.is_empty() => out.push_str(name),
                PathSegment::Name(name) => {
                    out.push('.');
                    out.push_str(name);
                }
                PathSegment::Index(index) => {
                    out.push('[');
                    out.push_str(&index.to_string());
                    out.push(']');
                }
            }
        }
        Some(out)
    }
}

struct PathParser<'a> {
    source: &'a str,
    names: &'a BTreeMap<String, String>,
    pos: usize,
}

impl<'a> PathParser<'a> {
    fn new(source: &'a str, names: &'a BTreeMap<String, String>) -> Self {
        Self {
            source: source.trim(),
            names,
            pos: 0,
        }
    }

    fn parse(&mut self) -> Result<Path, ProtocolError> {
        let mut segments = Vec::new();
        segments.push(PathSegment::Name(self.parse_name()?));
        while self.pos < self.source.len() {
            match self.peek_char() {
                Some('.') => {
                    self.pos += 1;
                    segments.push(PathSegment::Name(self.parse_name()?));
                }
                Some('[') => {
                    self.pos += 1;
                    let start = self.pos;
                    while self.peek_char().is_some_and(|ch| ch.is_ascii_digit()) {
                        self.pos += 1;
                    }
                    let index = self.source[start..self.pos].parse::<usize>().map_err(|_| {
                        ProtocolError::new(
                            ErrorKind::ValidationException,
                            format!("Invalid list index in path: {}", self.source),
                        )
                    })?;
                    if self.peek_char() != Some(']') {
                        return validation_error(format!(
                            "Invalid list index in path: {}",
                            self.source
                        ));
                    }
                    self.pos += 1;
                    segments.push(PathSegment::Index(index));
                }
                Some(ch) if ch.is_whitespace() => self.pos += 1,
                _ => return validation_error(format!("Invalid attribute path: {}", self.source)),
            }
        }
        Ok(Path { segments })
    }

    fn parse_name(&mut self) -> Result<String, ProtocolError> {
        let start = self.pos;
        while let Some(ch) = self.peek_char() {
            if ch.is_ascii_alphanumeric() || ch == '_' || ch == '-' || ch == '#' {
                self.pos += ch.len_utf8();
            } else {
                break;
            }
        }
        if start == self.pos {
            return validation_error(format!("Expected attribute name in path: {}", self.source));
        }
        let name = &self.source[start..self.pos];
        if name.starts_with('#') {
            self.names.get(name).cloned().ok_or_else(|| {
                ProtocolError::new(
                    ErrorKind::ValidationException,
                    format!("Missing ExpressionAttributeNames entry for {name}"),
                )
            })
        } else {
            Ok(name.to_string())
        }
    }

    fn peek_char(&self) -> Option<char> {
        self.source[self.pos..].chars().next()
    }
}

#[derive(Debug, Clone, PartialEq)]
enum Token {
    Word(String),
    Placeholder(String),
    Name(String),
    LParen,
    RParen,
    Comma,
    Dot,
    LBracket,
    RBracket,
    Operator(String),
}

fn tokenize(source: &str) -> Result<Vec<Token>, ProtocolError> {
    let mut tokens = Vec::new();
    let mut chars = source.char_indices().peekable();
    while let Some((index, ch)) = chars.next() {
        match ch {
            ch if ch.is_whitespace() => {}
            '(' => tokens.push(Token::LParen),
            ')' => tokens.push(Token::RParen),
            ',' => tokens.push(Token::Comma),
            '.' => tokens.push(Token::Dot),
            '[' => tokens.push(Token::LBracket),
            ']' => tokens.push(Token::RBracket),
            ':' => {
                let end = consume_ident(source, &mut chars);
                tokens.push(Token::Placeholder(source[index..end].to_string()));
            }
            '#' => {
                let end = consume_ident(source, &mut chars);
                tokens.push(Token::Name(source[index..end].to_string()));
            }
            '=' => tokens.push(Token::Operator("=".to_string())),
            '<' | '>' => {
                let mut op = ch.to_string();
                if chars
                    .peek()
                    .is_some_and(|(_, next)| *next == '=' || (ch == '<' && *next == '>'))
                {
                    op.push(chars.next().expect("peeked").1);
                }
                tokens.push(Token::Operator(op));
            }
            ch if ch.is_ascii_alphanumeric() || ch == '_' || ch == '-' => {
                let end = consume_ident(source, &mut chars);
                tokens.push(Token::Word(source[index..end].to_string()));
            }
            _ => return validation_error(format!("Unexpected character in expression: {ch}")),
        }
    }
    Ok(tokens)
}

fn consume_ident(
    source: &str,
    chars: &mut std::iter::Peekable<std::str::CharIndices<'_>>,
) -> usize {
    let mut end = source.len();
    while let Some((index, ch)) = chars.peek().copied() {
        if ch.is_ascii_alphanumeric() || ch == '_' || ch == '-' {
            end = index + ch.len_utf8();
            chars.next();
        } else {
            end = index;
            break;
        }
    }
    end
}

#[derive(Debug, Clone)]
enum Condition {
    Or(Box<Condition>, Box<Condition>),
    And(Box<Condition>, Box<Condition>),
    Not(Box<Condition>),
    Compare(Operand, String, Operand),
    Between(Operand, Operand, Operand),
    In(Operand, Vec<Operand>),
    Function(String, Vec<Operand>),
}

#[derive(Debug, Clone)]
enum Operand {
    Path(Path),
    Value(AttributeValue),
}

struct ConditionParser<'a> {
    tokens: Vec<Token>,
    names: &'a BTreeMap<String, String>,
    pos: usize,
}

impl<'a> ConditionParser<'a> {
    fn new(tokens: Vec<Token>, names: &'a BTreeMap<String, String>) -> Self {
        Self {
            tokens,
            names,
            pos: 0,
        }
    }

    fn parse_expression(&mut self) -> Result<Condition, ProtocolError> {
        self.parse_or()
    }

    fn parse_or(&mut self) -> Result<Condition, ProtocolError> {
        let mut expr = self.parse_and()?;
        while self.consume_word("OR") {
            expr = Condition::Or(Box::new(expr), Box::new(self.parse_and()?));
        }
        Ok(expr)
    }

    fn parse_and(&mut self) -> Result<Condition, ProtocolError> {
        let mut expr = self.parse_not()?;
        while self.consume_word("AND") {
            expr = Condition::And(Box::new(expr), Box::new(self.parse_not()?));
        }
        Ok(expr)
    }

    fn parse_not(&mut self) -> Result<Condition, ProtocolError> {
        if self.consume_word("NOT") {
            return Ok(Condition::Not(Box::new(self.parse_not()?)));
        }
        self.parse_primary()
    }

    fn parse_primary(&mut self) -> Result<Condition, ProtocolError> {
        if self.consume(Token::LParen) {
            let expr = self.parse_expression()?;
            self.expect(Token::RParen)?;
            return Ok(expr);
        }

        if let Some(function) = self.peek_word().map(str::to_string)
            && matches!(
                function.to_ascii_lowercase().as_str(),
                "attribute_exists" | "attribute_not_exists" | "begins_with" | "contains"
            )
        {
            self.pos += 1;
            self.expect(Token::LParen)?;
            let mut args = Vec::new();
            if !self.consume(Token::RParen) {
                loop {
                    args.push(self.parse_operand()?);
                    if self.consume(Token::Comma) {
                        continue;
                    }
                    self.expect(Token::RParen)?;
                    break;
                }
            }
            return Ok(Condition::Function(function.to_ascii_lowercase(), args));
        }

        let left = self.parse_operand()?;
        if self.consume_word("BETWEEN") {
            let lower = self.parse_operand()?;
            if !self.consume_word("AND") {
                return validation_error("BETWEEN requires AND");
            }
            let upper = self.parse_operand()?;
            return Ok(Condition::Between(left, lower, upper));
        }
        if self.consume_word("IN") {
            self.expect(Token::LParen)?;
            let mut values = Vec::new();
            loop {
                values.push(self.parse_operand()?);
                if self.consume(Token::Comma) {
                    continue;
                }
                self.expect(Token::RParen)?;
                break;
            }
            return Ok(Condition::In(left, values));
        }
        let op = match self.next() {
            Some(Token::Operator(op)) => op,
            _ => return validation_error("Expected comparison operator in condition expression"),
        };
        let right = self.parse_operand()?;
        Ok(Condition::Compare(left, op, right))
    }

    fn parse_operand(&mut self) -> Result<Operand, ProtocolError> {
        match self.next() {
            Some(Token::Placeholder(name)) => Ok(Operand::Value(AttributeValue::S(name))),
            Some(token @ (Token::Word(_) | Token::Name(_))) => {
                self.pos -= 1;
                let path = self.parse_path_tokens(token)?;
                Ok(Operand::Path(path))
            }
            other => validation_error(format!("Expected operand, got {other:?}")),
        }
    }

    fn parse_path_tokens(&mut self, _first: Token) -> Result<Path, ProtocolError> {
        let mut source = String::new();
        match self.next() {
            Some(Token::Word(value)) | Some(Token::Name(value)) => source.push_str(&value),
            other => return validation_error(format!("Expected attribute path, got {other:?}")),
        }

        loop {
            match self.peek() {
                Some(Token::Dot) => {
                    source.push('.');
                    self.pos += 1;
                    match self.next() {
                        Some(Token::Word(value)) | Some(Token::Name(value)) => {
                            source.push_str(&value);
                        }
                        other => {
                            return validation_error(format!(
                                "Expected attribute name after dot, got {other:?}"
                            ));
                        }
                    }
                }
                Some(Token::LBracket) => {
                    source.push('[');
                    self.pos += 1;
                    match self.next() {
                        Some(Token::Word(value)) => source.push_str(&value),
                        other => {
                            return validation_error(format!(
                                "Expected list index in path, got {other:?}"
                            ));
                        }
                    }
                    self.expect(Token::RBracket)?;
                    source.push(']');
                }
                _ => break,
            }
        }
        parse_path_with_names(&source, self.names)
    }

    fn expect_end(&self) -> Result<(), ProtocolError> {
        if self.pos == self.tokens.len() {
            Ok(())
        } else {
            validation_error("Unexpected trailing tokens in condition expression")
        }
    }

    fn peek(&self) -> Option<&Token> {
        self.tokens.get(self.pos)
    }

    fn next(&mut self) -> Option<Token> {
        let token = self.tokens.get(self.pos).cloned();
        self.pos += usize::from(token.is_some());
        token
    }

    fn peek_word(&self) -> Option<&str> {
        match self.peek()? {
            Token::Word(value) => Some(value),
            _ => None,
        }
    }

    fn consume_word(&mut self, expected: &str) -> bool {
        if self
            .peek_word()
            .is_some_and(|value| value.eq_ignore_ascii_case(expected))
        {
            self.pos += 1;
            true
        } else {
            false
        }
    }

    fn consume(&mut self, expected: Token) -> bool {
        if self.peek() == Some(&expected) {
            self.pos += 1;
            true
        } else {
            false
        }
    }

    fn expect(&mut self, expected: Token) -> Result<(), ProtocolError> {
        if self.consume(expected.clone()) {
            Ok(())
        } else {
            validation_error(format!("Expected token {expected:?}"))
        }
    }
}

impl Condition {
    fn eval(
        &self,
        item: Option<&AttributeMap>,
        context: &ExpressionContext,
    ) -> Result<bool, ProtocolError> {
        match self {
            Condition::Or(left, right) => {
                Ok(left.eval(item, context)? || right.eval(item, context)?)
            }
            Condition::And(left, right) => {
                Ok(left.eval(item, context)? && right.eval(item, context)?)
            }
            Condition::Not(value) => Ok(!value.eval(item, context)?),
            Condition::Compare(left, op, right) => {
                let left = left.resolve(item, context)?;
                let right = right.resolve(item, context)?;
                compare_values(left.as_ref(), op, right.as_ref())
            }
            Condition::Between(value, lower, upper) => {
                let value = value.resolve(item, context)?;
                let lower = lower.resolve(item, context)?;
                let upper = upper.resolve(item, context)?;
                Ok(compare_values(value.as_ref(), ">=", lower.as_ref())?
                    && compare_values(value.as_ref(), "<=", upper.as_ref())?)
            }
            Condition::In(value, values) => {
                let value = value.resolve(item, context)?;
                for candidate in values {
                    let candidate = candidate.resolve(item, context)?;
                    if value == candidate {
                        return Ok(true);
                    }
                }
                Ok(false)
            }
            Condition::Function(name, args) => eval_function(name, args, item, context),
        }
    }
}

impl Operand {
    fn resolve(
        &self,
        item: Option<&AttributeMap>,
        context: &ExpressionContext,
    ) -> Result<Option<AttributeValue>, ProtocolError> {
        match self {
            Operand::Value(AttributeValue::S(name)) if name.starts_with(':') => Ok(Some(
                context.values.get(name).cloned().ok_or_else(|| {
                    ProtocolError::new(
                        ErrorKind::ValidationException,
                        format!("Missing ExpressionAttributeValues entry for {name}"),
                    )
                })?,
            )),
            Operand::Value(value) => Ok(Some(value.clone())),
            Operand::Path(path) => Ok(item.and_then(|item| get_path(item, path).cloned())),
        }
    }
}

fn eval_function(
    name: &str,
    args: &[Operand],
    item: Option<&AttributeMap>,
    context: &ExpressionContext,
) -> Result<bool, ProtocolError> {
    match name {
        "attribute_exists" if args.len() == 1 => {
            let Operand::Path(path) = &args[0] else {
                return validation_error("attribute_exists requires a path");
            };
            Ok(item.and_then(|item| get_path(item, path)).is_some())
        }
        "attribute_not_exists" if args.len() == 1 => {
            let Operand::Path(path) = &args[0] else {
                return validation_error("attribute_not_exists requires a path");
            };
            Ok(item.and_then(|item| get_path(item, path)).is_none())
        }
        "begins_with" if args.len() == 2 => {
            let value = args[0].resolve(item, context)?;
            let prefix = args[1].resolve(item, context)?;
            Ok(matches!(
                (value.as_ref(), prefix.as_ref()),
                (Some(AttributeValue::S(value)), Some(AttributeValue::S(prefix))) if value.starts_with(prefix)
            ) || matches!(
                (value.as_ref(), prefix.as_ref()),
                (Some(AttributeValue::B(value)), Some(AttributeValue::B(prefix))) if value.starts_with(prefix)
            ))
        }
        "contains" if args.len() == 2 => {
            let value = args[0].resolve(item, context)?;
            let needle = args[1].resolve(item, context)?;
            Ok(contains_value(value.as_ref(), needle.as_ref()))
        }
        _ => validation_error(format!("Unsupported condition function: {name}")),
    }
}

fn contains_value(value: Option<&AttributeValue>, needle: Option<&AttributeValue>) -> bool {
    match (value, needle) {
        (Some(AttributeValue::S(value)), Some(AttributeValue::S(needle))) => value.contains(needle),
        (Some(AttributeValue::L(values)), Some(needle)) => {
            values.iter().any(|value| value == needle)
        }
        (Some(AttributeValue::Ss(values)), Some(AttributeValue::S(needle))) => {
            values.contains(needle)
        }
        (Some(AttributeValue::Ns(values)), Some(AttributeValue::N(needle))) => {
            values.contains(needle)
        }
        (Some(AttributeValue::Bs(values)), Some(AttributeValue::B(needle))) => {
            values.contains(needle)
        }
        _ => false,
    }
}

fn compare_values(
    left: Option<&AttributeValue>,
    op: &str,
    right: Option<&AttributeValue>,
) -> Result<bool, ProtocolError> {
    let Some(left) = left else {
        return Ok(false);
    };
    let Some(right) = right else {
        return Ok(false);
    };
    let ordering = compare_attr(left, right);
    Ok(match op {
        "=" => left == right,
        "<>" => left != right,
        "<" => ordering.is_some_and(|ordering| ordering == Ordering::Less),
        "<=" => ordering.is_some_and(|ordering| ordering != Ordering::Greater),
        ">" => ordering.is_some_and(|ordering| ordering == Ordering::Greater),
        ">=" => ordering.is_some_and(|ordering| ordering != Ordering::Less),
        _ => return validation_error(format!("Unsupported comparison operator: {op}")),
    })
}

fn compare_attr(left: &AttributeValue, right: &AttributeValue) -> Option<Ordering> {
    match (left, right) {
        (AttributeValue::S(left), AttributeValue::S(right)) => Some(left.cmp(right)),
        (AttributeValue::B(left), AttributeValue::B(right)) => Some(left.cmp(right)),
        (AttributeValue::N(left), AttributeValue::N(right)) => {
            let left = left.parse::<f64>().ok()?;
            let right = right.parse::<f64>().ok()?;
            left.partial_cmp(&right)
        }
        _ => None,
    }
}

fn validation_error<T>(message: impl Into<String>) -> Result<T, ProtocolError> {
    Err(ProtocolError::new(
        ErrorKind::ValidationException,
        message.into(),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_aliased_nested_paths_with_list_indexes() {
        let mut names = BTreeMap::new();
        names.insert("#profile".to_string(), "profile".to_string());

        let path = parse_path_with_names("#profile.items[1].name", &names).unwrap();
        assert_eq!(
            path.segments,
            vec![
                PathSegment::Name("profile".to_string()),
                PathSegment::Name("items".to_string()),
                PathSegment::Index(1),
                PathSegment::Name("name".to_string()),
            ]
        );
    }

    #[test]
    fn evaluates_common_condition_expressions() {
        let item = item([
            ("pk", AttributeValue::S("user#1".to_string())),
            ("name", AttributeValue::S("Ada".to_string())),
            ("visits", AttributeValue::N("5".to_string())),
            (
                "roles",
                AttributeValue::Ss(vec!["admin".to_string(), "writer".to_string()]),
            ),
            (
                "profile",
                AttributeValue::M(item([("city", AttributeValue::S("Paris".to_string()))])),
            ),
        ]);
        let mut context = ExpressionContext::default();
        context
            .names
            .insert("#name".to_string(), "name".to_string());
        context
            .values
            .insert(":name".to_string(), AttributeValue::S("Ada".to_string()));
        context
            .values
            .insert(":lo".to_string(), AttributeValue::N("1".to_string()));
        context
            .values
            .insert(":hi".to_string(), AttributeValue::N("10".to_string()));
        context
            .values
            .insert(":prefix".to_string(), AttributeValue::S("Par".to_string()));
        context
            .values
            .insert(":role".to_string(), AttributeValue::S("admin".to_string()));
        context
            .values
            .insert(":other".to_string(), AttributeValue::S("Byron".to_string()));

        assert!(
            evaluate_condition(
                "#name = :name AND visits BETWEEN :lo AND :hi",
                Some(&item),
                &context
            )
            .unwrap()
        );
        assert!(
            evaluate_condition(
                "begins_with(profile.city, :prefix) AND contains(roles, :role)",
                Some(&item),
                &context
            )
            .unwrap()
        );
        assert!(evaluate_condition("name IN (:other, :name)", Some(&item), &context).unwrap());
        assert!(
            evaluate_condition(
                "NOT attribute_not_exists(profile.city)",
                Some(&item),
                &context
            )
            .unwrap()
        );
        assert!(
            !evaluate_condition(
                "attribute_exists(missing) OR #name = :other",
                Some(&item),
                &context
            )
            .unwrap()
        );
    }

    #[test]
    fn applies_update_expression_sections() {
        let old = item([
            ("pk", AttributeValue::S("user#1".to_string())),
            ("visits", AttributeValue::N("2".to_string())),
            (
                "profile",
                AttributeValue::M(item([("name", AttributeValue::S("Ada".to_string()))])),
            ),
            ("roles", AttributeValue::Ss(vec!["admin".to_string()])),
            (
                "old_roles",
                AttributeValue::Ss(vec!["old".to_string(), "keep".to_string()]),
            ),
            (
                "temporary_roles",
                AttributeValue::Ss(vec!["only".to_string()]),
            ),
        ]);
        let mut context = ExpressionContext::default();
        context
            .values
            .insert(":inc".to_string(), AttributeValue::N("3".to_string()));
        context
            .values
            .insert(":zero".to_string(), AttributeValue::N("0".to_string()));
        context
            .values
            .insert(":city".to_string(), AttributeValue::S("Paris".to_string()));
        context.values.insert(
            ":new_roles".to_string(),
            AttributeValue::Ss(vec!["writer".to_string(), "admin".to_string()]),
        );
        context.values.insert(
            ":remove_roles".to_string(),
            AttributeValue::Ss(vec!["old".to_string()]),
        );
        context.values.insert(
            ":remove_all".to_string(),
            AttributeValue::Ss(vec!["only".to_string()]),
        );

        let outcome = apply_update(
            "SET visits = visits + :inc, created = if_not_exists(created, :zero) + :inc, \
             profile.city = if_not_exists(profile.city, :city) \
             REMOVE profile.name ADD roles :new_roles DELETE old_roles :remove_roles, \
             temporary_roles :remove_all",
            Some(&old),
            &context,
        )
        .unwrap();

        assert_eq!(outcome.item["visits"], AttributeValue::N("5".to_string()));
        assert_eq!(outcome.item["created"], AttributeValue::N("3".to_string()));
        let AttributeValue::M(profile) = &outcome.item["profile"] else {
            panic!("expected profile map");
        };
        assert_eq!(profile["city"], AttributeValue::S("Paris".to_string()));
        assert!(!profile.contains_key("name"));
        assert_eq!(
            outcome.item["roles"],
            AttributeValue::Ss(vec!["admin".to_string(), "writer".to_string()])
        );
        assert_eq!(
            outcome.item["old_roles"],
            AttributeValue::Ss(vec!["keep".to_string()])
        );
        assert!(!outcome.item.contains_key("temporary_roles"));
    }

    #[test]
    fn projects_nested_map_and_list_paths() {
        let source = item([
            (
                "profile",
                AttributeValue::M(item([(
                    "items",
                    AttributeValue::L(vec![
                        AttributeValue::M(item([("name", AttributeValue::S("first".to_string()))])),
                        AttributeValue::M(item([(
                            "name",
                            AttributeValue::S("second".to_string()),
                        )])),
                    ]),
                )])),
            ),
            ("hidden", AttributeValue::S("secret".to_string())),
        ]);

        let projected = project_item(&source, &["profile.items[1].name".to_string()]);
        let AttributeValue::M(profile) = &projected["profile"] else {
            panic!("expected profile map");
        };
        let AttributeValue::L(items) = &profile["items"] else {
            panic!("expected items list");
        };
        let AttributeValue::M(second) = &items[1] else {
            panic!("expected projected list element");
        };
        assert_eq!(second["name"], AttributeValue::S("second".to_string()));
        assert!(!projected.contains_key("hidden"));
    }

    fn item(values: impl IntoIterator<Item = (&'static str, AttributeValue)>) -> AttributeMap {
        values
            .into_iter()
            .map(|(name, value)| (name.to_string(), value))
            .collect()
    }
}
