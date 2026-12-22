//! Graph exporters for Mermaid flowchart and Graphviz DOT formats.

use alloc::string::String;
use core::fmt::Write as _;

use crate::types::{GraphNodeInfo, GraphNodeKind};

const fn kind_name(kind: GraphNodeKind) -> &'static str {
    match kind {
        GraphNodeKind::Atom => "atom",
        GraphNodeKind::Computed => "computed",
        GraphNodeKind::Effect => "effect",
        GraphNodeKind::Subscription => "subscription",
    }
}

const fn dot_shape(kind: GraphNodeKind) -> &'static str {
    match kind {
        GraphNodeKind::Atom => "box",
        GraphNodeKind::Computed => "ellipse",
        GraphNodeKind::Effect => "diamond",
        GraphNodeKind::Subscription => "note",
    }
}

fn escape_mermaid(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut chars = text.chars().peekable();
    while let Some(ch) = chars.next() {
        match ch {
            '"' => out.push_str("#quot;"),
            '\r' => {
                if chars.peek() == Some(&'\n') {
                    let _ = chars.next();
                }
                out.push(' ');
            }
            '\n' => out.push(' '),
            other => out.push(other),
        }
    }
    out
}

fn escape_dot(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut chars = text.chars().peekable();
    while let Some(ch) = chars.next() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\r' => {
                if chars.peek() == Some(&'\n') {
                    let _ = chars.next();
                }
                out.push_str("\\n");
            }
            '\n' => out.push_str("\\n"),
            other => out.push(other),
        }
    }
    out
}

/// Formats a [`GraphNodeInfo`] snapshot as a Mermaid `graph LR` diagram matching
/// `@zwire/core/devtools` `toMermaid()`.
#[must_use]
pub fn format_graph_mermaid(nodes: &[GraphNodeInfo]) -> String {
    let mut out = String::from("graph LR");
    for node in nodes {
        let id = node.id.index();
        let kind = kind_name(node.kind);
        let _ = write!(out, "\n  n{id}[\"");
        if let Some(label) = &node.label {
            let escaped = escape_mermaid(label);
            let _ = write!(out, "{escaped} ({kind})");
        } else {
            let _ = write!(out, "{kind} #{id}");
        }
        out.push_str("\"]");
    }
    for node in nodes {
        let id = node.id.index();
        for dep in &node.dependencies {
            let dep_id = dep.index();
            let _ = write!(out, "\n  n{dep_id} --> n{id}");
        }
    }
    out
}

/// Formats a [`GraphNodeInfo`] snapshot as a Graphviz `digraph zwire` diagram matching
/// `@zwire/core/devtools` `toDot()`.
#[must_use]
pub fn format_graph_dot(nodes: &[GraphNodeInfo]) -> String {
    let mut out = String::from("digraph zwire {");
    for node in nodes {
        let id = node.id.index();
        let kind = kind_name(node.kind);
        let shape = dot_shape(node.kind);
        let _ = write!(out, "\n  n{id} [label=\"");
        if let Some(label) = &node.label {
            let escaped = escape_dot(label);
            let _ = write!(out, "{escaped}\\n({kind})");
        } else {
            let _ = write!(out, "{kind} #{id}");
        }
        let _ = write!(out, "\", shape={shape}];");
    }
    for node in nodes {
        let id = node.id.index();
        for dep in &node.dependencies {
            let dep_id = dep.index();
            let _ = write!(out, "\n  n{dep_id} -> n{id};");
        }
    }
    out.push_str("\n}");
    out
}
