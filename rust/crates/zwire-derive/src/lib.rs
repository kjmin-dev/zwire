//! Compile-time zero-dependency derives for `WireCodec`, `ReactiveStore`, and `SyncReactiveStore`.
extern crate proc_macro;

use core::fmt::Write as _;
use proc_macro::{Delimiter, Group, Ident, Literal, Punct, Spacing, Span, TokenStream, TokenTree};

struct DeriveError {
    span: Span,
    message: String,
}

impl DeriveError {
    fn new(span: Span, message: impl Into<String>) -> Self {
        Self {
            span,
            message: message.into(),
        }
    }

    fn into_compile_error(self) -> TokenStream {
        let s = self.span;
        let mut p1 = Punct::new(':', Spacing::Joint);
        p1.set_span(s);
        let mut p2 = Punct::new(':', Spacing::Alone);
        p2.set_span(s);
        let core_id = Ident::new("core", s);
        let mut p3 = Punct::new(':', Spacing::Joint);
        p3.set_span(s);
        let mut p4 = Punct::new(':', Spacing::Alone);
        p4.set_span(s);
        let ce = Ident::new("compile_error", s);
        let mut bang = Punct::new('!', Spacing::Alone);
        bang.set_span(s);
        let mut lit = Literal::string(&self.message);
        lit.set_span(s);
        let mut grp = Group::new(
            Delimiter::Parenthesis,
            TokenStream::from(TokenTree::Literal(lit)),
        );
        grp.set_span(s);
        let mut semi = Punct::new(';', Spacing::Alone);
        semi.set_span(s);
        TokenStream::from_iter([
            TokenTree::Punct(p1),
            TokenTree::Punct(p2),
            TokenTree::Ident(core_id),
            TokenTree::Punct(p3),
            TokenTree::Punct(p4),
            TokenTree::Ident(ce),
            TokenTree::Punct(bang),
            TokenTree::Group(grp),
            TokenTree::Punct(semi),
        ])
    }
}

/// Implements `WireCodec` for structs (named, tuple, unit) and enums, supporting generics,
/// `where` clauses, field `#[cfg(...)]`, and `#[wire(crate = ..., rename = "...", default, skip_if_none)]`.
#[proc_macro_derive(WireCodec, attributes(wire))]
pub fn wire_codec(input: TokenStream) -> TokenStream {
    expand_wire_codec(input).unwrap_or_else(DeriveError::into_compile_error)
}

/// Generates a `<StructName>Store` with per-field `Atom<Field>` handles, `new(scope, init)`,
/// `snapshot(scope)`, and batched `patch(scope, next)`.
///
/// Use `#[store(crate = zwire::core)]` to change the core crate path (defaults to `::zwire_core`).
#[proc_macro_derive(ReactiveStore, attributes(store))]
pub fn reactive_store(input: TokenStream) -> TokenStream {
    expand_reactive_store(input, false).unwrap_or_else(DeriveError::into_compile_error)
}

/// Generates a `<StructName>SyncStore` with per-field `SyncAtom<Field>` handles for `SyncScope`.
///
/// Use `#[store(crate = zwire::core)]` to change the core crate path (defaults to `::zwire_core`).
#[proc_macro_derive(SyncReactiveStore, attributes(store))]
pub fn sync_reactive_store(input: TokenStream) -> TokenStream {
    expand_reactive_store(input, true).unwrap_or_else(DeriveError::into_compile_error)
}

#[derive(Default)]
struct FieldWireOpts {
    rename: Option<String>,
    default: bool,
    skip_if_none: bool,
}

struct NamedField {
    cfgs: Vec<String>,
    vis: String,
    ident: String,
    ty: String,
    wire: FieldWireOpts,
}

struct TupleField {
    cfgs: Vec<String>,
    ty: String,
}

enum VariantKind {
    Unit,
    Tuple(Vec<TupleField>),
    Named(Vec<NamedField>),
}

struct EnumVariant {
    cfgs: Vec<String>,
    ident: String,
    wire_name: String,
    kind: VariantKind,
}

enum ItemKind {
    UnitStruct,
    TupleStruct(Vec<TupleField>),
    NamedStruct(Vec<NamedField>),
    Enum(Vec<EnumVariant>),
}

struct ParsedGenerics {
    /// Full `<'a, T: Foo, const N: usize>` (or empty).
    decl: String,
    /// Arguments `<'a, T, N>` for type application (or empty).
    args: String,
    /// Type parameter identifiers (e.g. `["T", "U"]`).
    type_params: Vec<String>,
    /// Existing `where` predicates without the `where` keyword (trimmed, no trailing comma).
    where_preds: String,
}

struct ParsedItem {
    crate_path: Option<String>,
    vis: String,
    name: String,
    name_span: Span,
    generics: ParsedGenerics,
    kind: ItemKind,
}

fn tokens_to_string(tokens: &[TokenTree]) -> String {
    tokens.iter().cloned().collect::<TokenStream>().to_string()
}

fn unquote_string_literal(lit: &str) -> Option<String> {
    if lit.len() >= 2 && lit.starts_with('"') && lit.ends_with('"') {
        let inner = &lit[1..lit.len() - 1];
        let mut out = String::with_capacity(inner.len());
        let mut chars = inner.chars();
        while let Some(c) = chars.next() {
            if c == '\\' {
                match chars.next()? {
                    '"' => out.push('"'),
                    '\\' => out.push('\\'),
                    'n' => out.push('\n'),
                    'r' => out.push('\r'),
                    't' => out.push('\t'),
                    other => {
                        out.push('\\');
                        out.push(other);
                    }
                }
            } else {
                out.push(c);
            }
        }
        Some(out)
    } else {
        None
    }
}

fn parse_crate_attr(
    attr: &Group,
    attr_name: &str,
    expected_err: &'static str,
    empty_err: &'static str,
) -> Result<Option<String>, DeriveError> {
    let mut tokens = attr.stream().into_iter();
    if tokens.next().is_some_and(|id| id.to_string() == attr_name) {
        let Some(TokenTree::Group(args)) = tokens.next() else {
            return Err(DeriveError::new(attr.span(), expected_err));
        };
        let mut args_it = args.stream().into_iter();
        if args_it.next().is_none_or(|id| id.to_string() != "crate")
            || args_it.next().is_none_or(|eq| eq.to_string() != "=")
        {
            return Err(DeriveError::new(args.span(), expected_err));
        }
        let path = args_it.collect::<TokenStream>().to_string();
        if path.is_empty() {
            return Err(DeriveError::new(args.span(), empty_err));
        }
        return Ok(Some(path));
    }
    Ok(None)
}

fn parse_field_wire_attr(attr: &Group, opts: &mut FieldWireOpts) -> Result<(), DeriveError> {
    let mut tokens = attr.stream().into_iter();
    if tokens.next().is_none_or(|id| id.to_string() != "wire") {
        return Ok(());
    }
    let Some(TokenTree::Group(args)) = tokens.next() else {
        return Err(DeriveError::new(
            attr.span(),
            "expected #[wire(rename = \"...\", default, skip_if_none)]",
        ));
    };
    let list: Vec<TokenTree> = args.stream().into_iter().collect();
    let mut i = 0;
    while i < list.len() {
        let TokenTree::Ident(key) = &list[i] else {
            return Err(DeriveError::new(
                list[i].span(),
                "expected wire attribute option (rename, default, or skip_if_none)",
            ));
        };
        match key.to_string().as_str() {
            "default" => {
                opts.default = true;
                i += 1;
            }
            "skip_if_none" => {
                opts.skip_if_none = true;
                i += 1;
            }
            "rename" => {
                if i + 2 >= list.len() || list[i + 1].to_string() != "=" {
                    return Err(DeriveError::new(
                        key.span(),
                        "expected #[wire(rename = \"...\")]",
                    ));
                }
                let raw = list[i + 2].to_string();
                let Some(renamed) = unquote_string_literal(&raw) else {
                    return Err(DeriveError::new(
                        list[i + 2].span(),
                        "expected string literal in #[wire(rename = \"...\")]",
                    ));
                };
                opts.rename = Some(renamed);
                i += 3;
            }
            other => {
                return Err(DeriveError::new(
                    key.span(),
                    format!("unknown #[wire(...)] option `{other}`"),
                ));
            }
        }
        if i < list.len() {
            if matches!(&list[i], TokenTree::Punct(p) if p.as_char() == ',') {
                i += 1;
            } else {
                return Err(DeriveError::new(
                    list[i].span(),
                    "expected `,` between #[wire(...)] options",
                ));
            }
        }
    }
    Ok(())
}

fn is_cfg_attr(attr: &Group) -> bool {
    attr.stream()
        .into_iter()
        .next()
        .is_some_and(|t| t.to_string() == "cfg")
}

fn parse_generics(tokens: &[TokenTree], idx: &mut usize) -> Result<ParsedGenerics, DeriveError> {
    let mut decl = String::new();
    let mut args = String::new();
    let mut type_params = Vec::new();
    let mut where_preds = String::new();

    if *idx < tokens.len() && matches!(&tokens[*idx], TokenTree::Punct(p) if p.as_char() == '<') {
        let start = *idx;
        let mut depth = 0usize;
        let mut end = start;
        while *idx < tokens.len() {
            match &tokens[*idx] {
                TokenTree::Punct(p) if p.as_char() == '<' => depth += 1,
                TokenTree::Punct(p) if p.as_char() == '>' => {
                    depth -= 1;
                    if depth == 0 {
                        end = *idx;
                        *idx += 1;
                        break;
                    }
                }
                _ => {}
            }
            *idx += 1;
        }
        if depth != 0 {
            return Err(DeriveError::new(
                tokens[start].span(),
                "unclosed generic parameter list",
            ));
        }
        decl = tokens_to_string(&tokens[start..=end]);

        // Split top-level comma-separated generic parameters inside `< ... >`.
        let inner = &tokens[start + 1..end];
        let mut arg_list = Vec::new();
        let mut p_start = 0;
        let mut p_depth = 0usize;
        for j in 0..=inner.len() {
            let at_end = j == inner.len();
            let is_comma = !at_end
                && p_depth == 0
                && matches!(&inner[j], TokenTree::Punct(p) if p.as_char() == ',');
            if !at_end {
                if matches!(&inner[j], TokenTree::Punct(p) if p.as_char() == '<') {
                    p_depth += 1;
                } else if matches!(&inner[j], TokenTree::Punct(p) if p.as_char() == '>') {
                    p_depth = p_depth.saturating_sub(1);
                }
            }
            if at_end || is_comma {
                let slice = &inner[p_start..j];
                p_start = j + 1;
                if slice.is_empty() {
                    continue;
                }
                // Skip leading attributes on generic param if any.
                let mut k = 0;
                while k + 1 < slice.len()
                    && matches!(&slice[k], TokenTree::Punct(p) if p.as_char() == '#')
                {
                    k += 2;
                }
                if k >= slice.len() {
                    continue;
                }
                if matches!(&slice[k], TokenTree::Punct(p) if p.as_char() == '\'')
                    && k + 1 < slice.len()
                {
                    arg_list.push(format!("'{}", slice[k + 1]));
                } else if matches!(&slice[k], TokenTree::Ident(id) if id.to_string() == "const")
                    && k + 1 < slice.len()
                {
                    arg_list.push(slice[k + 1].to_string());
                } else if let TokenTree::Ident(id) = &slice[k] {
                    let name = id.to_string();
                    type_params.push(name.clone());
                    arg_list.push(name);
                }
            }
        }
        if !arg_list.is_empty() {
            args = format!("<{}>", arg_list.join(", "));
        }
    }

    // Optional `where` clause before `{` or `;`
    if *idx < tokens.len()
        && matches!(&tokens[*idx], TokenTree::Ident(id) if id.to_string() == "where")
    {
        *idx += 1;
        let w_start = *idx;
        while *idx < tokens.len() {
            match &tokens[*idx] {
                TokenTree::Group(g) if g.delimiter() == Delimiter::Brace => break,
                TokenTree::Punct(p) if p.as_char() == ';' => break,
                _ => *idx += 1,
            }
        }
        tokens_to_string(&tokens[w_start..*idx])
            .trim()
            .trim_end_matches(',')
            .clone_into(&mut where_preds);
    }

    Ok(ParsedGenerics {
        decl,
        args,
        type_params,
        where_preds,
    })
}

fn split_top_level_commas(tokens: &[TokenTree]) -> Vec<&[TokenTree]> {
    let mut parts = Vec::new();
    let mut start = 0;
    let mut angle_depth = 0usize;
    for i in 0..=tokens.len() {
        let at_end = i == tokens.len();
        let is_comma = !at_end
            && angle_depth == 0
            && matches!(&tokens[i], TokenTree::Punct(p) if p.as_char() == ',');
        if !at_end {
            match &tokens[i] {
                TokenTree::Punct(p) if p.as_char() == '<' => angle_depth += 1,
                TokenTree::Punct(p) if p.as_char() == '>' => {
                    angle_depth = angle_depth.saturating_sub(1);
                }
                _ => {}
            }
        }
        if at_end || is_comma {
            let slice = &tokens[start..i];
            start = i + 1;
            if !slice.is_empty() {
                parts.push(slice);
            }
        }
    }
    parts
}

fn parse_named_fields(group: &Group) -> Result<Vec<NamedField>, DeriveError> {
    let tokens: Vec<TokenTree> = group.stream().into_iter().collect();
    let mut out = Vec::new();
    for entry in split_top_level_commas(&tokens) {
        let mut i = 0;
        let mut cfgs = Vec::new();
        let mut wire = FieldWireOpts::default();
        while i + 1 < entry.len() && matches!(&entry[i], TokenTree::Punct(p) if p.as_char() == '#')
        {
            if let TokenTree::Group(attr) = &entry[i + 1]
                && attr.delimiter() == Delimiter::Bracket
            {
                if is_cfg_attr(attr) {
                    cfgs.push(format!("#[{}]", attr.stream()));
                }
                parse_field_wire_attr(attr, &mut wire)?;
            }
            i += 2;
        }
        let mut vis_tokens = Vec::new();
        if i < entry.len() && matches!(&entry[i], TokenTree::Ident(id) if id.to_string() == "pub") {
            vis_tokens.push(entry[i].clone());
            i += 1;
            if i < entry.len()
                && matches!(&entry[i], TokenTree::Group(g) if g.delimiter() == Delimiter::Parenthesis)
            {
                vis_tokens.push(entry[i].clone());
                i += 1;
            }
        }
        if i >= entry.len() {
            return Err(DeriveError::new(group.span(), "expected field identifier"));
        }
        let TokenTree::Ident(ident) = &entry[i] else {
            return Err(DeriveError::new(
                entry[i].span(),
                "expected named field identifier",
            ));
        };
        i += 1;
        if i >= entry.len() || !matches!(&entry[i], TokenTree::Punct(p) if p.as_char() == ':') {
            return Err(DeriveError::new(
                ident.span(),
                "expected `:` after field name",
            ));
        }
        i += 1;
        let ty = tokens_to_string(&entry[i..]);
        if ty.is_empty() {
            return Err(DeriveError::new(ident.span(), "expected field type"));
        }
        out.push(NamedField {
            cfgs,
            vis: tokens_to_string(&vis_tokens),
            ident: ident.to_string(),
            ty,
            wire,
        });
    }
    Ok(out)
}

fn parse_tuple_fields(group: &Group) -> Result<Vec<TupleField>, DeriveError> {
    let tokens: Vec<TokenTree> = group.stream().into_iter().collect();
    let mut out = Vec::new();
    for entry in split_top_level_commas(&tokens) {
        let mut i = 0;
        let mut cfgs = Vec::new();
        while i + 1 < entry.len() && matches!(&entry[i], TokenTree::Punct(p) if p.as_char() == '#')
        {
            if let TokenTree::Group(attr) = &entry[i + 1]
                && attr.delimiter() == Delimiter::Bracket
                && is_cfg_attr(attr)
            {
                cfgs.push(format!("#[{}]", attr.stream()));
            }
            i += 2;
        }
        if i < entry.len() && matches!(&entry[i], TokenTree::Ident(id) if id.to_string() == "pub") {
            i += 1;
            if i < entry.len()
                && matches!(&entry[i], TokenTree::Group(g) if g.delimiter() == Delimiter::Parenthesis)
            {
                i += 1;
            }
        }
        let ty = tokens_to_string(&entry[i..]);
        if ty.is_empty() {
            return Err(DeriveError::new(group.span(), "expected tuple field type"));
        }
        out.push(TupleField { cfgs, ty });
    }
    Ok(out)
}

fn parse_enum_variants(group: &Group) -> Result<Vec<EnumVariant>, DeriveError> {
    let tokens: Vec<TokenTree> = group.stream().into_iter().collect();
    let mut out = Vec::new();
    for entry in split_top_level_commas(&tokens) {
        let mut i = 0;
        let mut cfgs = Vec::new();
        let mut wire = FieldWireOpts::default();
        while i + 1 < entry.len() && matches!(&entry[i], TokenTree::Punct(p) if p.as_char() == '#')
        {
            if let TokenTree::Group(attr) = &entry[i + 1]
                && attr.delimiter() == Delimiter::Bracket
            {
                if is_cfg_attr(attr) {
                    cfgs.push(format!("#[{}]", attr.stream()));
                }
                parse_field_wire_attr(attr, &mut wire)?;
            }
            i += 2;
        }
        if i >= entry.len() {
            continue;
        }
        let TokenTree::Ident(ident) = &entry[i] else {
            return Err(DeriveError::new(
                entry[i].span(),
                "expected enum variant identifier",
            ));
        };
        let v_name = ident.to_string();
        let wire_name = wire
            .rename
            .unwrap_or_else(|| v_name.trim_start_matches("r#").to_owned());
        i += 1;
        let kind = if i < entry.len() {
            match &entry[i] {
                TokenTree::Group(g) if g.delimiter() == Delimiter::Brace => {
                    VariantKind::Named(parse_named_fields(g)?)
                }
                TokenTree::Group(g) if g.delimiter() == Delimiter::Parenthesis => {
                    VariantKind::Tuple(parse_tuple_fields(g)?)
                }
                TokenTree::Punct(p) if p.as_char() == '=' => VariantKind::Unit,
                other => {
                    return Err(DeriveError::new(
                        other.span(),
                        "unsupported token in enum variant",
                    ));
                }
            }
        } else {
            VariantKind::Unit
        };
        out.push(EnumVariant {
            cfgs,
            ident: v_name,
            wire_name,
            kind,
        });
    }
    Ok(out)
}

fn parse_item(
    input: TokenStream,
    crate_attr_name: &str,
    expected_err: &'static str,
    empty_err: &'static str,
) -> Result<ParsedItem, DeriveError> {
    let tokens: Vec<TokenTree> = input.into_iter().collect();
    let mut i = 0;
    let mut crate_path = None;
    let mut vis_tokens = Vec::new();
    let mut is_enum = false;

    while i < tokens.len() {
        match &tokens[i] {
            TokenTree::Punct(p) if p.as_char() == '#' => {
                if i + 1 < tokens.len()
                    && let TokenTree::Group(attr) = &tokens[i + 1]
                    && attr.delimiter() == Delimiter::Bracket
                    && let Some(custom) =
                        parse_crate_attr(attr, crate_attr_name, expected_err, empty_err)?
                {
                    crate_path = Some(custom);
                }
                i += 2;
            }
            TokenTree::Ident(id) if id.to_string() == "pub" => {
                vis_tokens.push(tokens[i].clone());
                i += 1;
                if i < tokens.len()
                    && matches!(&tokens[i], TokenTree::Group(g) if g.delimiter() == Delimiter::Parenthesis)
                {
                    vis_tokens.push(tokens[i].clone());
                    i += 1;
                }
            }
            TokenTree::Ident(id) if id.to_string() == "struct" => {
                i += 1;
                break;
            }
            TokenTree::Ident(id) if id.to_string() == "enum" => {
                is_enum = true;
                i += 1;
                break;
            }
            _ => {
                i += 1;
            }
        }
    }

    if i >= tokens.len() {
        return Err(DeriveError::new(
            Span::call_site(),
            "expected struct or enum item",
        ));
    }
    let TokenTree::Ident(name_id) = &tokens[i] else {
        return Err(DeriveError::new(
            tokens[i].span(),
            "expected type identifier",
        ));
    };
    let name = name_id.to_string();
    let name_span = name_id.span();
    i += 1;

    let mut generics = parse_generics(&tokens, &mut i)?;
    let kind = if is_enum {
        let Some(TokenTree::Group(body)) = tokens.get(i) else {
            return Err(DeriveError::new(name_span, "expected enum body `{ ... }`"));
        };
        if body.delimiter() != Delimiter::Brace {
            return Err(DeriveError::new(
                body.span(),
                "expected enum body `{ ... }`",
            ));
        }
        ItemKind::Enum(parse_enum_variants(body)?)
    } else if let Some(tok) = tokens.get(i) {
        match tok {
            TokenTree::Group(g) if g.delimiter() == Delimiter::Brace => {
                ItemKind::NamedStruct(parse_named_fields(g)?)
            }
            TokenTree::Group(g) if g.delimiter() == Delimiter::Parenthesis => {
                let fields = parse_tuple_fields(g)?;
                i += 1;
                // Tuple structs can have a trailing `where` clause before `;`
                if i < tokens.len()
                    && matches!(&tokens[i], TokenTree::Ident(id) if id.to_string() == "where")
                {
                    let extra = parse_generics(&tokens, &mut i)?;
                    if !extra.where_preds.is_empty() {
                        if generics.where_preds.is_empty() {
                            generics.where_preds = extra.where_preds;
                        } else {
                            generics.where_preds =
                                format!("{}, {}", generics.where_preds, extra.where_preds);
                        }
                    }
                }
                ItemKind::TupleStruct(fields)
            }
            TokenTree::Punct(p) if p.as_char() == ';' => ItemKind::UnitStruct,
            other => {
                return Err(DeriveError::new(
                    other.span(),
                    "unsupported struct body syntax",
                ));
            }
        }
    } else {
        ItemKind::UnitStruct
    };

    Ok(ParsedItem {
        crate_path,
        vis: tokens_to_string(&vis_tokens),
        name,
        name_span,
        generics,
        kind,
    })
}

fn build_where_clause(generics: &ParsedGenerics, extra_bound: &str) -> String {
    let mut preds = Vec::new();
    if !generics.where_preds.is_empty() {
        preds.push(generics.where_preds.clone());
    }
    for tp in &generics.type_params {
        preds.push(format!("{tp}: {extra_bound}"));
    }
    if preds.is_empty() {
        String::new()
    } else {
        format!("where {}", preds.join(", "))
    }
}

fn format_cfgs(cfgs: &[String]) -> String {
    if cfgs.is_empty() {
        String::new()
    } else {
        format!("{} ", cfgs.join(" "))
    }
}

fn wire_field_key(f: &NamedField) -> String {
    f.wire
        .rename
        .clone()
        .unwrap_or_else(|| f.ident.trim_start_matches("r#").to_owned())
}

fn emit_named_to_wire(fields: &[NamedField], path: &str, prefix: &str) -> String {
    let mut body = format!("let mut __map = {path}::WireValue::__derive_object_new();");
    for f in fields {
        let cfg = format_cfgs(&f.cfgs);
        let key = wire_field_key(f);
        let ident = &f.ident;
        let ty = &f.ty;
        if f.wire.skip_if_none {
            let _ = write!(
                body,
                "{cfg}{{ let __v = <{ty} as {path}::WireCodec>::to_wire({prefix}{ident}); if !__v.is_null() {{ {path}::WireValue::__derive_insert(&mut __map, {key:?}, __v); }} }}"
            );
        } else {
            let _ = write!(
                body,
                "{cfg}{{ {path}::WireValue::__derive_insert(&mut __map, {key:?}, <{ty} as {path}::WireCodec>::to_wire({prefix}{ident})); }}"
            );
        }
    }
    let _ = write!(body, "{path}::WireValue::Object(__map)");
    body
}

fn emit_named_from_wire(fields: &[NamedField], path: &str, ctor: &str) -> String {
    let mut field_inits = String::new();
    for f in fields {
        let cfg = format_cfgs(&f.cfgs);
        let key = wire_field_key(f);
        let ident = &f.ident;
        let ty = &f.ty;
        if f.wire.default || f.wire.skip_if_none {
            let _ = write!(
                field_inits,
                "{cfg}{ident}: match __fields.get({key:?}) {{ ::core::option::Option::Some(__v) => <{ty} as {path}::WireCodec>::from_wire(__v)?, ::core::option::Option::None => ::core::default::Default::default() }},"
            );
        } else {
            let _ = write!(
                field_inits,
                "{cfg}{ident}: <{ty} as {path}::WireCodec>::from_wire(__fields.get({key:?}).ok_or({path}::WireError::MissingField({key:?}))?)?,"
            );
        }
    }
    format!(
        "let __fields = __obj_val.as_object().ok_or({path}::WireError::TypeMismatch {{ expected: \"Object\" }})?; let _ = __fields; ::core::result::Result::Ok({ctor} {{ {field_inits} }})"
    )
}

fn expand_wire_codec(input: TokenStream) -> Result<TokenStream, DeriveError> {
    let item = parse_item(
        input,
        "wire",
        "expected #[wire(crate = path)]",
        "expected protocol crate path",
    )?;
    let path = item
        .crate_path
        .unwrap_or_else(|| String::from("::zwire_protocol"));
    let name = &item.name;
    let decl = &item.generics.decl;
    let args = &item.generics.args;
    let where_clause = build_where_clause(&item.generics, &format!("{path}::WireCodec"));

    let (to_wire_body, from_wire_body) = match &item.kind {
        ItemKind::UnitStruct => (
            format!("{path}::WireValue::Null"),
            format!(
                "match value {{ {path}::WireValue::Null => ::core::result::Result::Ok(Self), _ => ::core::result::Result::Err({path}::WireError::TypeMismatch {{ expected: \"Null\" }}) }}"
            ),
        ),
        ItemKind::TupleStruct(fields) => {
            let mut to = format!("let mut __arr = {path}::WireValue::__derive_vec_new();");
            for (idx, f) in fields.iter().enumerate() {
                let cfg = format_cfgs(&f.cfgs);
                let ty = &f.ty;
                let _ = write!(
                    to,
                    "{cfg}__arr.push(<{ty} as {path}::WireCodec>::to_wire(&self.{idx}));"
                );
            }
            let _ = write!(to, "{path}::WireValue::Array(__arr)");

            let mut from = format!(
                "let __arr = value.as_array().ok_or({path}::WireError::TypeMismatch {{ expected: \"Array\" }})?; let mut __iter = __arr.iter();"
            );
            let mut inits = String::new();
            for f in fields {
                let cfg = format_cfgs(&f.cfgs);
                let ty = &f.ty;
                let _ = write!(
                    inits,
                    "{cfg}<{ty} as {path}::WireCodec>::from_wire(__iter.next().ok_or({path}::WireError::TypeMismatch {{ expected: \"tuple element\" }})?)?,"
                );
            }
            let _ = write!(
                from,
                "let __res = Self({inits}); if __iter.next().is_some() {{ return ::core::result::Result::Err({path}::WireError::TypeMismatch {{ expected: \"exact tuple length\" }}); }} ::core::result::Result::Ok(__res)"
            );
            (to, from)
        }
        ItemKind::NamedStruct(fields) => {
            let to = emit_named_to_wire(fields, &path, "&self.");
            let from = format!(
                "let __obj_val = value; {}",
                emit_named_from_wire(fields, &path, "Self")
            );
            (to, from)
        }
        ItemKind::Enum(variants) => {
            let mut to_arms = String::new();
            let mut unit_from_arms = String::new();
            let mut obj_from_arms = String::new();
            for v in variants {
                let cfg = format_cfgs(&v.cfgs);
                let v_ident = &v.ident;
                let w_name = &v.wire_name;
                match &v.kind {
                    VariantKind::Unit => {
                        let _ = write!(
                            to_arms,
                            "{cfg}Self::{v_ident} => {path}::WireValue::__derive_string({w_name:?}),"
                        );
                        let _ = write!(
                            unit_from_arms,
                            "{cfg}{w_name:?} => ::core::result::Result::Ok(Self::{v_ident}),"
                        );
                    }
                    VariantKind::Tuple(fields) => {
                        let binds: Vec<String> =
                            (0..fields.len()).map(|k| format!("__f{k}")).collect();
                        let mut push_code =
                            format!("let mut __arr = {path}::WireValue::__derive_vec_new();");
                        for (k, f) in fields.iter().enumerate() {
                            let fcfg = format_cfgs(&f.cfgs);
                            let ty = &f.ty;
                            let _ = write!(
                                push_code,
                                "{fcfg}__arr.push(<{ty} as {path}::WireCodec>::to_wire(__f{k}));"
                            );
                        }
                        let _ = write!(
                            to_arms,
                            "{cfg}Self::{v_ident}({}) => {{ {push_code} let mut __outer = {path}::WireValue::__derive_object_new(); {path}::WireValue::__derive_insert(&mut __outer, {w_name:?}, {path}::WireValue::Array(__arr)); {path}::WireValue::Object(__outer) }},",
                            binds.join(", ")
                        );

                        let mut dec_inits = String::new();
                        for f in fields {
                            let fcfg = format_cfgs(&f.cfgs);
                            let ty = &f.ty;
                            let _ = write!(
                                dec_inits,
                                "{fcfg}<{ty} as {path}::WireCodec>::from_wire(__iter.next().ok_or({path}::WireError::TypeMismatch {{ expected: \"variant tuple element\" }})?)?,"
                            );
                        }
                        let _ = write!(
                            obj_from_arms,
                            "{cfg}{w_name:?} => {{ let __arr = __payload.as_array().ok_or({path}::WireError::TypeMismatch {{ expected: \"Array\" }})?; let mut __iter = __arr.iter(); let __res = Self::{v_ident}({dec_inits}); if __iter.next().is_some() {{ return ::core::result::Result::Err({path}::WireError::TypeMismatch {{ expected: \"exact variant tuple length\" }}); }} ::core::result::Result::Ok(__res) }},"
                        );
                    }
                    VariantKind::Named(fields) => {
                        let mut pat_fields = String::new();
                        for f in fields {
                            let fcfg = format_cfgs(&f.cfgs);
                            let id = &f.ident;
                            let _ = write!(pat_fields, "{fcfg}{id}, ");
                        }
                        let inner_to = emit_named_to_wire(fields, &path, "");
                        let _ = write!(
                            to_arms,
                            "{cfg}Self::{v_ident} {{ {pat_fields} }} => {{ let __inner = {{ {inner_to} }}; let mut __outer = {path}::WireValue::__derive_object_new(); {path}::WireValue::__derive_insert(&mut __outer, {w_name:?}, __inner); {path}::WireValue::Object(__outer) }},"
                        );
                        let inner_from =
                            emit_named_from_wire(fields, &path, &format!("Self::{v_ident}"));
                        let _ = write!(
                            obj_from_arms,
                            "{cfg}{w_name:?} => {{ let __obj_val = __payload; {inner_from} }},"
                        );
                    }
                }
            }
            let to = format!("match self {{ {to_arms} }}");
            let from = format!(
                "match value {{ {path}::WireValue::String(__tag) => match __tag.as_str() {{ {unit_from_arms} _ => ::core::result::Result::Err({path}::WireError::TypeMismatch {{ expected: \"known enum variant\" }}) }}, {path}::WireValue::Object(__map) if __map.len() == 1 => {{ let (__tag, __payload) = __map.iter().next().expect(\"single entry\"); match __tag.as_str() {{ {obj_from_arms} _ => ::core::result::Result::Err({path}::WireError::TypeMismatch {{ expected: \"known enum variant\" }}) }} }}, _ => ::core::result::Result::Err({path}::WireError::TypeMismatch {{ expected: \"enum variant string or single-entry object\" }}) }}"
            );
            (to, from)
        }
    };

    let code = format!(
        "impl{decl} {path}::WireCodec for {name}{args} {where_clause} {{ fn to_wire(&self) -> {path}::WireValue {{ {to_wire_body} }} fn from_wire(value: &{path}::WireValue) -> ::core::result::Result<Self, {path}::WireError> {{ {from_wire_body} }} }}"
    );
    code.parse().map_err(|_| {
        DeriveError::new(
            item.name_span,
            "could not generate WireCodec implementation",
        )
    })
}

fn expand_reactive_store(input: TokenStream, sync_store: bool) -> Result<TokenStream, DeriveError> {
    let item = parse_item(
        input,
        "store",
        "expected #[store(crate = path)]",
        "expected core crate path",
    )?;
    let path = item
        .crate_path
        .unwrap_or_else(|| String::from("::zwire_core"));
    let ItemKind::NamedStruct(fields) = &item.kind else {
        return Err(DeriveError::new(
            item.name_span,
            if sync_store {
                "SyncReactiveStore requires a named-field struct"
            } else {
                "ReactiveStore requires a named-field struct"
            },
        ));
    };

    let vis = &item.vis;
    let name = &item.name;
    let store_name = if sync_store {
        format!("{name}SyncStore")
    } else {
        format!("{name}Store")
    };
    let atom_ty = if sync_store { "SyncAtom" } else { "Atom" };
    let scope_ty = if sync_store { "SyncScope" } else { "Scope" };
    let decl = &item.generics.decl;
    let args = &item.generics.args;

    let struct_bound = if sync_store {
        "::core::marker::Send + ::core::marker::Sync + 'static"
    } else {
        "'static"
    };
    let struct_where = build_where_clause(&item.generics, struct_bound);
    let impl_bound = if sync_store {
        "::core::cmp::PartialEq + ::core::clone::Clone + ::core::marker::Send + ::core::marker::Sync + 'static"
    } else {
        "::core::cmp::PartialEq + ::core::clone::Clone + 'static"
    };
    let impl_where = build_where_clause(&item.generics, impl_bound);

    let mut struct_fields = String::new();
    let mut new_inits = String::new();
    let mut snap_inits = String::new();
    let mut patch_stmts = String::new();

    for f in fields {
        let cfg = format_cfgs(&f.cfgs);
        let fvis = &f.vis;
        let ident = &f.ident;
        let ty = &f.ty;
        let _ = write!(
            struct_fields,
            "{cfg}#[doc = concat!(\"Reactive atom for the `\", stringify!({ident}), \"` field.\")] {fvis} {ident}: {path}::{atom_ty}<{ty}>,"
        );
        let _ = write!(new_inits, "{cfg}{ident}: scope.atom(init.{ident}),");
        let _ = write!(snap_inits, "{cfg}{ident}: scope.get(self.{ident}),");
        let _ = write!(patch_stmts, "{cfg}scope.set(self.{ident}, next.{ident});");
    }

    let (derive_attr, manual_copy_impls) = if item.generics.type_params.is_empty() {
        (
            "#[derive(::core::fmt::Debug, ::core::clone::Clone, ::core::marker::Copy)]",
            String::new(),
        )
    } else {
        (
            "#[derive(::core::fmt::Debug)]",
            format!(
                "#[expect(clippy::expl_impl_clone_on_copy, reason = \"generic reactive store is Copy regardless of T: Copy\")] \
                 impl{decl} ::core::clone::Clone for {store_name}{args} {struct_where} {{ fn clone(&self) -> Self {{ *self }} }} \
                 impl{decl} ::core::marker::Copy for {store_name}{args} {struct_where} {{}}"
            ),
        )
    };

    let code = format!(
        "#[doc = concat!(\"Fine-grained reactive store for [`\", stringify!({name}), \"`].\")] \
         {derive_attr} \
         {vis} struct {store_name}{decl} {struct_where} {{ {struct_fields} }} \
         {manual_copy_impls} \
         impl{decl} {store_name}{args} {impl_where} {{ \
             #[doc = \"Allocates per-field reactive atoms from an initial struct snapshot.\"] \
             pub fn new(scope: &{path}::{scope_ty}, init: {name}{args}) -> Self {{ let _ = scope; Self {{ {new_inits} }} }} \
             #[doc = \"Reads and clones every field into a plain struct snapshot.\"] \
             pub fn snapshot(&self, scope: &{path}::{scope_ty}) -> {name}{args} {{ let _ = scope; {name} {{ {snap_inits} }} }} \
             #[doc = \"Updates all fields inside a single reactive batch.\"] \
             pub fn patch(&self, scope: &{path}::{scope_ty}, next: {name}{args}) {{ scope.batch(|| {{ {patch_stmts} }}); }} \
         }}"
    );

    code.parse().map_err(|_| {
        DeriveError::new(
            item.name_span,
            "could not generate reactive store implementation",
        )
    })
}
