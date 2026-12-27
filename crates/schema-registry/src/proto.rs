//! Protobuf schemas as the registry wants them: one `.proto` file as text, and each import as a schema of its own.
//!
//! A registry takes an encoded descriptor as well. But what it makes of that is not what it makes of the file, so the
//! same message would have two schemas (G-10).

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write;

use base64::Engine;
use base64::prelude::BASE64_STANDARD;
use prost::Message;
use prost_types::field_descriptor_proto::{Label, Type};
use prost_types::{
    DescriptorProto, EnumDescriptorProto, FieldDescriptorProto, FileDescriptorProto,
    FileDescriptorSet, field_options,
};

/// Imports that every registry knows.
const BUILT_IN: [&str; 2] = ["google/protobuf/", "confluent/"];
const MAX_NUMBER: i32 = 1 << 29;

#[derive(Debug, thiserror::Error)]
pub enum ProtoError {
    #[error("these are not descriptors: {0}")]
    Invalid(#[from] prost::DecodeError),
    #[error("there is no descriptor for the message {0}")]
    NoMessage(String),
    #[error(
        "{file} imports {import}, and there is no descriptor for it. Build them with all imports included"
    )]
    NoImport { file: String, import: String },
}

/// The files of an application.
#[derive(Debug, Default)]
pub struct ProtoSchemas {
    files: BTreeMap<String, FileDescriptorProto>,
}

/// A file, ready to be registered.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct ProtoFile {
    pub name: String,
    pub text: String,
    pub imports: Vec<String>,
    pub shape: Shape,
}

/// Where a message is.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Found {
    pub file: String,
    pub path: Vec<i32>,
}

impl ProtoSchemas {
    /// Takes one or more encoded `FileDescriptorSet` one after the other.
    pub fn new(descriptors: &[u8]) -> Result<Self, ProtoError> {
        let all = FileDescriptorSet::decode(descriptors)?.file;
        let files = all.into_iter().map(|f| (f.name().to_string(), f)).collect();
        Ok(ProtoSchemas { files })
    }

    pub(crate) fn find(&self, message: &str) -> Result<Found, ProtoError> {
        let found = self.files.values().find_map(|f| {
            let path = path_of(&f.message_type, within(f.package(), message)?)?;
            let file = f.name().to_string();
            Some(Found { file, path })
        });
        found.ok_or_else(|| ProtoError::NoMessage(message.to_string()))
    }

    /// A file and everything that it needs, imports first.
    pub(crate) fn with_imports(&self, file: &str) -> Result<Vec<ProtoFile>, ProtoError> {
        let (mut done, mut out) = (BTreeSet::new(), Vec::new());
        self.add(file, &mut done, &mut out)?;
        Ok(out)
    }

    fn add(
        &self,
        name: &str,
        done: &mut BTreeSet<String>,
        out: &mut Vec<ProtoFile>,
    ) -> Result<(), ProtoError> {
        // Files cannot import each other in a circle, and this ends even if they do.
        if !done.insert(name.to_string()) {
            return Ok(());
        }
        let file = &self.files[name];
        let mut used = BTreeSet::new();
        file.message_type
            .iter()
            .for_each(|m| types_of(m, &mut used));
        file.extension
            .iter()
            .for_each(|f| field_types(f, &mut used));
        let mut imports = Vec::new();
        for (i, import) in file.dependency.iter().enumerate() {
            let public = file.public_dependency.contains(&(i as i32));
            let known = BUILT_IN.iter().any(|b| import.starts_with(b));
            match self.files.contains_key(import) {
                // Others are only for options, which we do not write.
                true if !public && !self.has_any(import, &used) => continue,
                false if !known => {
                    return Err(ProtoError::NoImport {
                        file: name.to_string(),
                        import: import.clone(),
                    });
                }
                _ => {}
            }
            if !known {
                self.add(import, done, out)?;
            }
            imports.push((import.clone(), public, known));
        }
        let text =
            print(file, &imports).unwrap_or_else(|| BASE64_STANDARD.encode(file.encode_to_vec()));
        out.push(ProtoFile {
            name: name.to_string(),
            text,
            imports: (imports.into_iter().filter(|i| !i.2).map(|i| i.0)).collect(),
            shape: Shape::of(file),
        });
        Ok(())
    }

    /// Whether a file, or one that it passes on, has one of these types.
    fn has_any(&self, file: &str, types: &BTreeSet<String>) -> bool {
        let mut left = vec![file];
        let mut seen = BTreeSet::new();
        while let Some(name) = left.pop() {
            let Some(f) = self.files.get(name).filter(|_| seen.insert(name)) else {
                continue;
            };
            let has = |t: &String| {
                let Some(name) = within(f.package(), &t[1..]) else {
                    return false;
                };
                path_of(&f.message_type, name).is_some() || has_enum(f, name)
            };
            if types.iter().any(has) {
                return true;
            }
            left.extend(
                f.public_dependency
                    .iter()
                    .filter_map(|i| f.dependency.get(*i as usize))
                    .map(String::as_str),
            );
        }
        false
    }
}

/// The name of a type in its package.
fn within<'a>(package: &str, name: &'a str) -> Option<&'a str> {
    match package {
        "" => Some(name),
        _ => name.strip_prefix(package)?.strip_prefix('.'),
    }
}

fn is_map_entry(m: &DescriptorProto) -> bool {
    m.options.as_ref().is_some_and(|o| o.map_entry())
}

/// The position of each message on the way. We write nested messages before the fields. So the entries of maps, which are
/// messages too, come last, and it does not matter whether a reader counts them.
fn path_of(messages: &[DescriptorProto], name: &str) -> Option<Vec<i32>> {
    let (first, rest) = name
        .split_once('.')
        .map_or((name, None), |(a, b)| (a, Some(b)));
    let mut real = messages.iter().filter(|m| !is_map_entry(m));
    let at = real.clone().position(|m| m.name() == first)?;
    let mut path = vec![at as i32];
    if let Some(rest) = rest {
        path.extend(path_of(&real.nth(at)?.nested_type, rest)?);
    }
    Some(path)
}

fn has_enum(file: &FileDescriptorProto, name: &str) -> bool {
    let (path, last) = name
        .rsplit_once('.')
        .map_or((None, name), |(a, b)| (Some(a), b));
    let enums = match path {
        None => Some(&file.enum_type),
        Some(path) => message_at(&file.message_type, path).map(|m| &m.enum_type),
    };
    enums.is_some_and(|all| all.iter().any(|e| e.name() == last))
}

fn message_at<'a>(messages: &'a [DescriptorProto], name: &str) -> Option<&'a DescriptorProto> {
    let (first, rest) = name
        .split_once('.')
        .map_or((name, None), |(a, b)| (a, Some(b)));
    let m = messages.iter().find(|m| m.name() == first)?;
    match rest {
        None => Some(m),
        Some(rest) => message_at(&m.nested_type, rest),
    }
}

fn field_types(f: &FieldDescriptorProto, out: &mut BTreeSet<String>) {
    for name in [f.type_name(), f.extendee()] {
        if name.starts_with('.') {
            out.insert(name.to_string());
        }
    }
}

fn types_of(m: &DescriptorProto, out: &mut BTreeSet<String>) {
    m.field
        .iter()
        .chain(&m.extension)
        .for_each(|f| field_types(f, out));
    m.nested_type.iter().for_each(|n| types_of(n, out));
}

/// What a file says about the bytes of its messages, without names of files, comments, options and the order of things.
/// Two files with the same shape are the same schema for us, whoever has written them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Shape(Types);

type Types = BTreeMap<String, BTreeMap<i32, Vec<Part>>>;

/// A part of what is said about a field.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Part {
    Text(String),
    /// The name of a message or enum.
    Type(String),
}

impl Shape {
    pub fn of(file: &FileDescriptorProto) -> Self {
        let mut types = BTreeMap::new();
        let proto3 = file.syntax() == "proto3";
        file.message_type
            .iter()
            .for_each(|m| shape_of(m, file.package(), proto3, &mut types));
        file.enum_type
            .iter()
            .for_each(|e| enum_shape(e, file.package(), &mut types));
        Shape(types)
    }

    /// From what the registry returns for `format=serialized`.
    pub fn stored(text: &str) -> Option<(Self, FileDescriptorProto)> {
        let file = BASE64_STANDARD.decode(text.trim()).ok()?;
        let file = FileDescriptorProto::decode(&file[..]).ok()?;
        Some((Self::of(&file), file))
    }

    /// Whether one from the registry is the same as this one. The registry of Confluent has names of types as they are
    /// in the text, so `Money` can be `.common.Money`.
    pub fn fits(&self, stored: &Shape) -> bool {
        let same = |ours: &Part, theirs: &Part| match (ours, theirs) {
            (Part::Type(ours), Part::Type(theirs)) => {
                let theirs = theirs.trim_start_matches('.');
                ours.strip_suffix(theirs)
                    .is_some_and(|before| before.is_empty() || before.ends_with('.'))
            }
            (ours, theirs) => ours == theirs,
        };
        let all = |a: &Vec<Part>, b: &Vec<Part>| {
            a.len() == b.len() && a.iter().zip(b).all(|(a, b)| same(a, b))
        };
        let fields = |a: &BTreeMap<i32, Vec<Part>>, b: &BTreeMap<i32, Vec<Part>>| {
            a.len() == b.len() && a.iter().zip(b).all(|(a, b)| a.0 == b.0 && all(a.1, b.1))
        };
        self.0.len() == stored.0.len()
            && self
                .0
                .iter()
                .zip(&stored.0)
                .all(|(a, b)| a.0 == b.0 && fields(a.1, b.1))
    }
}

/// Where a message is in a file that somebody else has written. `None` if readers do not agree on that: some count the
/// entries of maps, and we do not know what comes first in their text.
pub(crate) fn path_in(file: &FileDescriptorProto, message: &str) -> Option<Vec<i32>> {
    let name = within(file.package(), message)?;
    if let Some((outer, _)) = name.rsplit_once('.') {
        let mut end = outer.len();
        loop {
            if message_at(&file.message_type, &outer[..end])?
                .nested_type
                .iter()
                .any(is_map_entry)
            {
                return None;
            }
            match outer[..end].rfind('.') {
                Some(at) => end = at,
                None => break,
            }
        }
    }
    path_of(&file.message_type, name)
}

fn enum_shape(e: &EnumDescriptorProto, scope: &str, out: &mut Types) {
    let mut values: BTreeMap<i32, Vec<&str>> = BTreeMap::new();
    for v in &e.value {
        values.entry(v.number()).or_default().push(v.name());
    }
    let values = values.into_iter().map(|(n, mut names)| {
        names.sort_unstable();
        (n, vec![Part::Text(names.join(" "))])
    });
    out.insert(format!("enum {scope}.{}", e.name()), values.collect());
}

fn shape_of(m: &DescriptorProto, scope: &str, proto3: bool, out: &mut Types) {
    let scope = format!("{scope}.{}", m.name());
    let fields = m.field.iter().map(|f| {
        let oneof = f.oneof_index.filter(|_| !f.proto3_optional());
        let oneof = oneof
            .and_then(|i| m.oneof_decl.get(i as usize))
            .map_or("", |o| o.name());
        let map = map_entry(m, f);
        let label = match f.label() {
            _ if map.is_some() || !oneof.is_empty() => "",
            Label::Repeated => "repeated",
            Label::Required => "required",
            Label::Optional if f.proto3_optional() || !proto3 => "optional",
            Label::Optional => "",
        };
        let what = format!("{label} {} {oneof} {}", f.name(), f.default_value());
        let mut parts = vec![Part::Text(what)];
        let types = match map {
            Some((key, value)) => vec![key, value],
            None => vec![f],
        };
        // The registry of Confluent leaves out whether it is a message or an enum.
        parts.extend(types.into_iter().map(|f| match f.type_name() {
            "" => Part::Text(type_name(f).unwrap_or_default()),
            name => Part::Type(name.to_string()),
        }));
        (f.number(), parts)
    });
    out.insert(format!("message {scope}"), fields.collect());
    let nested = m.nested_type.iter().filter(|n| !is_map_entry(n));
    nested.for_each(|n| shape_of(n, &scope, proto3, out));
    m.enum_type.iter().for_each(|e| enum_shape(e, &scope, out));
}

fn type_name(f: &FieldDescriptorProto) -> Option<String> {
    let name = match f.r#type() {
        Type::Double => "double",
        Type::Float => "float",
        Type::Int64 => "int64",
        Type::Uint64 => "uint64",
        Type::Int32 => "int32",
        Type::Fixed64 => "fixed64",
        Type::Fixed32 => "fixed32",
        Type::Bool => "bool",
        Type::String => "string",
        Type::Bytes => "bytes",
        Type::Uint32 => "uint32",
        Type::Sfixed32 => "sfixed32",
        Type::Sfixed64 => "sfixed64",
        Type::Sint32 => "sint32",
        Type::Sint64 => "sint64",
        Type::Message | Type::Enum => f.type_name(),
        Type::Group => return None,
    };
    Some(name.to_string())
}

/// The key and value of the entries, if the field is a map.
fn map_entry<'a>(
    m: &'a DescriptorProto,
    f: &FieldDescriptorProto,
) -> Option<(&'a FieldDescriptorProto, &'a FieldDescriptorProto)> {
    let name = f.type_name().rsplit('.').next().filter(|n| !n.is_empty())?;
    let entry = m
        .nested_type
        .iter()
        .find(|n| is_map_entry(n) && n.name() == name)?;
    let of = |number| entry.field.iter().find(|f| f.number() == number);
    Some((of(1)?, of(2)?))
}

/// `map<string, int32>`, if the field is one.
fn map_type(m: &DescriptorProto, f: &FieldDescriptorProto) -> Option<String> {
    let (key, value) = map_entry(m, f)?;
    Some(format!("map<{}, {}>", type_name(key)?, type_name(value)?))
}

/// The file as text, or `None` if it has something that is so old or new that we cannot write it. Options are left out,
/// except for those that say how to read the bytes or JSON, and which names other languages use.
fn print(file: &FileDescriptorProto, imports: &[(String, bool, bool)]) -> Option<String> {
    let syntax = match file.syntax() {
        "" | "proto2" => "proto2",
        "proto3" => "proto3",
        _ => return None,
    };
    let mut p = Printer {
        out: String::new(),
        depth: 0,
        proto3: syntax == "proto3",
    };
    p.line(format_args!("syntax = {};", quoted(syntax)));
    if !file.package().is_empty() {
        p.line(format_args!("package {};", file.package()));
    }
    for (name, public, _) in imports {
        let public = if *public { "public " } else { "" };
        p.line(format_args!("import {public}{};", quoted(name)));
    }
    if let Some(o) = &file.options {
        let texts = [
            ("java_package", &o.java_package),
            ("java_outer_classname", &o.java_outer_classname),
            ("go_package", &o.go_package),
            ("csharp_namespace", &o.csharp_namespace),
        ];
        for (name, value) in texts {
            if let Some(value) = value {
                p.line(format_args!("option {name} = {};", quoted(value)));
            }
        }
        if o.java_multiple_files() {
            p.line(format_args!("option java_multiple_files = true;"));
        }
    }
    file.message_type.iter().try_for_each(|m| p.message(m))?;
    file.enum_type.iter().for_each(|e| p.enumeration(e));
    p.extensions(&file.extension)?;
    Some(p.out)
}

fn quoted(text: &str) -> String {
    let mut out = String::from("\"");
    for c in text.chars() {
        match c {
            '"' | '\\' => out.extend(['\\', c]),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if c.is_ascii_control() => {
                let _ = write!(out, "\\{:03o}", c as u32);
            }
            c => out.push(c),
        }
    }
    out + "\""
}

/// The name of a field in JSON, if nobody says otherwise.
fn json_name(name: &str) -> String {
    let mut upper = false;
    let mut out = String::new();
    for c in name.chars() {
        match c {
            '_' => upper = true,
            c if std::mem::take(&mut upper) => out.push(c.to_ascii_uppercase()),
            c => out.push(c),
        }
    }
    out
}

struct Printer {
    out: String,
    depth: usize,
    proto3: bool,
}

impl Printer {
    fn line(&mut self, line: std::fmt::Arguments<'_>) {
        let _ = writeln!(self.out, "{:1$}{line}", "", self.depth * 2);
    }

    fn open(&mut self, line: std::fmt::Arguments<'_>) {
        self.line(format_args!("{line} {{"));
        self.depth += 1;
    }

    fn close(&mut self) {
        self.depth -= 1;
        self.line(format_args!("}}"));
    }

    fn message(&mut self, m: &DescriptorProto) -> Option<()> {
        let options = m.options.as_ref();
        if options.is_some_and(|o| o.message_set_wire_format()) {
            return None;
        }
        self.open(format_args!("message {}", m.name()));
        if options.is_some_and(|o| o.deprecated()) {
            self.line(format_args!("option deprecated = true;"));
        }
        for n in m.nested_type.iter().filter(|n| !is_map_entry(n)) {
            self.message(n)?;
        }
        m.enum_type.iter().for_each(|e| self.enumeration(e));
        self.reserved(
            m.reserved_range.iter().map(|r| (r.start(), r.end() - 1)),
            MAX_NUMBER - 1,
            &m.reserved_name,
        );
        for r in &m.extension_range {
            let range = range(r.start(), r.end() - 1, MAX_NUMBER - 1);
            self.line(format_args!("extensions {range};"));
        }
        for f in &m.field {
            // One that only exists because of `optional` is not in the text.
            let of = f.oneof_index.filter(|_| !f.proto3_optional());
            let Some(of) = of else {
                self.field(Some(m), f, false)?;
                continue;
            };
            let mut all = m.field.iter().filter(|f| f.oneof_index == Some(of));
            // All of it where the first one is.
            if all.clone().next() == Some(f) {
                self.open(format_args!(
                    "oneof {}",
                    m.oneof_decl.get(of as usize)?.name()
                ));
                all.try_for_each(|f| self.field(Some(m), f, true))?;
                self.close();
            }
        }
        self.extensions(&m.extension)?;
        self.close();
        Some(())
    }

    fn extensions(&mut self, all: &[FieldDescriptorProto]) -> Option<()> {
        for f in all {
            self.open(format_args!("extend {}", f.extendee()));
            self.field(None, f, false)?;
            self.close();
        }
        Some(())
    }

    fn field(
        &mut self,
        of: Option<&DescriptorProto>,
        f: &FieldDescriptorProto,
        oneof: bool,
    ) -> Option<()> {
        let map = of.and_then(|m| map_type(m, f));
        let label = match f.label() {
            _ if oneof || map.is_some() => "",
            Label::Repeated => "repeated ",
            Label::Required => "required ",
            Label::Optional if self.proto3 && !f.proto3_optional() => "",
            Label::Optional => "optional ",
        };
        let ty = map.or_else(|| type_name(f))?;
        let mut options = Vec::new();
        if let Some(default) = &f.default_value {
            options.push(match f.r#type() {
                Type::String => format!("default = {}", quoted(default)),
                // Special bytes are written in the way of C already.
                Type::Bytes => format!("default = \"{default}\""),
                _ => format!("default = {default}"),
            });
        }
        if f.json_name
            .as_ref()
            .is_some_and(|n| *n != json_name(f.name()))
            && of.is_some()
        {
            options.push(format!("json_name = {}", quoted(f.json_name())));
        }
        if let Some(o) = &f.options {
            if let Some(packed) = o.packed {
                options.push(format!("packed = {packed}"));
            }
            if o.jstype.is_some() && o.jstype() != field_options::JsType::JsNormal {
                options.push(format!("jstype = {}", o.jstype().as_str_name()));
            }
            if o.deprecated() {
                options.push("deprecated = true".into());
            }
        }
        let options = match &options[..] {
            [] => String::new(),
            all => format!(" [{}]", all.join(", ")),
        };
        self.line(format_args!(
            "{label}{ty} {} = {}{options};",
            f.name(),
            f.number()
        ));
        Some(())
    }

    fn enumeration(&mut self, e: &EnumDescriptorProto) {
        self.open(format_args!("enum {}", e.name()));
        if let Some(o) = &e.options {
            if o.allow_alias() {
                self.line(format_args!("option allow_alias = true;"));
            }
            if o.deprecated() {
                self.line(format_args!("option deprecated = true;"));
            }
        }
        for v in &e.value {
            let deprecated = v.options.as_ref().is_some_and(|o| o.deprecated());
            let options = if deprecated {
                " [deprecated = true]"
            } else {
                ""
            };
            self.line(format_args!("{} = {}{options};", v.name(), v.number()));
        }
        // Unlike those of messages, these include the end.
        self.reserved(
            e.reserved_range.iter().map(|r| (r.start(), r.end())),
            i32::MAX,
            &e.reserved_name,
        );
        self.close();
    }

    fn reserved(&mut self, ranges: impl Iterator<Item = (i32, i32)>, max: i32, names: &[String]) {
        let ranges: Vec<_> = ranges.map(|(from, to)| range(from, to, max)).collect();
        if !ranges.is_empty() {
            self.line(format_args!("reserved {};", ranges.join(", ")));
        }
        if !names.is_empty() {
            let names: Vec<_> = names.iter().map(|n| quoted(n)).collect();
            self.line(format_args!("reserved {};", names.join(", ")));
        }
    }
}

fn range(from: i32, to: i32, max: i32) -> String {
    match to {
        _ if to == from => from.to_string(),
        _ if to >= max => format!("{from} to max"),
        _ => format!("{from} to {to}"),
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use protox::file::{ChainFileResolver, File, FileResolver, GoogleFileResolver};

    use super::*;

    struct Files(Vec<(String, String)>);

    impl FileResolver for Files {
        fn open_file(&self, name: &str) -> Result<File, protox::Error> {
            match self.0.iter().find(|f| f.0 == name) {
                Some((_, text)) => File::from_source(name, text),
                None => Err(protox::Error::file_not_found(name)),
            }
        }
    }

    fn compile(files: &[(&str, &str)]) -> ProtoSchemas {
        let mut resolver = ChainFileResolver::new();
        let own = files
            .iter()
            .map(|(n, t)| (n.to_string(), t.to_string()))
            .collect();
        resolver.add(Files(own));
        resolver.add(GoogleFileResolver::new());
        let mut compiler = protox::Compiler::with_file_resolver(resolver);
        compiler.include_imports(true);
        for (name, _) in files {
            compiler
                .open_file(Path::new(name))
                .unwrap_or_else(|e| panic!("{name}: {e:?}"));
        }
        ProtoSchemas::new(&compiler.encode_file_descriptor_set()).unwrap()
    }

    /// What we write means the same as the original.
    fn round_trip(files: &[(&str, &str)]) -> Vec<ProtoFile> {
        let before = compile(files);
        let mut all = Vec::new();
        for (name, _) in files {
            for f in before.with_imports(name).unwrap() {
                if !all.contains(&f) {
                    all.push(f);
                }
            }
        }
        let texts: Vec<_> = all.iter().map(|f| (&f.name[..], &f.text[..])).collect();
        let after = compile(&texts);
        for (name, file) in &before.files {
            let Some(again) = after
                .files
                .get(name)
                .filter(|_| !name.starts_with("google/"))
            else {
                continue;
            };
            assert_eq!(Shape::of(file), Shape::of(again), "{name}");
            // And written again, it is the same text.
            assert_eq!(
                after.with_imports(name).unwrap().last().unwrap().text,
                before.with_imports(name).unwrap().last().unwrap().text
            );
        }
        all
    }

    const SHOP: &str = r#"
        syntax = "proto3";
        package shop;
        import "common/money.proto";
        import "google/protobuf/timestamp.proto";
        option java_package = "com.example.\"shop\"";
        // A comment.
        message Zebra {
            map<string, Inner> counts = 2;
            message Inner { string x = 1; enum Kind { A = 0; B = 1; } Kind kind = 2; message Deep { bool y = 1; } }
            string first_name = 1;
            reserved 5, 7 to 9, 1000 to max;
            reserved "old";
        }
        message Alpha {
            optional int64 b = 1;
            oneof kind { string s = 2; Zebra z = 3; }
            common.Money total = 4 [deprecated = true];
            repeated google.protobuf.Timestamp at = 6;
            repeated int32 many = 7 [packed = false];
            int64 id = 8 [jstype = JS_STRING, json_name = "ID"];
        }
        enum Color { option allow_alias = true; RED = 0; ROT = 0; LOW = -5; reserved 10 to 12; }
    "#;
    const MONEY: &str = r#"syntax = "proto3"; package common; message Money { int64 cents = 1; }"#;

    #[test]
    fn a_file_survives_as_text() {
        let all = round_trip(&[("shop.proto", SHOP), ("common/money.proto", MONEY)]);
        let names: Vec<_> = all.iter().map(|f| &f.name[..]).collect();
        // What is imported comes first.
        assert_eq!(names, ["common/money.proto", "shop.proto"]);
        let shop = &all[1];
        assert_eq!(shop.imports, ["common/money.proto"]);
        for part in [
            "map<string, .shop.Zebra.Inner> counts = 2;",
            "optional int64 b = 1;",
            "json_name = \"ID\"",
            "reserved 5, 7 to 9, 1000 to max;",
            "import \"google/protobuf/timestamp.proto\";",
            "com.example.\\\"shop\\\"",
        ] {
            assert!(shop.text.contains(part), "{part} is not in {}", shop.text);
        }
        assert!(!shop.text.contains("firstName") && !shop.text.contains("CountsEntry"));
    }

    #[test]
    fn also_an_old_one() {
        let old = r#"
            syntax = "proto2";
            message Old {
                required string name = 1 [default = "a \"b\"\n\\"];
                optional bytes raw = 2 [default = "\001\377x"];
                optional double d = 3 [default = inf];
                optional Kind kind = 4 [default = B];
                extensions 100 to 199, 1000 to max;
                enum Kind { A = 1; B = 2; }
                extend Old { optional int32 inside = 101; }
            }
            extend Old { repeated string more = 100; }
        "#;
        let all = round_trip(&[("old.proto", old)]);
        assert!(
            all[0].text.contains("extensions 1000 to max;"),
            "{}",
            all[0].text
        );
    }

    /// `group` is from before 2008. The registry takes the descriptor as well.
    #[test]
    fn what_we_cannot_write_is_sent_as_it_is() {
        let all = compile(&[(
            "g.proto",
            r#"syntax = "proto2"; message M { optional group G = 1 { optional int32 a = 1; } }"#,
        )]);
        let text = &all.with_imports("g.proto").unwrap()[0].text;
        assert_eq!(Shape::stored(text).unwrap().1.message_type[0].name(), "M");
    }

    #[test]
    fn messages_are_found_by_name() {
        let all = compile(&[
            ("shop.proto", SHOP),
            ("common/money.proto", MONEY),
            (
                "bare.proto",
                r#"syntax = "proto3"; message Bare { message In {} }"#,
            ),
        ]);
        let path = |name| all.find(name).map(|f| (f.file, f.path)).ok();
        assert_eq!(path("shop.Zebra"), Some(("shop.proto".into(), vec![0])));
        assert_eq!(path("shop.Alpha"), Some(("shop.proto".into(), vec![1])));
        // The entry of the map comes before it in the descriptor, but not in our text.
        assert_eq!(
            path("shop.Zebra.Inner"),
            Some(("shop.proto".into(), vec![0, 0]))
        );
        assert_eq!(
            path("shop.Zebra.Inner.Deep"),
            Some(("shop.proto".into(), vec![0, 0, 0]))
        );
        assert_eq!(
            path("common.Money"),
            Some(("common/money.proto".into(), vec![0]))
        );
        assert_eq!(path("Bare.In"), Some(("bare.proto".into(), vec![0, 0])));
        assert_eq!(path("shop.Color"), None);
        assert_eq!(path("shop.Zebra.CountsEntry"), None);
        assert_eq!(path("shopping.Zebra"), None);
        // Compiled from our text, also a reader that counts the entries of maps gets there.
        let texts = all.with_imports("shop.proto").unwrap();
        let texts: Vec<_> = texts.iter().map(|f| (&f.name[..], &f.text[..])).collect();
        let again = compile(&texts);
        assert_eq!(
            again.files["shop.proto"].message_type[0].nested_type[0].name(),
            "Inner"
        );
    }

    #[test]
    fn imports_that_are_only_for_options_are_not_needed() {
        let rules = r#"
            syntax = "proto2"; package rules;
            import "google/protobuf/descriptor.proto";
            extend google.protobuf.FieldOptions { optional bool required = 50000; }
        "#;
        let api = r#"
            syntax = "proto3"; package api;
            import "rules.proto";
            import "names.proto";
            message Order { string id = 1 [(rules.required) = true]; types.Name name = 2; }
            service Orders { rpc Get(Order) returns (Order); }
        "#;
        // Through a file that only passes it on.
        let names = r#"syntax = "proto3"; import public "types.proto";"#;
        let types = r#"syntax = "proto3"; package types; message Name { string text = 1; }"#;
        let files = [
            ("api.proto", api),
            ("rules.proto", rules),
            ("names.proto", names),
            ("types.proto", types),
        ];
        let all = compile(&files).with_imports("api.proto").unwrap();
        let names: Vec<_> = all.iter().map(|f| &f.name[..]).collect();
        assert_eq!(names, ["types.proto", "names.proto", "api.proto"]);
        assert!(
            !all[2].text.contains("rules") && !all[2].text.contains("service"),
            "{}",
            all[2].text
        );
        let texts: Vec<_> = all.iter().map(|f| (&f.name[..], &f.text[..])).collect();
        compile(&texts);
    }

    #[test]
    fn missing_descriptors_are_named() {
        let mut all = compile(&[("shop.proto", SHOP), ("common/money.proto", MONEY)]);
        assert!(
            all.find("shop.Nope")
                .unwrap_err()
                .to_string()
                .contains("shop.Nope")
        );
        all.files.remove("common/money.proto");
        let error = all.with_imports("shop.proto").unwrap_err().to_string();
        assert!(
            error.contains("common/money.proto") && error.contains("shop.proto"),
            "{error}"
        );
        assert!(ProtoSchemas::new(&[1, 2, 3]).is_err());
    }

    #[test]
    fn the_schema_of_somebody_else_can_be_the_same() {
        let ours = compile(&[(
            "a.proto",
            "syntax = \"proto3\"; package p; message M { string a_b = 1; int32 c = 2; map<string, M> m = 3; } message N {}",
        )]);
        let theirs = compile(&[(
            "b.proto",
            "syntax = \"proto3\"; package p; message N {} // Hi\nmessage M { int32 c = 2 [deprecated = true]; map<string, .p.M> m = 3; string a_b = 1; }",
        )]);
        let (a, b) = (&ours.files["a.proto"], &theirs.files["b.proto"]);
        assert_eq!(Shape::of(a), Shape::of(b));
        assert_eq!(path_in(b, "p.M"), Some(vec![1]));
        for other in [
            "message M { string a = 1; int32 c = 2; map<string, M> m = 3; } message N {}",
            "message M { string a_b = 1; int64 c = 2; map<string, M> m = 3; } message N {}",
            "message M { string a_b = 1; optional int32 c = 2; map<string, M> m = 3; } message N {}",
            "message M { string a_b = 1; oneof o { int32 c = 2; } map<string, M> m = 3; } message N {}",
            "message M { string a_b = 1; int32 c = 2; map<int32, M> m = 3; } message N {}",
            "message M { string a_b = 1; int32 c = 2; map<string, M> m = 3; }",
        ] {
            let text = format!("syntax = \"proto3\"; package p; {other}");
            let other = compile(&[("a.proto", &text)]);
            assert_ne!(Shape::of(a), Shape::of(&other.files["a.proto"]), "{text}");
        }
        // As the registry of Confluent has it.
        let mut short = b.clone();
        short.message_type[1].nested_type[0].name = Some("mEntry".into());
        let map = short.message_type[1]
            .field
            .iter_mut()
            .find(|f| f.name() == "m")
            .unwrap();
        (map.r#type, map.type_name) = (None, Some("mEntry".into()));
        short.message_type[1].nested_type[0].field[1].type_name = Some("M".into());
        assert!(Shape::of(a).fits(&Shape::of(&short)) && Shape::of(a).fits(&Shape::of(b)));
        short.message_type[1].nested_type[0].field[1].type_name = Some("N".into());
        assert!(!Shape::of(a).fits(&Shape::of(&short)));
        // Whoever counts the entries of maps gets to another message here.
        let all = compile(&[("shop.proto", SHOP), ("common/money.proto", MONEY)]);
        assert_eq!(path_in(&all.files["shop.proto"], "shop.Zebra.Inner"), None);
        assert_eq!(
            path_in(&all.files["shop.proto"], "shop.Alpha"),
            Some(vec![1])
        );
    }
}
