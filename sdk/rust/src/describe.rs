//! What describes a type: the plain JSON that the Python SDK writes into a flow's description and into the schema of
//! a value by reference, and its rules for which type may feed which.
//!
//! Rust tells nothing of a type at run time, so a type is described by what its `Deserialize` asks for: `Tracer` hands
//! it a placeholder for each thing asked and writes down what that was.

use std::cell::Cell;
use std::fmt;

use serde::de::{
    self, DeserializeOwned, DeserializeSeed, Deserializer, EnumAccess, IntoDeserializer as _, MapAccess, SeqAccess,
    VariantAccess, Visitor,
};
use serde_json::{Map, Value, json};

use crate::types::{DATE, DATETIME, DECIMAL, REF, TABLE, example, misformed};

/// Where a map's description keeps the type of its values. Python writes none, so `written` takes it out.
const VALUES: &str = "values_of";

const BARE_TABLE: &str = "a table travels only by reference: declare it Ref<Table<..>>";

/// Levels of types inside types. A record that holds itself has no end, and is told by passing this.
const DEEPEST: u8 = 32;

/// Why a type has no description.
#[derive(Debug)]
pub(crate) struct Cannot {
    why: String,
    /// The type's own error: it would not take what it was handed.
    theirs: bool,
}

impl Cannot {
    fn new(why: impl Into<String>) -> Self {
        Self { why: why.into(), theirs: false }
    }

    /// A type's own error says nothing of descriptions, so it is put in words that do.
    fn explained(self) -> Self {
        if !self.theirs {
            return self;
        }
        Self::new(format!(
            "cannot be described: it refused a made-up value, such as an empty text ({}): use String, or Date, \
             DateTime or Decimal",
            self.why
        ))
    }
}

impl fmt::Display for Cannot {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.why)
    }
}

impl std::error::Error for Cannot {}

impl de::Error for Cannot {
    fn custom<T: fmt::Display>(message: T) -> Self {
        Self { why: message.to_string(), theirs: true }
    }

    fn missing_field(field: &'static str) -> Self {
        Self::new(format!("missing field `{field}`"))
    }

    // Serde names an alias among a struct's fields, so describing it gives the field twice.
    fn duplicate_field(field: &'static str) -> Self {
        Self::new(format!("`{field}` has a `#[serde(alias)]`, which has no type here"))
    }
}

/// One side of an edge: a task's input or output, or a flow's parameter.
#[derive(Debug, Clone)]
pub struct Port {
    pub(crate) ty: Value,
    pub(crate) inline: bool,
}

impl fmt::Display for Port {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.inline { f.write_str(&render(&self.ty)) } else { write!(f, "Ref<{}>", render(&self.ty)) }
    }
}

/// A type can be read only once through, and an enum gives one value each time: so it is read once for each value,
/// until every enum in it has given all of its own.
struct Pick {
    /// Which value every enum gives this time; its last, if it has fewer.
    nth: usize,
    /// The most values an enum has had so far.
    most: Cell<usize>,
    /// The key of a map was asked for as the name of a field.
    named: Cell<bool>,
}

struct Tracer<'a> {
    out: &'a mut Value,
    /// Where to note the names of the outermost struct's fields, in the order they were declared.
    order: Option<&'a mut Vec<&'static str>>,
    depth: u8,
    pick: &'a Pick,
}

impl<'a> Tracer<'a> {
    fn inner<'b>(&self, out: &'b mut Value) -> Result<Tracer<'b>, Cannot>
    where
        'a: 'b,
    {
        if self.depth >= DEEPEST {
            return Err(Cannot::new("it is nested too deeply: does a record hold itself?"));
        }
        Ok(Tracer { out, order: None, depth: self.depth + 1, pick: self.pick })
    }
}

macro_rules! scalars {
    ($($method:ident => $visit:ident($value:expr) $kind:literal),* $(,)?) => {$(
        fn $method<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Cannot> {
            *self.out = json!({"kind": $kind});
            visitor.$visit($value)
        }
    )*};
}

impl<'de> Deserializer<'de> for Tracer<'_> {
    type Error = Cannot;

    scalars! {
        deserialize_bool => visit_bool(true) "bool",
        deserialize_i8 => visit_i8(1) "int",
        deserialize_i16 => visit_i16(1) "int",
        deserialize_i32 => visit_i32(1) "int",
        deserialize_i64 => visit_i64(1) "int",
        deserialize_u8 => visit_u8(1) "int",
        deserialize_u16 => visit_u16(1) "int",
        deserialize_u32 => visit_u32(1) "int",
        deserialize_u64 => visit_u64(1) "int",
        deserialize_f32 => visit_f32(1.0) "float",
        deserialize_f64 => visit_f64(1.0) "float",
        deserialize_char => visit_char('a') "str",
        deserialize_str => visit_str("") "str",
        deserialize_string => visit_str("") "str",
    }

    fn deserialize_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Cannot> {
        *self.out = json!({"kind": "json"});
        visitor.visit_unit()
    }

    fn deserialize_ignored_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Cannot> {
        self.deserialize_any(visitor)
    }

    fn deserialize_unit<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Cannot> {
        *self.out = json!({"kind": "none"});
        visitor.visit_unit()
    }

    fn deserialize_unit_struct<V: Visitor<'de>>(self, _: &'static str, visitor: V) -> Result<V::Value, Cannot> {
        self.deserialize_unit(visitor)
    }

    fn deserialize_bytes<V: Visitor<'de>>(self, _: V) -> Result<V::Value, Cannot> {
        Err(Cannot::new("bytes have no JSON form"))
    }

    fn deserialize_i128<V: Visitor<'de>>(self, _: V) -> Result<V::Value, Cannot> {
        Err(Cannot::new("128-bit integers have no type here: use i64"))
    }

    fn deserialize_u128<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Cannot> {
        self.deserialize_i128(visitor)
    }

    fn deserialize_byte_buf<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Cannot> {
        self.deserialize_bytes(visitor)
    }

    // Asked only for the key of a map, by a struct with `flatten`: see `Entry`.
    fn deserialize_identifier<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Cannot> {
        self.pick.named.set(true);
        self.deserialize_str(visitor)
    }

    fn deserialize_option<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Cannot> {
        let mut of = Value::Null;
        let value = visitor.visit_some(self.inner(&mut of)?)?;
        *self.out = json!({"kind": "optional", "of": of});
        Ok(value)
    }

    fn deserialize_newtype_struct<V: Visitor<'de>>(self, name: &'static str, visitor: V) -> Result<V::Value, Cannot> {
        let text = |out: &mut Value, kind: &str, visitor: V| {
            *out = json!({"kind": kind});
            // The type reads only a text of its form.
            visitor.visit_newtype_struct(example(kind).into_deserializer())
        };
        match name {
            REF => {
                let mut of = Value::Null;
                let value = visitor.visit_newtype_struct(self.inner(&mut of)?)?;
                *self.out = json!({"kind": "ref", "of": of});
                Ok(value)
            }
            TABLE => {
                let mut row = Value::Null;
                let value = visitor.visit_newtype_struct(Rows(self.inner(&mut row)?))?;
                if row["kind"] != "record" {
                    return Err(Cannot::new("a table's rows are a struct with named fields"));
                }
                *self.out = json!({"kind": "table", "columns": row["fields"].take()});
                Ok(value)
            }
            DATE => text(self.out, "date", visitor),
            DATETIME => text(self.out, "datetime", visitor),
            DECIMAL => text(self.out, "decimal", visitor),
            _ => visitor.visit_newtype_struct(self),
        }
    }

    fn deserialize_seq<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Cannot> {
        let mut item = Value::Null;
        let value = visitor.visit_seq(Once(Some(self.inner(&mut item)?)))?;
        *self.out = json!({"kind": "list", "item": item});
        Ok(value)
    }

    fn deserialize_tuple<V: Visitor<'de>>(self, _: usize, _: V) -> Result<V::Value, Cannot> {
        Err(Cannot::new("tuples and fixed arrays have no type here: use a Vec or a struct"))
    }

    fn deserialize_tuple_struct<V: Visitor<'de>>(
        self,
        _: &'static str,
        len: usize,
        visitor: V,
    ) -> Result<V::Value, Cannot> {
        self.deserialize_tuple(len, visitor)
    }

    // Any JSON, as Python has a `dict`: what its keys and values are is looked at, and not written down.
    fn deserialize_map<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Cannot> {
        let (mut key, mut value) = (Value::Null, Value::Null);
        let entry = Entry { key: Some(self.inner(&mut key)?), value: Some(self.inner(&mut value)?) };
        let made = visitor.visit_map(entry)?;
        if !matches!(key["kind"].as_str(), Some("str" | "enum" | "date" | "datetime" | "decimal")) {
            return Err(Cannot::new("JSON keys are strings, so a map's keys must be strings"));
        }
        misplaced(&json!({"kind": "list", "item": value})).map_err(Cannot::new)?;
        *self.out = json!({"kind": "json"});
        // None of a struct with `flatten`, which saw no entry.
        if !value.is_null() {
            self.out[VALUES] = value;
        }
        Ok(made)
    }

    fn deserialize_struct<V: Visitor<'de>>(
        mut self,
        _: &'static str,
        fields: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, Cannot> {
        if let Some(order) = self.order.take() {
            order.extend(fields);
        }
        let mut described = Map::new();
        let value = visitor.visit_map(Fields { left: fields, described: &mut described, of: &self })?;
        *self.out = json!({"kind": "record", "fields": described});
        Ok(value)
    }

    fn deserialize_enum<V: Visitor<'de>>(
        self,
        _: &'static str,
        variants: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, Cannot> {
        let Some(last) = variants.len().checked_sub(1) else { return Err(Cannot::new("an enum with no values")) };
        self.pick.most.set(self.pick.most.get().max(variants.len()));
        *self.out = json!({"kind": "enum", "values": variants});
        visitor.visit_enum(Unit(variants[self.pick.nth.min(last)]))
    }
}

/// The one entry of a map.
struct Entry<'a> {
    key: Option<Tracer<'a>>,
    value: Option<Tracer<'a>>,
}

impl<'de> MapAccess<'de> for Entry<'_> {
    type Error = Cannot;

    fn next_key_seed<K: DeserializeSeed<'de>>(&mut self, seed: K) -> Result<Option<K::Value>, Cannot> {
        let Some(tracer) = self.key.take() else { return Ok(None) };
        let pick = tracer.pick;
        pick.named.set(false);
        let key = seed.deserialize(tracer)?;
        // A struct with `flatten` is not a map: it is given no entry, as an empty object would give it.
        Ok((!pick.named.get()).then_some(key))
    }

    fn next_value_seed<T: DeserializeSeed<'de>>(&mut self, seed: T) -> Result<T::Value, Cannot> {
        let tracer = self.value.take().ok_or_else(|| Cannot::new("no value is left"))?;
        seed.deserialize(tracer)
    }
}

/// The one item of a list, which is all that describing it takes.
struct Once<'a>(Option<Tracer<'a>>);

impl<'de> SeqAccess<'de> for Once<'_> {
    type Error = Cannot;

    fn next_element_seed<T: DeserializeSeed<'de>>(&mut self, seed: T) -> Result<Option<T::Value>, Cannot> {
        self.0.take().map(|tracer| seed.deserialize(tracer)).transpose()
    }
}

/// What a table asks of its row.
struct Rows<'a>(Tracer<'a>);

impl<'de> Deserializer<'de> for Rows<'_> {
    type Error = Cannot;

    fn deserialize_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Cannot> {
        visitor.visit_seq(Once(Some(self.0)))
    }

    serde::forward_to_deserialize_any! {
        bool i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 f32 f64 char str string bytes byte_buf option unit unit_struct
        newtype_struct seq tuple tuple_struct map struct enum identifier ignored_any
    }
}

struct Fields<'a, 'b> {
    left: &'static [&'static str],
    described: &'a mut Map<String, Value>,
    of: &'a Tracer<'b>,
}

impl<'de> MapAccess<'de> for Fields<'_, '_> {
    type Error = Cannot;

    fn next_key_seed<K: DeserializeSeed<'de>>(&mut self, seed: K) -> Result<Option<K::Value>, Cannot> {
        self.left.first().map(|name| seed.deserialize((*name).into_deserializer())).transpose()
    }

    fn next_value_seed<T: DeserializeSeed<'de>>(&mut self, seed: T) -> Result<T::Value, Cannot> {
        let Some((name, left)) = self.left.split_first() else { return Err(Cannot::new("no field is left")) };
        let mut of = Value::Null;
        let value = seed.deserialize(self.of.inner(&mut of)?);
        let value = value.map_err(|why| Cannot::new(format!("field `{name}`: {}", why.explained())))?;
        self.described.insert((*name).to_owned(), of);
        self.left = left;
        Ok(value)
    }
}

/// An enum's first value, which holds nothing.
struct Unit(&'static str);

impl<'de> EnumAccess<'de> for Unit {
    type Error = Cannot;
    type Variant = Self;

    fn variant_seed<T: DeserializeSeed<'de>>(self, seed: T) -> Result<(T::Value, Self), Cannot> {
        Ok((seed.deserialize(self.0.into_deserializer())?, self))
    }
}

const HOLDS: &str = "only an enum whose variants hold nothing has a type here";

impl<'de> VariantAccess<'de> for Unit {
    type Error = Cannot;

    fn unit_variant(self) -> Result<(), Cannot> {
        Ok(())
    }

    fn newtype_variant_seed<T: DeserializeSeed<'de>>(self, _: T) -> Result<T::Value, Cannot> {
        Err(Cannot::new(HOLDS))
    }

    fn tuple_variant<V: Visitor<'de>>(self, _: usize, _: V) -> Result<V::Value, Cannot> {
        Err(Cannot::new(HOLDS))
    }

    fn struct_variant<V: Visitor<'de>>(self, _: &'static [&'static str], _: V) -> Result<V::Value, Cannot> {
        Err(Cannot::new(HOLDS))
    }
}

/// What `T` asks for, and the names of its fields in order if it is a struct.
fn traced<T: DeserializeOwned>() -> Result<(Value, Vec<&'static str>), String> {
    let mut pick = Pick { nth: 0, most: Cell::new(0), named: Cell::new(false) };
    loop {
        let (mut out, mut order) = (Value::Null, Vec::new());
        T::deserialize(Tracer { out: &mut out, order: Some(&mut order), depth: 0, pick: &pick })
            .map_err(|why| why.explained().why)?;
        pick.nth += 1;
        if pick.nth >= pick.most.get() {
            return Ok((out, order));
        }
    }
}

/// The description of `T`. `ref` in it stands for `Ref<..>`, which `port` takes off.
pub(crate) fn describe<T: DeserializeOwned>() -> Result<Value, String> {
    Ok(traced::<T>()?.0)
}

/// The inputs of a task whose function takes `T`: the fields of a struct in the order declared, each with its
/// description, or `None` for `()`.
#[allow(clippy::type_complexity)]
pub(crate) fn describe_inputs<T: DeserializeOwned>() -> Result<Option<Vec<(&'static str, Value)>>, String> {
    let (mut out, order) = traced::<T>()?;
    match out["kind"].as_str() {
        Some("none") => Ok(None),
        Some("record") => Ok(Some(order.into_iter().map(|name| (name, out["fields"][name].take())).collect())),
        _ => Err("what a task takes is a struct, whose fields are its inputs, or () for none".into()),
    }
}

/// A side of an edge from its description, or why nothing may be declared so.
pub(crate) fn port(mut described: Value) -> Result<Port, String> {
    let inline = described["kind"] != "ref";
    if !inline {
        described = described["of"].take();
    }
    if inline && described["kind"] == "table" {
        return Err(BARE_TABLE.into());
    }
    if !inline && described["kind"] == "none" {
        return Err("Ref<()> holds nothing".into());
    }
    misplaced(&described)?;
    Ok(Port { ty: described, inline })
}

/// Refuses what may only be outermost, where it is inside something.
fn misplaced(ty: &Value) -> Result<(), String> {
    let inside: Vec<&Value> = match ty["kind"].as_str() {
        Some("list") => vec![&ty["item"]],
        Some("optional") => vec![&ty["of"]],
        Some("record") => ty["fields"].as_object().into_iter().flat_map(Map::values).collect(),
        Some("table") => ty["columns"].as_object().into_iter().flat_map(Map::values).collect(),
        _ => Vec::new(),
    };
    for part in inside {
        match part["kind"].as_str() {
            Some("ref") => {
                return Err("Ref is allowed only outermost: a task's input or output, not a part of one".into());
            }
            Some("table") => return Err(BARE_TABLE.into()),
            Some("none") => return Err("() holds nothing".into()),
            _ => misplaced(part)?,
        }
    }
    Ok(())
}

/// Why a value of type `writer` may not be passed where `reader` is expected. Structural, as the Python SDK has it: a
/// reader needs only what it names, so writers may add fields and enum values may shrink. `int` to `float` is the one
/// conversion. The answer names the first field that differs.
pub(crate) fn mismatch(reader: &Value, writer: &Value) -> Option<String> {
    let kind = reader["kind"].as_str().unwrap_or_default();
    let other = writer["kind"].as_str().unwrap_or_default();
    if kind == "optional" {
        let writer = if other == "optional" { &writer["of"] } else { writer };
        return mismatch(&reader["of"], writer);
    }
    if kind != other {
        let converts = kind == "json" || (kind == "float" && other == "int");
        return (!converts).then(|| format!("expected {}, got {}", render(reader), render(writer)));
    }
    let fields = |noun: &str, key: &str| {
        reader[key].as_object()?.iter().find_map(|(name, wanted)| match writer[key].get(name) {
            None => Some(format!("{noun} `{name}` is missing")),
            Some(given) => mismatch(wanted, given).map(|why| format!("{noun} `{name}`: {why}")),
        })
    };
    match kind {
        "list" => mismatch(&reader["item"], &writer["item"]).map(|why| format!("list item: {why}")),
        "enum" => {
            let wanted = reader["values"].as_array()?;
            let extra = writer["values"].as_array()?.iter().find(|value| !wanted.contains(value))?;
            Some(format!("value {} is not one of the expected values", quoted(extra)))
        }
        "record" => fields("field", "fields"),
        "table" => fields("column", "columns"),
        _ => None,
    }
}

/// A description as it is written: without what only this program knows of it, the type of a map's values.
pub(crate) fn written(ty: &Value) -> Value {
    match ty {
        Value::Object(fields) => {
            let map = fields.get("kind").is_some_and(|kind| kind == "json");
            let kept = fields.iter().filter(|(key, _)| !(map && *key == VALUES));
            Value::Object(kept.map(|(key, value)| (key.clone(), written(value))).collect())
        }
        Value::Array(items) => Value::Array(items.iter().map(written).collect()),
        other => other.clone(),
    }
}

/// Why a JSON value is not of a type: a constant in a flow, a default, an input or an output.
pub(crate) fn fits(ty: &Value, value: &Value) -> Option<String> {
    let expected = || Some(format!("expected {}, got {}", render(ty), json_kind(value)));
    let kind = ty["kind"].as_str().unwrap_or_default();
    let fit = match kind {
        "json" => {
            let Some(of) = ty.get(VALUES) else { return unholdable(value) };
            let Some(entries) = value.as_object() else {
                return Some(format!("expected a mapping, got {}", json_kind(value)));
            };
            let unfit = |(key, value)| fits(of, value).map(|why| format!("key `{key}`: {why}"));
            return entries.iter().find_map(unfit);
        }
        "optional" if value.is_null() => true,
        "optional" => return fits(&ty["of"], value),
        "int" if value.is_u64() && !value.is_i64() => return unholdable(value),
        "int" => value.is_i64(),
        "float" => value.is_number(),
        "str" => value.is_string(),
        "date" | "datetime" | "decimal" => match value.as_str() {
            Some(text) => return misformed(kind, text),
            None => false,
        },
        "bool" => value.is_boolean(),
        "enum" => {
            let member = ty["values"].as_array().is_some_and(|values| values.contains(value));
            return (!member).then(|| format!("{} is not {}", quoted(value), render(ty)));
        }
        "list" => {
            let Some(items) = value.as_array() else { return expected() };
            return items
                .iter()
                .enumerate()
                .find_map(|(number, item)| fits(&ty["item"], item).map(|why| format!("item {number}: {why}")));
        }
        "record" => {
            let Some(given) = value.as_object() else { return expected() };
            return ty["fields"].as_object()?.iter().find_map(|(name, of)| match given.get(name) {
                None if of["kind"] == "optional" => None,
                None => Some(format!("field `{name}` is missing")),
                Some(item) => fits(of, item).map(|why| format!("field `{name}`: {why}")),
            });
        }
        "table" => return Some("a table cannot be a constant".into()),
        _ => false,
    };
    if fit { None } else { expected() }
}

/// What no value may hold, whatever its type: an integer that the core cannot keep.
fn unholdable(value: &Value) -> Option<String> {
    match value {
        Value::Number(number) if number.is_u64() && !number.is_i64() => {
            Some(format!("the integer {number} is outside the 64-bit signed range"))
        }
        Value::Array(items) => items.iter().find_map(unholdable),
        Value::Object(fields) => fields.values().find_map(unholdable),
        _ => None,
    }
}

fn json_kind(value: &Value) -> &'static str {
    // In Python's words.
    match value {
        Value::Null => "null",
        Value::Bool(_) => "bool",
        Value::Number(number) if number.is_f64() => "float",
        Value::Number(_) => "int",
        Value::String(_) => "str",
        Value::Array(_) => "list",
        Value::Object(_) => "dict",
    }
}

fn quoted(value: &Value) -> String {
    match value {
        Value::String(text) => format!("'{text}'"),
        other => other.to_string(),
    }
}

/// A description in the words of an error message.
pub(crate) fn render(ty: &Value) -> String {
    let fields = |key: &str| {
        let fields = ty[key].as_object().into_iter().flatten();
        fields.map(|(name, of)| format!("{name}: {}", render(of))).collect::<Vec<_>>().join(", ")
    };
    match ty["kind"].as_str().unwrap_or("an unknown type") {
        "list" => format!("list[{}]", render(&ty["item"])),
        "optional" => format!("{} | None", render(&ty["of"])),
        "enum" => {
            let values = ty["values"].as_array().into_iter().flatten();
            format!("one of {}", values.map(quoted).collect::<Vec<_>>().join(", "))
        }
        "record" => format!("record({})", fields("fields")),
        "table" => format!("table({})", fields("columns")),
        "none" => "nothing".into(),
        kind => kind.into(),
    }
}
