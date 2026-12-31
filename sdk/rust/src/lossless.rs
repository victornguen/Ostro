//! Refuses, before a value is written, what JSON would lose or the core cannot keep. `serde_json` writes a `NaN` or an
//! infinity as `null` without a word, so what it writes can no longer be checked: the value itself is walked first.

use std::fmt;

use serde::ser::{self, Serialize, Serializer};
use serde_json::Value;

/// The value as JSON, or why it has none that says the same.
pub(crate) fn to_value<T: Serialize + ?Sized>(value: &T) -> Result<Value, String> {
    check(value)?;
    serde_json::to_value(value).map_err(|error| error.to_string())
}

/// As `to_value`, as text, with the fields of a struct in the order declared.
pub(crate) fn to_string<T: Serialize + ?Sized>(value: &T) -> Result<String, String> {
    check(value)?;
    serde_json::to_string(value).map_err(|error| error.to_string())
}

fn check<T: Serialize + ?Sized>(value: &T) -> Result<(), String> {
    value.serialize(Walk).map_err(|why| why.0)
}

#[derive(Debug)]
struct Lost(String);

impl fmt::Display for Lost {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Lost {}

impl ser::Error for Lost {
    fn custom<T: fmt::Display>(message: T) -> Self {
        Self(message.to_string())
    }
}

fn outside(number: impl fmt::Display) -> Lost {
    Lost(format!("the integer {number} is outside the 64-bit signed range"))
}

/// Writes nothing: it goes through a value and stops at the first number that is lost.
#[derive(Clone, Copy)]
struct Walk;

macro_rules! fine {
    ($($method:ident($type:ty)),* $(,)?) => {$(
        fn $method(self, _: $type) -> Result<(), Lost> {
            Ok(())
        }
    )*};
}

impl Serializer for Walk {
    type Ok = ();
    type Error = Lost;
    type SerializeSeq = Self;
    type SerializeTuple = Self;
    type SerializeTupleStruct = Self;
    type SerializeTupleVariant = Self;
    type SerializeMap = Self;
    type SerializeStruct = Self;
    type SerializeStructVariant = Self;

    fine!(
        serialize_bool(bool),
        serialize_i8(i8),
        serialize_i16(i16),
        serialize_i32(i32),
        serialize_i64(i64),
        serialize_u8(u8),
        serialize_u16(u16),
        serialize_u32(u32),
        serialize_char(char),
        serialize_str(&str),
        serialize_bytes(&[u8]),
    );

    fn serialize_u64(self, number: u64) -> Result<(), Lost> {
        i64::try_from(number).map(drop).map_err(|_| outside(number))
    }

    fn serialize_u128(self, number: u128) -> Result<(), Lost> {
        i64::try_from(number).map(drop).map_err(|_| outside(number))
    }

    fn serialize_i128(self, number: i128) -> Result<(), Lost> {
        i64::try_from(number).map(drop).map_err(|_| outside(number))
    }

    fn serialize_f32(self, number: f32) -> Result<(), Lost> {
        self.serialize_f64(number.into())
    }

    fn serialize_f64(self, number: f64) -> Result<(), Lost> {
        if number.is_finite() { Ok(()) } else { Err(Lost(format!("{number} is not a number that JSON holds"))) }
    }

    fn serialize_none(self) -> Result<(), Lost> {
        Ok(())
    }

    fn serialize_some<T: Serialize + ?Sized>(self, value: &T) -> Result<(), Lost> {
        value.serialize(self)
    }

    fn serialize_unit(self) -> Result<(), Lost> {
        Ok(())
    }

    fn serialize_unit_struct(self, _: &'static str) -> Result<(), Lost> {
        Ok(())
    }

    fn serialize_unit_variant(self, _: &'static str, _: u32, _: &'static str) -> Result<(), Lost> {
        Ok(())
    }

    fn serialize_newtype_struct<T: Serialize + ?Sized>(self, _: &'static str, value: &T) -> Result<(), Lost> {
        value.serialize(self)
    }

    fn serialize_newtype_variant<T: Serialize + ?Sized>(
        self,
        _: &'static str,
        _: u32,
        _: &'static str,
        value: &T,
    ) -> Result<(), Lost> {
        value.serialize(self)
    }

    fn serialize_seq(self, _: Option<usize>) -> Result<Self, Lost> {
        Ok(self)
    }

    fn serialize_tuple(self, _: usize) -> Result<Self, Lost> {
        Ok(self)
    }

    fn serialize_tuple_struct(self, _: &'static str, _: usize) -> Result<Self, Lost> {
        Ok(self)
    }

    fn serialize_tuple_variant(self, _: &'static str, _: u32, _: &'static str, _: usize) -> Result<Self, Lost> {
        Ok(self)
    }

    fn serialize_map(self, _: Option<usize>) -> Result<Self, Lost> {
        Ok(self)
    }

    fn serialize_struct(self, _: &'static str, _: usize) -> Result<Self, Lost> {
        Ok(self)
    }

    fn serialize_struct_variant(self, _: &'static str, _: u32, _: &'static str, _: usize) -> Result<Self, Lost> {
        Ok(self)
    }
}

/// The parts of a list, a map or a struct. A map's keys are written as text, so only its values are looked at.
macro_rules! parts {
    ($($trait:ident: $method:ident($($key:ty)?)),* $(,)?) => {$(
        impl ser::$trait for Walk {
            type Ok = ();
            type Error = Lost;

            fn $method<T: Serialize + ?Sized>(&mut self, $(_: $key,)? value: &T) -> Result<(), Lost> {
                value.serialize(*self)
            }

            fn end(self) -> Result<(), Lost> {
                Ok(())
            }
        }
    )*};
}

parts!(
    SerializeSeq: serialize_element(),
    SerializeTuple: serialize_element(),
    SerializeTupleStruct: serialize_field(),
    SerializeTupleVariant: serialize_field(),
    SerializeStruct: serialize_field(&'static str),
    SerializeStructVariant: serialize_field(&'static str),
);

impl ser::SerializeMap for Walk {
    type Ok = ();
    type Error = Lost;

    fn serialize_key<T: Serialize + ?Sized>(&mut self, _: &T) -> Result<(), Lost> {
        Ok(())
    }

    fn serialize_value<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), Lost> {
        value.serialize(*self)
    }

    fn end(self) -> Result<(), Lost> {
        Ok(())
    }
}
