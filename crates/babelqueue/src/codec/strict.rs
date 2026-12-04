//! The strict serializer proxy (ADR-0041 D2, design D3).
//!
//! `serde_json` writes a non-finite float as `null`, which would silently change a payload. The
//! proxy sits between the caller's `Serialize` implementation and `serde_json`'s serializer and
//! fails on a `NaN` or infinite `f32`/`f64` instead. Everything else is delegated untouched, so the
//! caller's field order and `serde_json`'s string escaping (no `/` or non-ASCII escaping) are kept.

use std::cell::Cell;

use serde::Serialize;
use serde::ser::{
    Error as _, SerializeMap, SerializeSeq, SerializeStruct, SerializeStructVariant,
    SerializeTuple, SerializeTupleStruct, SerializeTupleVariant, Serializer,
};

use crate::error::EncodeError;

/// Serializes `value` to compact JSON bytes, rejecting non-finite floats.
pub(crate) fn serialize_strict<T: Serialize + ?Sized>(value: &T) -> Result<Vec<u8>, EncodeError> {
    let non_finite = Cell::new(false);
    let mut out = Vec::with_capacity(128);
    let result = {
        let mut serializer = serde_json::Serializer::new(&mut out);
        value.serialize(Strict {
            inner: &mut serializer,
            non_finite: &non_finite,
        })
    };
    if non_finite.get() {
        return Err(EncodeError::NonFiniteFloat);
    }
    result.map_err(EncodeError::Serialize)?;
    Ok(out)
}

/// The proxy: wraps a serializer, or one of its compound serializers, and a shared flag that is set
/// when a non-finite float is seen.
struct Strict<'f, S> {
    inner: S,
    non_finite: &'f Cell<bool>,
}

/// Wraps a nested value so it is serialized through the proxy as well.
struct Wrap<'f, 'v, T: ?Sized> {
    value: &'v T,
    non_finite: &'f Cell<bool>,
}

impl<T: Serialize + ?Sized> Serialize for Wrap<'_, '_, T> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.value.serialize(Strict {
            inner: serializer,
            non_finite: self.non_finite,
        })
    }
}

macro_rules! delegate {
    ($($method:ident($ty:ty);)*) => {
        $(
            fn $method(self, v: $ty) -> Result<Self::Ok, Self::Error> {
                self.inner.$method(v)
            }
        )*
    };
}

impl<'f, S: Serializer> Strict<'f, S> {
    fn reject(&self) -> S::Error {
        self.non_finite.set(true);
        S::Error::custom("NaN and infinite floats are not valid JSON")
    }
}

impl<'f, S: Serializer> Serializer for Strict<'f, S> {
    type Ok = S::Ok;
    type Error = S::Error;
    type SerializeSeq = Strict<'f, S::SerializeSeq>;
    type SerializeTuple = Strict<'f, S::SerializeTuple>;
    type SerializeTupleStruct = Strict<'f, S::SerializeTupleStruct>;
    type SerializeTupleVariant = Strict<'f, S::SerializeTupleVariant>;
    type SerializeMap = Strict<'f, S::SerializeMap>;
    type SerializeStruct = Strict<'f, S::SerializeStruct>;
    type SerializeStructVariant = Strict<'f, S::SerializeStructVariant>;

    delegate! {
        serialize_bool(bool);
        serialize_i8(i8);
        serialize_i16(i16);
        serialize_i32(i32);
        serialize_i64(i64);
        serialize_i128(i128);
        serialize_u8(u8);
        serialize_u16(u16);
        serialize_u32(u32);
        serialize_u64(u64);
        serialize_u128(u128);
        serialize_char(char);
        serialize_str(&str);
        serialize_bytes(&[u8]);
    }

    fn serialize_f32(self, v: f32) -> Result<Self::Ok, Self::Error> {
        if v.is_finite() {
            self.inner.serialize_f32(v)
        } else {
            Err(self.reject())
        }
    }

    fn serialize_f64(self, v: f64) -> Result<Self::Ok, Self::Error> {
        if v.is_finite() {
            self.inner.serialize_f64(v)
        } else {
            Err(self.reject())
        }
    }

    fn serialize_none(self) -> Result<Self::Ok, Self::Error> {
        self.inner.serialize_none()
    }

    fn serialize_some<T: ?Sized + Serialize>(self, value: &T) -> Result<Self::Ok, Self::Error> {
        self.inner.serialize_some(&Wrap {
            value,
            non_finite: self.non_finite,
        })
    }

    fn serialize_unit(self) -> Result<Self::Ok, Self::Error> {
        self.inner.serialize_unit()
    }

    fn serialize_unit_struct(self, name: &'static str) -> Result<Self::Ok, Self::Error> {
        self.inner.serialize_unit_struct(name)
    }

    fn serialize_unit_variant(
        self,
        name: &'static str,
        variant_index: u32,
        variant: &'static str,
    ) -> Result<Self::Ok, Self::Error> {
        self.inner
            .serialize_unit_variant(name, variant_index, variant)
    }

    fn serialize_newtype_struct<T: ?Sized + Serialize>(
        self,
        name: &'static str,
        value: &T,
    ) -> Result<Self::Ok, Self::Error> {
        self.inner.serialize_newtype_struct(
            name,
            &Wrap {
                value,
                non_finite: self.non_finite,
            },
        )
    }

    fn serialize_newtype_variant<T: ?Sized + Serialize>(
        self,
        name: &'static str,
        variant_index: u32,
        variant: &'static str,
        value: &T,
    ) -> Result<Self::Ok, Self::Error> {
        self.inner.serialize_newtype_variant(
            name,
            variant_index,
            variant,
            &Wrap {
                value,
                non_finite: self.non_finite,
            },
        )
    }

    fn serialize_seq(self, len: Option<usize>) -> Result<Self::SerializeSeq, Self::Error> {
        Ok(Strict {
            inner: self.inner.serialize_seq(len)?,
            non_finite: self.non_finite,
        })
    }

    fn serialize_tuple(self, len: usize) -> Result<Self::SerializeTuple, Self::Error> {
        Ok(Strict {
            inner: self.inner.serialize_tuple(len)?,
            non_finite: self.non_finite,
        })
    }

    fn serialize_tuple_struct(
        self,
        name: &'static str,
        len: usize,
    ) -> Result<Self::SerializeTupleStruct, Self::Error> {
        Ok(Strict {
            inner: self.inner.serialize_tuple_struct(name, len)?,
            non_finite: self.non_finite,
        })
    }

    fn serialize_tuple_variant(
        self,
        name: &'static str,
        variant_index: u32,
        variant: &'static str,
        len: usize,
    ) -> Result<Self::SerializeTupleVariant, Self::Error> {
        Ok(Strict {
            inner: self
                .inner
                .serialize_tuple_variant(name, variant_index, variant, len)?,
            non_finite: self.non_finite,
        })
    }

    fn serialize_map(self, len: Option<usize>) -> Result<Self::SerializeMap, Self::Error> {
        Ok(Strict {
            inner: self.inner.serialize_map(len)?,
            non_finite: self.non_finite,
        })
    }

    fn serialize_struct(
        self,
        name: &'static str,
        len: usize,
    ) -> Result<Self::SerializeStruct, Self::Error> {
        Ok(Strict {
            inner: self.inner.serialize_struct(name, len)?,
            non_finite: self.non_finite,
        })
    }

    fn serialize_struct_variant(
        self,
        name: &'static str,
        variant_index: u32,
        variant: &'static str,
        len: usize,
    ) -> Result<Self::SerializeStructVariant, Self::Error> {
        Ok(Strict {
            inner: self
                .inner
                .serialize_struct_variant(name, variant_index, variant, len)?,
            non_finite: self.non_finite,
        })
    }

    fn collect_str<T: ?Sized + std::fmt::Display>(
        self,
        value: &T,
    ) -> Result<Self::Ok, Self::Error> {
        self.inner.collect_str(value)
    }

    fn is_human_readable(&self) -> bool {
        self.inner.is_human_readable()
    }
}

impl<C: SerializeSeq> SerializeSeq for Strict<'_, C> {
    type Ok = C::Ok;
    type Error = C::Error;

    fn serialize_element<T: ?Sized + Serialize>(&mut self, value: &T) -> Result<(), Self::Error> {
        self.inner.serialize_element(&Wrap {
            value,
            non_finite: self.non_finite,
        })
    }

    fn end(self) -> Result<Self::Ok, Self::Error> {
        self.inner.end()
    }
}

impl<C: SerializeTuple> SerializeTuple for Strict<'_, C> {
    type Ok = C::Ok;
    type Error = C::Error;

    fn serialize_element<T: ?Sized + Serialize>(&mut self, value: &T) -> Result<(), Self::Error> {
        self.inner.serialize_element(&Wrap {
            value,
            non_finite: self.non_finite,
        })
    }

    fn end(self) -> Result<Self::Ok, Self::Error> {
        self.inner.end()
    }
}

impl<C: SerializeTupleStruct> SerializeTupleStruct for Strict<'_, C> {
    type Ok = C::Ok;
    type Error = C::Error;

    fn serialize_field<T: ?Sized + Serialize>(&mut self, value: &T) -> Result<(), Self::Error> {
        self.inner.serialize_field(&Wrap {
            value,
            non_finite: self.non_finite,
        })
    }

    fn end(self) -> Result<Self::Ok, Self::Error> {
        self.inner.end()
    }
}

impl<C: SerializeTupleVariant> SerializeTupleVariant for Strict<'_, C> {
    type Ok = C::Ok;
    type Error = C::Error;

    fn serialize_field<T: ?Sized + Serialize>(&mut self, value: &T) -> Result<(), Self::Error> {
        self.inner.serialize_field(&Wrap {
            value,
            non_finite: self.non_finite,
        })
    }

    fn end(self) -> Result<Self::Ok, Self::Error> {
        self.inner.end()
    }
}

impl<C: SerializeMap> SerializeMap for Strict<'_, C> {
    type Ok = C::Ok;
    type Error = C::Error;

    fn serialize_key<T: ?Sized + Serialize>(&mut self, key: &T) -> Result<(), Self::Error> {
        self.inner.serialize_key(&Wrap {
            value: key,
            non_finite: self.non_finite,
        })
    }

    fn serialize_value<T: ?Sized + Serialize>(&mut self, value: &T) -> Result<(), Self::Error> {
        self.inner.serialize_value(&Wrap {
            value,
            non_finite: self.non_finite,
        })
    }

    fn end(self) -> Result<Self::Ok, Self::Error> {
        self.inner.end()
    }
}

impl<C: SerializeStruct> SerializeStruct for Strict<'_, C> {
    type Ok = C::Ok;
    type Error = C::Error;

    fn serialize_field<T: ?Sized + Serialize>(
        &mut self,
        key: &'static str,
        value: &T,
    ) -> Result<(), Self::Error> {
        self.inner.serialize_field(
            key,
            &Wrap {
                value,
                non_finite: self.non_finite,
            },
        )
    }

    fn skip_field(&mut self, key: &'static str) -> Result<(), Self::Error> {
        self.inner.skip_field(key)
    }

    fn end(self) -> Result<Self::Ok, Self::Error> {
        self.inner.end()
    }
}

impl<C: SerializeStructVariant> SerializeStructVariant for Strict<'_, C> {
    type Ok = C::Ok;
    type Error = C::Error;

    fn serialize_field<T: ?Sized + Serialize>(
        &mut self,
        key: &'static str,
        value: &T,
    ) -> Result<(), Self::Error> {
        self.inner.serialize_field(
            key,
            &Wrap {
                value,
                non_finite: self.non_finite,
            },
        )
    }

    fn skip_field(&mut self, key: &'static str) -> Result<(), Self::Error> {
        self.inner.skip_field(key)
    }

    fn end(self) -> Result<Self::Ok, Self::Error> {
        self.inner.end()
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use serde::Serialize;
    use serde::ser::{SerializeMap, SerializeSeq, Serializer};

    use super::*;

    fn json<T: Serialize + ?Sized>(value: &T) -> String {
        String::from_utf8(serialize_strict(value).expect("serializes")).expect("utf-8")
    }

    #[derive(Serialize)]
    struct Order<'a> {
        zeta: u32,
        alpha: &'a str,
        amount: f64,
        tags: Vec<&'a str>,
        note: Option<&'a str>,
    }

    #[test]
    fn keeps_struct_field_order_and_finite_floats() {
        let order = Order {
            zeta: 1,
            alpha: "a/b é",
            amount: 99.9,
            tags: vec!["x", "y"],
            note: None,
        };
        assert_eq!(
            json(&order),
            r#"{"zeta":1,"alpha":"a/b é","amount":99.9,"tags":["x","y"],"note":null}"#
        );
    }

    #[test]
    fn does_not_escape_slash_or_non_ascii_but_escapes_controls() {
        let mut map = BTreeMap::new();
        map.insert("k", "http://x/y \u{1F600} \u{2028} \"q\" \n");
        assert_eq!(
            json(&map),
            "{\"k\":\"http://x/y \u{1F600} \u{2028} \\\"q\\\" \\n\"}"
        );
    }

    #[test]
    fn rejects_nan_and_infinity_at_any_depth() {
        for bad in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            let mut map = BTreeMap::new();
            map.insert("a", vec![vec![bad]]);
            assert!(
                matches!(serialize_strict(&map), Err(EncodeError::NonFiniteFloat)),
                "{bad}"
            );
        }
        let mut map = BTreeMap::new();
        map.insert("a", f32::NAN);
        assert!(matches!(
            serialize_strict(&map),
            Err(EncodeError::NonFiniteFloat)
        ));
        // `Option<f64>`, newtype structs and tuples go through the proxy too.
        assert!(matches!(
            serialize_strict(&(Some(f64::NAN), 1)),
            Err(EncodeError::NonFiniteFloat)
        ));
    }

    #[test]
    fn rejects_non_finite_float_map_keys_and_values_written_by_hand() {
        struct Handwritten;
        impl Serialize for Handwritten {
            fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
                let mut map = s.serialize_map(Some(1))?;
                map.serialize_entry("k", &f64::INFINITY)?;
                map.end()
            }
        }
        assert!(matches!(
            serialize_strict(&Handwritten),
            Err(EncodeError::NonFiniteFloat)
        ));

        struct Seq;
        impl Serialize for Seq {
            fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
                let mut seq = s.serialize_seq(None)?;
                seq.serialize_element(&1)?;
                seq.serialize_element(&f64::NAN)?;
                seq.end()
            }
        }
        assert!(matches!(
            serialize_strict(&Seq),
            Err(EncodeError::NonFiniteFloat)
        ));
    }

    #[test]
    fn a_failing_serialize_impl_is_a_serialize_error_not_a_non_finite_one() {
        struct Failing;
        impl Serialize for Failing {
            fn serialize<S: Serializer>(&self, _: S) -> Result<S::Ok, S::Error> {
                Err(serde::ser::Error::custom("boom"))
            }
        }
        assert!(matches!(
            serialize_strict(&Failing),
            Err(EncodeError::Serialize(_))
        ));
    }
}
