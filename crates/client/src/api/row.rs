use serde::de::{self, Deserializer, MapAccess, SeqAccess, Visitor};
use serde::{Deserialize, Serialize};
use std::collections::btree_map::{self, BTreeMap};
use std::fmt;
use zemdb_core::schema::MAX_COLUMNS;
use zemdb_core::Value;

/// A map of the values of some columns of a table, by the names of the columns. It deserializes
/// with at most [`MAX_COLUMNS`] entries ([`Columns`]).
macro_rules! columns {
    ($(#[$doc:meta])* $name:ident) => {
        $(#[$doc])*
        #[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
        #[serde(transparent)]
        pub struct $name(BTreeMap<String, Value>);

        impl<'de> Deserialize<'de> for $name {
            fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                deserializer.deserialize_map(Columns).map(Self)
            }
        }

        impl $name {
            /// Without columns.
            pub fn new() -> Self {
                Self::default()
            }

            /// With `value` in `column`, in place of the value it had.
            pub fn with(mut self, column: impl Into<String>, value: impl Into<Value>) -> Self {
                self.set(column, value);
                self
            }

            /// Puts `value` in `column`, and returns the value it had.
            pub fn set(
                &mut self,
                column: impl Into<String>,
                value: impl Into<Value>,
            ) -> Option<Value> {
                self.0.insert(column.into(), value.into())
            }

            /// The value of `column`, if it has one.
            pub fn get(&self, column: &str) -> Option<&Value> {
                self.0.get(column)
            }

            /// Takes `column` out, with its value.
            pub fn remove(&mut self, column: &str) -> Option<Value> {
                self.0.remove(column)
            }

            /// How many columns it has.
            pub fn len(&self) -> usize {
                self.0.len()
            }

            /// Whether it has no columns.
            pub fn is_empty(&self) -> bool {
                self.0.is_empty()
            }

            /// Its columns with their values, in the order of their names.
            pub fn iter(&self) -> btree_map::Iter<'_, String, Value> {
                self.0.iter()
            }
        }

        impl<C: Into<String>, V: Into<Value>> FromIterator<(C, V)> for $name {
            fn from_iter<I: IntoIterator<Item = (C, V)>>(columns: I) -> Self {
                let columns = columns.into_iter();
                Self(columns.map(|(column, value)| (column.into(), value.into())).collect())
            }
        }

        impl IntoIterator for $name {
            type Item = (String, Value);
            type IntoIter = btree_map::IntoIter<String, Value>;

            fn into_iter(self) -> Self::IntoIter {
                self.0.into_iter()
            }
        }

        impl<'a> IntoIterator for &'a $name {
            type Item = (&'a String, &'a Value);
            type IntoIter = btree_map::Iter<'a, String, Value>;

            fn into_iter(self) -> Self::IntoIter {
                self.0.iter()
            }
        }
    };
}

/// What deserializes the columns of a [`Row`] or a [`Key`], and the names of the columns of a
/// scan ([`column_names`]): at most [`MAX_COLUMNS`], as many as a table has columns. Those that
/// declare more do not deserialize, before any is read, and those that bring more, once they do:
/// so what a command holds is bounded by the columns of a table, and not only by its bytes, of
/// which an empty name takes one.
struct Columns;

/// The error of more than [`MAX_COLUMNS`], once `count` is.
fn at_most<E: de::Error>(count: usize) -> Result<(), E> {
    match count > MAX_COLUMNS {
        true => Err(E::invalid_length(count, &"at most 65535 columns")),
        false => Ok(()),
    }
}

impl<'de> Visitor<'de> for Columns {
    type Value = BTreeMap<String, Value>;

    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        write!(formatter, "at most {MAX_COLUMNS} columns")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        at_most(map.size_hint().unwrap_or(0))?;
        let (mut columns, mut count) = (BTreeMap::new(), 0);
        while let Some((column, value)) = map.next_entry()? {
            count += 1;
            at_most(count)?;
            columns.insert(column, value);
        }
        Ok(columns)
    }
}

/// The names of the columns of a scan, which [`Columns`] bounds.
struct Names;

impl<'de> Visitor<'de> for Names {
    type Value = Vec<String>;

    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        Columns.expecting(formatter)
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
        at_most(seq.size_hint().unwrap_or(0))?;
        let mut names = Vec::new();
        while let Some(name) = seq.next_element()? {
            at_most(names.len() + 1)?;
            names.push(name);
        }
        Ok(names)
    }
}

/// Deserializes the names of the columns of a scan, if it names them: at most [`MAX_COLUMNS`].
pub(crate) fn column_names<'de, D>(deserializer: D) -> Result<Option<Vec<String>>, D::Error>
where
    D: Deserializer<'de>,
{
    struct Named(Vec<String>);

    impl<'de> Deserialize<'de> for Named {
        fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
            deserializer.deserialize_seq(Names).map(Named)
        }
    }

    let named = Option::<Named>::deserialize(deserializer)?;
    Ok(named.map(|Named(names)| names))
}

columns! {
    /// A row of a table, as the values of its columns by their names.
    ///
    /// A row that a read gives has every column of the schema it was read with (those a short
    /// row, written before a column was added, does not have, in `NULL`), or the columns that its
    /// scan asks for.
    Row
}

columns! {
    /// The key of a row of a table: the values of the columns of its primary key, by their
    /// names. The key of a read has every column of the primary key, the owner column too, if it
    /// is one of them; that of a write may lack the owner column, which the client fills, or have
    /// it with the owner of the client, as the key that an insert returns has it.
    Key
}
