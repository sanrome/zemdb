use serde::de::{self, Deserializer, MapAccess, SeqAccess, Visitor};
use serde::Deserialize;
use std::collections::BTreeMap;
use std::fmt;
use std::marker::PhantomData;
use zemdb_core::schema::MAX_COLUMNS;
use zemdb_core::Value;

/// A map of the values of some columns of a table, of the type `$value`, by the names of the
/// columns. It deserializes with at most [`MAX_COLUMNS`] entries ([`Columns`]).
macro_rules! columns {
    ($(#[$doc:meta])* $name:ident, $value:ty) => {
        $(#[$doc])*
        #[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize)]
        #[serde(transparent)]
        pub struct $name(std::collections::BTreeMap<String, $value>);

        impl<'de> serde::Deserialize<'de> for $name {
            fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                let columns = $crate::api::row::Columns::default();
                deserializer.deserialize_map(columns).map(Self)
            }
        }

        impl $name {
            /// Without columns.
            pub fn new() -> Self {
                Self::default()
            }

            /// With `value` in `column`, in place of the value it had.
            pub fn with(mut self, column: impl Into<String>, value: impl Into<$value>) -> Self {
                self.set(column, value);
                self
            }

            /// Puts `value` in `column`, and returns the value it had.
            pub fn set(
                &mut self,
                column: impl Into<String>,
                value: impl Into<$value>,
            ) -> Option<$value> {
                self.0.insert(column.into(), value.into())
            }

            /// The value of `column`, if it has one.
            pub fn get(&self, column: &str) -> Option<&$value> {
                self.0.get(column)
            }

            /// Takes `column` out, with its value.
            pub fn remove(&mut self, column: &str) -> Option<$value> {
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
            pub fn iter(&self) -> std::collections::btree_map::Iter<'_, String, $value> {
                self.0.iter()
            }
        }

        impl<C: Into<String>, V: Into<$value>> FromIterator<(C, V)> for $name {
            fn from_iter<I: IntoIterator<Item = (C, V)>>(columns: I) -> Self {
                let columns = columns.into_iter();
                Self(columns.map(|(column, value)| (column.into(), value.into())).collect())
            }
        }

        impl IntoIterator for $name {
            type Item = (String, $value);
            type IntoIter = std::collections::btree_map::IntoIter<String, $value>;

            fn into_iter(self) -> Self::IntoIter {
                self.0.into_iter()
            }
        }

        impl<'a> IntoIterator for &'a $name {
            type Item = (&'a String, &'a $value);
            type IntoIter = std::collections::btree_map::Iter<'a, String, $value>;

            fn into_iter(self) -> Self::IntoIter {
                self.0.iter()
            }
        }
    };
}

pub(crate) use columns;

/// What deserializes the columns of a [`Row`] or a [`Key`], and the names of the columns of a
/// scan ([`column_names`]): at most [`MAX_COLUMNS`], as many as a table has columns. Those that
/// declare more do not deserialize, before any is read, and those that bring more, once they do:
/// so what a command holds is bounded by the columns of a table, and not only by its bytes, of
/// which an empty name takes one. Its values are of the type `V`.
pub(crate) struct Columns<V>(PhantomData<V>);

impl<V> Default for Columns<V> {
    fn default() -> Self {
        Self(PhantomData)
    }
}

/// The error of more than [`MAX_COLUMNS`], once `count` is.
fn at_most<E: de::Error>(count: usize) -> Result<(), E> {
    match count > MAX_COLUMNS {
        true => Err(E::invalid_length(count, &"at most 65535 columns")),
        false => Ok(()),
    }
}

impl<'de, V: Deserialize<'de>> Visitor<'de> for Columns<V> {
    type Value = BTreeMap<String, V>;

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
        Columns::<Value>::default().expecting(formatter)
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
    Row,
    Value
}

columns! {
    /// The key of a row of a table: the values of the columns of its primary key, by their
    /// names. The key of a read has every column of the primary key, the owner column too, if it
    /// is one of them; that of a write may lack the owner column, which the client fills, or have
    /// it with the owner of the client, as the key that an insert returns has it.
    Key,
    Value
}
