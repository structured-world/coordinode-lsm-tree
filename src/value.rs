// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2024-present, fjall-rs
// Copyright (c) 2026-present, Dmitry Prudnikov

use crate::{Slice, ValueType, key::InternalKey};

/// User defined key
pub(crate) type UserKey = Slice;

/// User defined data (blob of bytes)
pub(crate) type UserValue = Slice;

/// Sequence number - a monotonically increasing counter
///
/// Values with the same seqno are part of the same batch.
///
/// A value with a higher sequence number shadows an item with the
/// same key and lower sequence number.
/// This enables MVCC.
///
/// Stale items are lazily garbage-collected during compaction.
pub type SeqNo = u64;

/// Internal representation of KV pairs
#[derive(Clone)]
pub struct InternalValue {
    /// Internal key
    pub key: InternalKey,

    /// User-defined value - an arbitrary byte array
    ///
    /// Supports up to 2^32 bytes
    pub value: UserValue,
}

impl InternalValue {
    /// Creates a new [`Self`].
    ///
    /// # Panics
    ///
    /// Panics if the key length is empty or greater than 2^16, or the value length is greater than 2^32.
    pub fn new<V: Into<UserValue>>(key: InternalKey, value: V) -> Self {
        let value = value.into();

        assert!(!key.user_key.is_empty(), "key may not be empty");
        assert!(
            u32::try_from(value.len()).is_ok(),
            "values can be 2^32 bytes in length"
        );

        Self { key, value }
    }

    /// Creates a new [`Self`].
    ///
    /// # Panics
    ///
    /// Panics if the key length is empty or greater than 2^16, or the value length is greater than 2^32.
    pub fn from_components<K: Into<UserKey>, V: Into<UserValue>>(
        user_key: K,
        value: V,
        seqno: SeqNo,
        value_type: ValueType,
    ) -> Self {
        let key = InternalKey::new(user_key, seqno, value_type);
        Self::new(key, value)
    }

    /// Creates a new tombstone.
    ///
    /// # Panics
    ///
    /// Panics if the key length is empty or greater than 2^16.
    pub fn new_tombstone<K: Into<UserKey>>(key: K, seqno: u64) -> Self {
        let key = InternalKey::new(key, seqno, ValueType::Tombstone);
        Self::new(key, vec![])
    }

    /// Creates a new weak tombstone.
    ///
    /// # Panics
    ///
    /// Panics if the key length is empty or greater than 2^16.
    pub fn new_weak_tombstone<K: Into<UserKey>>(key: K, seqno: u64) -> Self {
        let key = InternalKey::new(key, seqno, ValueType::WeakTombstone);
        Self::new(key, vec![])
    }

    /// Creates a new merge operand.
    ///
    /// # Panics
    ///
    /// Panics if the key is empty or longer than 2^16 bytes, or the value is longer than 2^32 bytes.
    pub fn new_merge_operand<K: Into<UserKey>, V: Into<UserValue>>(
        key: K,
        value: V,
        seqno: u64,
    ) -> Self {
        let key = InternalKey::new(key, seqno, ValueType::MergeOperand);
        Self::new(key, value)
    }

    #[doc(hidden)]
    #[must_use]
    pub fn is_tombstone(&self) -> bool {
        self.key.is_tombstone()
    }
}

/// One version of a key as a point read finds it, without the key: it is the
/// one that was asked for.
///
/// The value lies first and the type last, so a move of either is a move of
/// whole words. With the type's one byte ahead of the value, the value is moved
/// together with the padding between them, by two loads that overlap: neither
/// can take what was just stored by the move before, and each waits for it to
/// reach the cache, on every read.
#[derive(Clone, Debug)]
#[cfg_attr(test, derive(PartialEq))]
#[repr(C)]
pub(crate) struct KeyVersion {
    /// Its value: a view of the block or page that stores it whole, if one
    /// does.
    pub(crate) value: UserValue,
    /// The version's seqno: as its table stores it where the table's blocks
    /// are read, the tree's own in what the table answers.
    pub(crate) seqno: SeqNo,
    /// What the version is.
    pub(crate) value_type: ValueType,
}

impl KeyVersion {
    /// The version `entry` holds.
    #[inline]
    pub(crate) fn of(entry: &InternalValue) -> Self {
        Self {
            value: entry.value.clone(),
            seqno: entry.key.seqno,
            value_type: entry.key.value_type,
        }
    }

    /// This version as the entry of `key`, which is copied.
    pub(crate) fn into_entry(self, key: &[u8]) -> InternalValue {
        InternalValue {
            key: InternalKey {
                user_key: key.into(),
                seqno: self.seqno,
                value_type: self.value_type,
            },
            value: self.value,
        }
    }
}

impl From<InternalValue> for KeyVersion {
    #[inline]
    fn from(entry: InternalValue) -> Self {
        Self {
            value: entry.value,
            seqno: entry.key.seqno,
            value_type: entry.key.value_type,
        }
    }
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
impl PartialEq for InternalValue {
    fn eq(&self, other: &Self) -> bool {
        self.key == other.key
    }
}

#[cfg_attr(coverage_nightly, coverage(off))]
impl core::fmt::Debug for InternalValue {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        write!(
            f,
            "{:?} => {:?}",
            self.key,
            if self.value.len() >= 100 {
                format!("[ ... {} bytes ]", self.value.len())
            } else {
                format!("{:?}", self.value)
            }
        )
    }
}

#[cfg(test)]
mod tests;
