//! A ship's items, packed: there are hundreds of millions of them, and as JSON they would
//! be most of the database. Each is four numbers in LEB128, which takes a byte or two for
//! nearly all of them: the flag, the type, how many were destroyed and how many dropped.

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Item {
    pub flag: u64,
    pub item_type_id: u64,
    #[serde(default, skip_serializing_if = "is_none")]
    pub quantity_destroyed: u64,
    #[serde(default, skip_serializing_if = "is_none")]
    pub quantity_dropped: u64,
}

#[allow(clippy::trivially_copy_pass_by_ref, reason = "serde hands a reference")]
fn is_none(quantity: &u64) -> bool {
    *quantity == 0
}

impl Item {
    /// Whether it was fitted, or a drone or fighter in its bay, and not just carried.
    pub fn is_fitted(&self) -> bool {
        matches!(self.flag, 11..=34 | 87 | 92..=99 | 125..=132 | 158 | 159..=163)
    }
}

pub fn pack(items: &[Item]) -> Vec<u8> {
    let mut out = Vec::with_capacity(items.len() * 8);
    for item in items {
        for number in [
            item.flag,
            item.item_type_id,
            item.quantity_destroyed,
            item.quantity_dropped,
        ] {
            put(&mut out, number);
        }
    }
    out
}

/// The items in `bytes`. What is cut off in the middle of one is left out.
pub fn unpack(mut bytes: &[u8]) -> Vec<Item> {
    let mut items = Vec::new();
    while let (Some(flag), Some(item_type_id), Some(destroyed), Some(dropped)) = (
        take(&mut bytes),
        take(&mut bytes),
        take(&mut bytes),
        take(&mut bytes),
    ) {
        items.push(Item {
            flag,
            item_type_id,
            quantity_destroyed: destroyed,
            quantity_dropped: dropped,
        });
    }
    items
}

#[allow(clippy::cast_possible_truncation, reason = "masked to seven bits")]
fn put(out: &mut Vec<u8>, mut number: u64) {
    while number >= 0x80 {
        out.push((number & 0x7f) as u8 | 0x80);
        number >>= 7;
    }
    out.push(number as u8);
}

fn take(bytes: &mut &[u8]) -> Option<u64> {
    let mut number = 0;
    for shift in (0..64).step_by(7) {
        let (first, rest) = bytes.split_first()?;
        *bytes = rest;
        number |= u64::from(first & 0x7f) << shift;
        if first & 0x80 == 0 {
            return Some(number);
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    fn item(flag: u64, item_type_id: u64, destroyed: u64, dropped: u64) -> Item {
        Item {
            flag,
            item_type_id,
            quantity_destroyed: destroyed,
            quantity_dropped: dropped,
        }
    }

    #[test]
    fn items_come_back_as_they_were() {
        let items = [
            item(27, 2410, 1, 0),
            item(5, 81143, 0, 4_000_000_000),
            item(158, 23057, u64::MAX, 127),
        ];
        let packed = pack(&items);
        assert_eq!(unpack(&packed), items);
        assert_eq!(pack(&items[..1]).len(), 5);
        assert_eq!(unpack(&packed[..packed.len() - 1]), items[..2]);
        assert_eq!(unpack(&[]), []);
    }

    #[test]
    fn only_what_is_in_a_slot_or_a_bay_is_fitted() {
        for flag in [11, 19, 34, 87, 92, 125, 158, 159] {
            assert!(item(flag, 1, 1, 0).is_fitted(), "{flag}");
        }
        for flag in [5, 90, 133, 155] {
            assert!(!item(flag, 1, 1, 0).is_fitted(), "{flag}");
        }
    }
}
