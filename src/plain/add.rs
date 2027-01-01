//! Adds one item to a collection, for cargo. `../add.rt` has the same with a contract.

pub(crate) fn add<T, C: Extend<T>>(all: &mut C, item: T) {
    all.extend(Some(item));
}
