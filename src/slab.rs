//! Values at stable indices. rattle_rt uses this too.

/// Values at stable indices, with O(1) insert and remove.
pub struct Slab<T> {
    slots: Vec<Option<T>>,
    free: Vec<usize>,
}

impl<T> Slab<T> {
    pub const fn new() -> Slab<T> {
        Slab { slots: Vec::new(), free: Vec::new() }
    }

    pub fn insert(&mut self, value: T) -> usize {
        match self.free.pop() {
            Some(index) => {
                self.slots[index] = Some(value);
                index
            }
            None => {
                self.slots.push(Some(value));
                self.slots.len() - 1
            }
        }
    }

    pub fn remove(&mut self, index: usize) -> Option<T> {
        let slot = self.slots.get_mut(index)?;
        let value = slot.take();
        if value.is_some() {
            self.free.push(index);
        }
        value
    }

    pub fn get(&self, index: usize) -> Option<&T> {
        match self.slots.get(index) {
            Some(slot) => slot.as_ref(),
            None => None,
        }
    }

    pub fn get_mut(&mut self, index: usize) -> Option<&mut T> {
        match self.slots.get_mut(index) {
            Some(slot) => slot.as_mut(),
            None => None,
        }
    }

    pub fn len(&self) -> usize {
        self.slots.len() - self.free.len()
    }

    /// One more than the largest index in use.
    pub fn capacity(&self) -> usize {
        self.slots.len()
    }

    /// Everything that was in it, leaving it empty.
    pub fn take_all(&mut self) -> Vec<T> {
        self.free.clear();
        let slots = std::mem::take(&mut self.slots);
        let mut all = Vec::with_capacity(slots.len());
        for slot in slots {
            if let Some(value) = slot {
                all.push(value);
            }
        }
        all
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_slab_reuses_indices() {
        let mut slab: Slab<u32> = Slab::new();
        let a = slab.insert(1);
        let b = slab.insert(2);
        assert_eq!(slab.remove(a), Some(1));
        assert_eq!(slab.remove(a), None);
        assert_eq!(slab.insert(3), a);
        assert_eq!((slab.get(a), slab.get(b), slab.len()), (Some(&3), Some(&2), 2));
        assert_eq!(slab.take_all(), vec![3, 2]);
        assert_eq!(slab.len(), 0);
    }
}
