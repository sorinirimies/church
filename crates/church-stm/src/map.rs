//! The hash map and set the containers keep their keys in: the standard library's, or without it `hashbrown`, which is the same map.

#[cfg(feature = "std")]
pub(crate) use std::collections::{HashMap, HashSet, hash_map::RandomState};

#[cfg(not(feature = "std"))]
pub(crate) use hashbrown::{DefaultHashBuilder as RandomState, HashMap, HashSet};
