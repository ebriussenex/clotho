use std::collections::HashMap;

pub struct Ownership {
    local: String,
    /// Sorted, deduplicated, always contains local.
    nodes: Vec<String>,
    seed: u64,
}

pub enum Owner<'a> {
    Local,
    Remote(&'a str),
}

impl Ownership {
    pub fn new(local: String, peers: impl IntoIterator<Item = String>, seed: u64) -> Self {
        let mut nodes: Vec<String> = peers.into_iter().collect();
        nodes.push(local.clone());
        nodes.sort_unstable();
        nodes.dedup();

        Self { local, nodes, seed }
    }

    pub fn owner(&self, key: &str) -> Owner<'_> {
        let node = self.owner_node(key);
        if node == self.local {
            Owner::Local
        } else {
            Owner::Remote(node)
        }
    }

    fn owner_node(&self, key: &str) -> &str {
        let key_hash = wyhash::v1::wyhash(key.as_bytes(), self.seed);
        self.nodes
            .iter()
            .max_by_key(|node| wyhash::v1::wyhash(node.as_bytes(), key_hash))
            .map_or(self.local.as_str(), String::as_str)
    }

    pub fn partition<T, C: Default + Extend<T>>(
        &self,
        items: impl IntoIterator<Item = T>,
        key: impl Fn(&T) -> &str,
    ) -> Partitioned<'_, C> {
        let mut partitioned = Partitioned {
            local: C::default(),
            remote: HashMap::new(),
        };

        for item in items {
            match self.owner(key(&item)) {
                Owner::Local => partitioned.local.extend([item]),
                Owner::Remote(node) => partitioned.remote.entry(node).or_default().extend([item]),
            }
        }
        partitioned
    }
}

#[derive(Debug)]
pub struct Partitioned<'a, C> {
    pub local: C,
    pub remote: HashMap<&'a str, C>,
}

#[cfg(test)]
mod tests {
    use super::*;

    const SEED: u64 = 7;
    const KEYS: [&str; 6] = ["orders", "payments", "audit", "clicks", "users", ""];

    fn ownership(local: &str, peers: &[&str]) -> Ownership {
        Ownership::new(
            local.to_string(),
            peers.iter().map(|id| id.to_string()),
            SEED,
        )
    }

    #[test]
    fn all_nodes_agree_on_owner() {
        let n1 = ownership("n1", &["n2", "n3"]);
        let n2 = ownership("n2", &["n3", "n1"]);
        let n3 = ownership("n3", &["n1", "n2"]);

        for key in KEYS {
            assert_eq!(n1.owner_node(key), n2.owner_node(key));
            assert_eq!(n1.owner_node(key), n3.owner_node(key));
        }
    }

    #[test]
    fn exactly_one_node_is_local_owner() {
        let ring = [
            ownership("n1", &["n2", "n3"]),
            ownership("n2", &["n1", "n3"]),
            ownership("n3", &["n1", "n2"]),
        ];

        for key in KEYS {
            let local_owners = ring
                .iter()
                .filter(|o| matches!(o.owner(key), Owner::Local))
                .count();
            assert_eq!(local_owners, 1, "key {key:?}");
        }
    }

    #[test]
    fn duplicates_and_self_in_peers_are_ignored() {
        let clean = ownership("n1", &["n2", "n3"]);
        let noisy = ownership("n1", &["n3", "n2", "n2", "n1"]);

        for key in KEYS {
            assert_eq!(clean.owner_node(key), noisy.owner_node(key));
        }
    }

    #[test]
    fn single_node_owns_everything() {
        let single = ownership("n1", &[]);
        for key in KEYS {
            assert!(matches!(single.owner(key), Owner::Local));
        }
    }

    #[test]
    fn adding_node_moves_keys_only_to_new_node() {
        let before = ownership("n1", &["n2", "n3"]);
        let after = ownership("n1", &["n2", "n3", "n4"]);

        for i in 0..1000 {
            let key = format!("key-{i}");
            let (old, new) = (before.owner_node(&key), after.owner_node(&key));
            assert!(old == new || new == "n4", "{key}: {old} -> {new}");
        }
    }

    #[test]
    fn removing_node_moves_only_its_keys() {
        let before = ownership("n1", &["n2", "n3"]);
        let after = ownership("n1", &["n3"]);

        for i in 0..1000 {
            let key = format!("key-{i}");
            let (old, new) = (before.owner_node(&key), after.owner_node(&key));
            assert!(old == new || old == "n2", "{key}: {old} -> {new}");
        }
    }

    #[test]
    fn partition_groups_items_by_owner() {
        let ring = ownership("n1", &["n2", "n3"]);
        let keys: Vec<String> = (0..100).map(|i| format!("key-{i}")).collect();

        let partitioned: Partitioned<Vec<String>> = ring.partition(keys.clone(), String::as_str);

        for key in &partitioned.local {
            assert!(matches!(ring.owner(key), Owner::Local), "{key}");
        }
        for (owner, keys) in &partitioned.remote {
            assert_ne!(*owner, "n1");
            for key in keys {
                assert_eq!(ring.owner_node(key), *owner, "{key}");
            }
        }
        let total =
            partitioned.local.len() + partitioned.remote.values().map(Vec::len).sum::<usize>();
        assert_eq!(total, keys.len());
    }

    // not a contract test, rather a sanity check to catch possible degenerate bug in case `owner()
    // always gives same node`
    #[test]
    fn owner_is_not_degenerate() {
        let ring = ownership("n1", &["n2", "n3"]);
        let mut counts = std::collections::HashMap::new();
        for i in 0..3000 {
            *counts
                .entry(ring.owner_node(&format!("key-{i}")).to_string())
                .or_insert(0) += 1;
        }

        for node in ["n1", "n2", "n3"] {
            let count = counts.get(node).copied().unwrap_or(0);
            assert!((800..=1200).contains(&count), "{node}: {count}");
        }
    }
}
