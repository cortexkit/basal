use std::sync::OnceLock;

use super::converted_store_pair;

pub(super) struct CutShard {
    index: usize,
    count: usize,
}

impl CutShard {
    pub(super) fn new(name: &str, registered: &[&str]) -> Self {
        Self {
            index: registered.iter().position(|&shard| shard == name).unwrap(),
            count: registered.len(),
        }
    }

    pub(super) fn indices(&self, cuts: usize) -> impl Iterator<Item = usize> {
        // Interleave shorter early cuts and longer late cuts across workers.
        let for_shard = |index| (index..cuts).step_by(self.count);
        let mut assigned: Vec<_> = (0..self.count).flat_map(for_shard).collect();
        assigned.sort_unstable();
        assert!(
            assigned.into_iter().eq(0..cuts),
            "shards must cover every cut exactly once"
        );
        for_shard(self.index)
    }
}

// The same list generates the test entry points and their shard indices, so a
// removed entry point redistributes its cuts rather than leaving a hole.
macro_rules! cut_shards {
    ($exercise:ident; $($group:ident: $layout:expr => [$($name:ident),+]),+ $(,)?) => {
        $(mod $group {
            use super::*;

            $crate::restore_command::swap::tests::cut_shards::cut_shards!(
                @tests $exercise, $layout, &[$(stringify!($name)),+]; $($name),+
            );
        })+
    };
    (@tests $exercise:ident, $layout:expr, $registered:expr; $($name:ident),+) => {
        $(#[tokio::test]
        async fn $name() {
            let shard = $crate::restore_command::swap::tests::cut_shards::CutShard::new(
                stringify!($name), $registered,
            );
            $exercise($layout, shard).await;
        })+
    };
}

pub(super) use cut_shards;

pub(super) fn matrix_store_pair(original: bool) -> &'static (Vec<u8>, Vec<u8>) {
    // Give the backup and original different store IDs. Only the checkpointed
    // bytes are shared; each cut creates its own folders, file identities,
    // handoff document and receipts.
    static ORIGINAL: OnceLock<(Vec<u8>, Vec<u8>)> = OnceLock::new();
    static BACKUP: OnceLock<(Vec<u8>, Vec<u8>)> = OnceLock::new();
    let seed = if original { &ORIGINAL } else { &BACKUP };
    seed.get_or_init(|| converted_store_pair(|_| {}))
}
