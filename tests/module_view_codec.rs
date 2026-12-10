//! Property and unit tests for the `Module1.View` flat-list codec & `ViewCache`
//! (CORE-007 Slice 4, acceptance 12, failure row "Malformed view tree").

use std::collections::HashMap;

use ouro_ipc::IpcError;
use ouro_ipc::module::{ViewCache, ViewNode, decode_view_nodes, encode_view_nodes};
use proptest::prelude::*;
use zbus::{OwnedVariant, Variant};

fn variant_str(s: &str) -> OwnedVariant {
    Variant::from(s)
        .try_into_owned()
        .expect("owned str variant")
}

fn variant_u32(v: u32) -> OwnedVariant {
    Variant::from(v)
        .try_into_owned()
        .expect("owned u32 variant")
}

fn arb_valid_tree() -> impl Strategy<Value = Vec<ViewNode>> {
    prop::collection::vec(
        (
            "[a-z]{1,12}",
            prop::collection::vec(("[a-z]{1,8}", "[a-z0-9 ]{0,16}"), 0..=4),
            any::<usize>(),
        ),
        1..=24,
    )
    .prop_map(|specs| {
        let mut nodes: Vec<ViewNode> = Vec::with_capacity(specs.len());
        for (idx, (kind, kv, parent_pick)) in specs.into_iter().enumerate() {
            let id = u32::try_from(idx + 1).expect("id fits u32");
            let parent = if idx == 0 {
                0
            } else {
                // Either another root (0) or an earlier node (1..=idx).
                let choice = parent_pick % (idx + 1);
                u32::try_from(choice).expect("parent fits u32")
            };
            let mut props = HashMap::new();
            for (k, v) in kv {
                props.insert(k, variant_str(&v));
            }
            nodes.push(ViewNode {
                id,
                parent,
                kind,
                props,
            });
        }
        nodes
    })
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    #[test]
    fn view_flat_list_round_trips_and_parents_precede_children(nodes in arb_valid_tree()) {
        let encoded = encode_view_nodes(&nodes).expect("encode valid tree");
        let decoded = decode_view_nodes(encoded, 65_536).expect("decode valid tree");
        prop_assert_eq!(decoded.len(), nodes.len());

        let mut seen = std::collections::HashSet::new();
        for (orig, got) in nodes.iter().zip(decoded.iter()) {
            prop_assert_eq!(got.id, orig.id);
            prop_assert_eq!(got.parent, orig.parent);
            prop_assert_eq!(&got.kind, &orig.kind);
            prop_assert_eq!(got.props.len(), orig.props.len());
            prop_assert!(got.id >= 1);
            if got.parent != 0 {
                prop_assert!(seen.contains(&got.parent), "parent {} must precede child {}", got.parent, got.id);
            }
            prop_assert!(seen.insert(got.id));
        }
    }

    #[test]
    fn view_rejects_oversized_kind_beyond_max_arg_bytes(extra in 1usize..=512) {
        let cap: u32 = 128;
        let kind = "k".repeat(cap as usize + extra);
        let raw = vec![(1u32, 0u32, kind, HashMap::new())];
        let res = decode_view_nodes(raw, cap);
        let is_bad = matches!(res, Err(IpcError::BadReply { .. }));
        prop_assert!(is_bad);
    }
}

#[test]
fn decode_rejects_malformed_trees_and_oversized_payloads() {
    // 1. id == 0 is reserved for "no parent".
    let res_zero = decode_view_nodes(vec![(0, 0, "root".into(), HashMap::new())], 65_536);
    assert!(matches!(res_zero, Err(IpcError::BadReply { .. })));

    // 2. Duplicate node id.
    let res_dup = decode_view_nodes(
        vec![
            (1, 0, "box".into(), HashMap::new()),
            (1, 0, "label".into(), HashMap::new()),
        ],
        65_536,
    );
    assert!(matches!(res_dup, Err(IpcError::BadReply { .. })));

    // 3. Child before parent (forward reference).
    let res_order = decode_view_nodes(
        vec![
            (2, 1, "label".into(), HashMap::new()),
            (1, 0, "box".into(), HashMap::new()),
        ],
        65_536,
    );
    assert!(matches!(res_order, Err(IpcError::BadReply { .. })));

    // 4. Dangling parent id.
    let res_dangling = decode_view_nodes(vec![(1, 99, "label".into(), HashMap::new())], 65_536);
    assert!(matches!(res_dangling, Err(IpcError::BadReply { .. })));

    // 5. Self-parent cycle.
    let res_self = decode_view_nodes(vec![(1, 1, "box".into(), HashMap::new())], 65_536);
    assert!(matches!(res_self, Err(IpcError::BadReply { .. })));

    // 6. Empty kind.
    let res_empty_kind = decode_view_nodes(vec![(1, 0, String::new(), HashMap::new())], 65_536);
    assert!(matches!(res_empty_kind, Err(IpcError::BadReply { .. })));

    // 7. Oversized prop value exceeding max_arg_bytes.
    let mut big_props = HashMap::new();
    big_props.insert("text".to_owned(), variant_str(&"x".repeat(2048)));
    let res_big_prop = decode_view_nodes(vec![(1, 0, "label".into(), big_props)], 1024);
    assert!(matches!(res_big_prop, Err(IpcError::BadReply { .. })));

    // 8. Cumulative array size exceeding max_arg_bytes even when each node is small.
    let many: Vec<_> = (1u32..=200)
        .map(|id| {
            let mut p = HashMap::new();
            p.insert("k".to_owned(), variant_str("0123456789abcdef"));
            (id, 0u32, "item".to_owned(), p)
        })
        .collect();
    let res_cum = decode_view_nodes(many, 1024);
    assert!(matches!(res_cum, Err(IpcError::BadReply { .. })));

    // 9. Single node with many small props whose cumulative size exceeds max_arg_bytes.
    let mut many_props = HashMap::new();
    for i in 0..30u32 {
        many_props.insert(
            format!("prop_{i:02}"),
            variant_str("0123456789abcdef0123456789abcdef"),
        );
    }
    let res_cum_props = decode_view_nodes(vec![(1, 0, "card".to_owned(), many_props)], 1024);
    assert!(matches!(res_cum_props, Err(IpcError::BadReply { .. })));
}

#[test]
fn view_cache_preserves_last_good_tree_on_malformed_or_oversized_reply() {
    let mut cache = ViewCache::new();
    assert!(cache.last_good().is_none());
    assert_eq!(cache.seq(), 0);

    let mut root_props = HashMap::new();
    root_props.insert("title".to_owned(), variant_str("Dashboard"));
    let mut child_props = HashMap::new();
    child_props.insert("count".to_owned(), variant_u32(7));

    let good_raw = vec![
        (1, 0, "column".to_owned(), root_props),
        (2, 1, "counter".to_owned(), child_props),
    ];
    let tree = cache.apply(10, good_raw, 4096).expect("apply valid tree");
    assert_eq!(tree.seq, 10);
    assert_eq!(tree.nodes.len(), 2);

    // Unchanged view reply (same seq, empty nodes) keeps last good tree.
    let same = cache.apply(10, Vec::new(), 4096).expect("unchanged view");
    assert_eq!(same.seq, 10);
    assert_eq!(same.nodes.len(), 2);

    // Malformed reply (child before parent) fails and preserves seq 10.
    let bad = vec![
        (2, 1, "bad".to_owned(), HashMap::new()),
        (1, 0, "root".to_owned(), HashMap::new()),
    ];
    let err = cache.apply(11, bad, 4096);
    assert!(matches!(err, Err(IpcError::BadReply { .. })));
    let kept = cache.last_good().expect("last good preserved");
    assert_eq!(kept.seq, 10);
    assert_eq!(kept.nodes.len(), 2);

    // Oversized reply fails and preserves seq 10.
    let oversized = vec![(1, 0, "x".repeat(5000), HashMap::new())];
    let err2 = cache.apply(12, oversized, 4096);
    assert!(matches!(err2, Err(IpcError::BadReply { .. })));
    assert_eq!(cache.seq(), 10);
    assert_eq!(cache.last_good().expect("still preserved").nodes.len(), 2);
}
