//! `Module1.View` flat-list codec, structural/size validation, and [`ViewCache`]
//! (CORE-007 Slice 4, failure row "Malformed view tree").

use std::collections::{HashMap, HashSet};

use ouro_runtime::error::Trace;
use zbus::OwnedVariant;
use zbus::wire::{NATIVE_ENDIAN, serialized};

use crate::IpcError;

/// Wire tuple for one node in `Module1.View` (`(uusa{sv})`).
pub type RawViewNode = (u32, u32, String, HashMap<String, OwnedVariant>);

/// Validated view-tree node decoded from `Module1.View`.
///
/// Node IDs are strictly positive (`id >= 1`); `parent == 0` marks a root node, and every
/// non-zero `parent` must appear earlier in the flat list (parents precede children).
///
/// ```
/// use std::collections::HashMap;
/// use ouro_ipc::module::{ViewNode, decode_view_nodes, encode_view_nodes};
///
/// let nodes = vec![ViewNode {
///     id: 1,
///     parent: 0,
///     kind: "column".to_owned(),
///     props: HashMap::new(),
/// }];
/// let raw = encode_view_nodes(&nodes).expect("encode");
/// let decoded = decode_view_nodes(raw, 4096).expect("decode");
/// assert_eq!(decoded.len(), 1);
/// assert_eq!(decoded[0].kind, "column");
/// ```
#[derive(Debug, Clone)]
pub struct ViewNode {
    /// Positive unique node identifier (`>= 1`).
    pub id: u32,
    /// Parent node identifier (`0` for root nodes; otherwise an earlier node's `id`).
    pub parent: u32,
    /// Non-empty widget/node kind tag.
    pub kind: String,
    /// Arbitrary typed properties attached to this node.
    pub props: HashMap<String, OwnedVariant>,
}

/// Validated view snapshot returned by `Module1.View`.
///
/// ```
/// use ouro_ipc::module::ViewTree;
///
/// let tree = ViewTree { seq: 1, nodes: Vec::new() };
/// assert_eq!(tree.seq, 1);
/// ```
#[derive(Debug, Clone)]
pub struct ViewTree {
    /// Monotonic sequence number reported by the module.
    pub seq: u64,
    /// Validated flat list of nodes in parent-before-child order.
    pub nodes: Vec<ViewNode>,
}

/// Measure the serialized byte size of an [`OwnedVariant`], failing closed on serialization error.
pub(crate) fn variant_wire_len(val: &OwnedVariant) -> Result<usize, IpcError> {
    let ctxt = serialized::Context::new(NATIVE_ENDIAN, 0);
    let data = zbus::wire::to_bytes(ctxt, val).map_err(|err| {
        tracing::debug!(target: "ouro_ipc", error = %err, "failed to measure variant wire length");
        IpcError::BadReply {
            what: "module",
            trace: Trace::capture(),
        }
    })?;
    Ok(data.len())
}

/// Validate a slice of [`ViewNode`]s and encode them into wire `a(uusa{sv})` tuples.
///
/// Rejects `id == 0`, duplicate IDs, empty `kind`, and any node whose non-zero `parent` has not
/// appeared earlier in `nodes`.
///
/// ```
/// use std::collections::HashMap;
/// use ouro_ipc::module::{ViewNode, encode_view_nodes};
///
/// let bad = vec![ViewNode {
///     id: 0,
///     parent: 0,
///     kind: "root".to_owned(),
///     props: HashMap::new(),
/// }];
/// assert!(encode_view_nodes(&bad).is_err());
/// ```
pub fn encode_view_nodes(nodes: &[ViewNode]) -> Result<Vec<RawViewNode>, IpcError> {
    let mut seen = HashSet::with_capacity(nodes.len());
    let mut out = Vec::with_capacity(nodes.len());

    for node in nodes {
        if node.id == 0 || node.kind.is_empty() || !seen.insert(node.id) {
            return Err(IpcError::InvalidTarget {
                what: "module",
                field: "view_node",
                trace: Trace::capture(),
            });
        }
        if node.parent != 0 && !seen.contains(&node.parent) {
            return Err(IpcError::InvalidTarget {
                what: "module",
                field: "view_parent",
                trace: Trace::capture(),
            });
        }
        out.push((node.id, node.parent, node.kind.clone(), node.props.clone()));
    }
    Ok(out)
}

/// Decode and validate a wire `Module1.View` node list against structural invariants and
/// `max_arg_bytes` (`ipc.max_arg_bytes`).
///
/// Enforces:
/// - `id >= 1` and unique across the list;
/// - `parent == 0` or `parent` appeared strictly earlier in the list (parents precede children);
/// - non-empty `kind` with `kind.len() <= max_arg_bytes`;
/// - every property key and serialized variant value `<= max_arg_bytes`;
/// - total encoded payload size across the `nodes` array `<= max_arg_bytes`.
///
/// ```
/// use std::collections::HashMap;
/// use ouro_ipc::module::decode_view_nodes;
///
/// let ok = decode_view_nodes(vec![(1, 0, "box".into(), HashMap::new())], 1024);
/// assert!(ok.is_ok());
/// let child_first = decode_view_nodes(
///     vec![(2, 1, "text".into(), HashMap::new()), (1, 0, "box".into(), HashMap::new())],
///     1024,
/// );
/// assert!(child_first.is_err());
/// ```
pub fn decode_view_nodes(
    raw: Vec<RawViewNode>,
    max_arg_bytes: u32,
) -> Result<Vec<ViewNode>, IpcError> {
    let span = ouro_runtime::perf_span!("ipc.module.view_decode");
    let _enter = span.enter();

    let cap = usize::try_from(max_arg_bytes).unwrap_or(65_536);
    if raw.len() > cap {
        return Err(IpcError::BadReply {
            what: "module",
            trace: Trace::capture(),
        });
    }

    let mut seen = HashSet::with_capacity(raw.len());
    let mut decoded = Vec::with_capacity(raw.len());
    let mut total_bytes: usize = 0;

    for (id, parent, kind, props) in raw {
        if id == 0 || kind.is_empty() || kind.len() > cap {
            return Err(IpcError::BadReply {
                what: "module",
                trace: Trace::capture(),
            });
        }
        if parent != 0 && !seen.contains(&parent) {
            return Err(IpcError::BadReply {
                what: "module",
                trace: Trace::capture(),
            });
        }
        if !seen.insert(id) {
            return Err(IpcError::BadReply {
                what: "module",
                trace: Trace::capture(),
            });
        }

        // Fixed header overhead (id + parent = 8 bytes) plus kind bytes.
        total_bytes = total_bytes.saturating_add(8).saturating_add(kind.len());
        if total_bytes > cap || props.len() > cap {
            return Err(IpcError::BadReply {
                what: "module",
                trace: Trace::capture(),
            });
        }

        for (k, v) in &props {
            if k.len() > cap {
                return Err(IpcError::BadReply {
                    what: "module",
                    trace: Trace::capture(),
                });
            }
            let vlen = variant_wire_len(v)?;
            if vlen > cap {
                return Err(IpcError::BadReply {
                    what: "module",
                    trace: Trace::capture(),
                });
            }
            total_bytes = total_bytes.saturating_add(k.len()).saturating_add(vlen);
            if total_bytes > cap {
                return Err(IpcError::BadReply {
                    what: "module",
                    trace: Trace::capture(),
                });
            }
        }

        decoded.push(ViewNode {
            id,
            parent,
            kind,
            props,
        });
    }

    Ok(decoded)
}

/// Host-side cache of the last validated [`ViewTree`] for a module.
///
/// Malformed or oversized `View` replies are rejected with a warning log while preserving the
/// previously accepted tree untouched.
///
/// ```
/// use std::collections::HashMap;
/// use ouro_ipc::module::ViewCache;
///
/// let mut cache = ViewCache::new();
/// cache.apply(1, vec![(1, 0, "root".into(), HashMap::new())], 1024).expect("valid");
/// assert!(cache.apply(2, vec![(0, 0, "bad".into(), HashMap::new())], 1024).is_err());
/// assert_eq!(cache.seq(), 1);
/// ```
#[derive(Debug, Default)]
pub struct ViewCache {
    last_good: Option<ViewTree>,
}

impl ViewCache {
    /// Create an empty [`ViewCache`].
    #[must_use]
    pub const fn new() -> Self {
        Self { last_good: None }
    }

    /// Return the last validated [`ViewTree`], if any.
    #[must_use]
    pub fn last_good(&self) -> Option<&ViewTree> {
        self.last_good.as_ref()
    }

    /// Sequence number of the last validated [`ViewTree`], or `0` if none has been accepted yet.
    #[must_use]
    pub fn seq(&self) -> u64 {
        self.last_good.as_ref().map_or(0, |t| t.seq)
    }

    /// Validate and apply a `View` reply `(seq, raw_nodes)`.
    ///
    /// If `raw_nodes` is empty and `seq` matches the currently cached sequence number, the cached
    /// tree is returned unchanged without re-decoding. On any validation failure the error is
    /// logged at `warn` level and [`Self::last_good`] is preserved untouched.
    pub fn apply(
        &mut self,
        seq: u64,
        raw_nodes: Vec<RawViewNode>,
        max_arg_bytes: u32,
    ) -> Result<&ViewTree, IpcError> {
        if raw_nodes.is_empty()
            && self
                .last_good
                .as_ref()
                .is_some_and(|existing| existing.seq == seq)
        {
            // Unchanged reply for `View(since)` where `seq == since`.
            return self.last_good.as_ref().ok_or_else(|| IpcError::BadReply {
                what: "module",
                trace: Trace::capture(),
            });
        }

        match decode_view_nodes(raw_nodes, max_arg_bytes) {
            Ok(nodes) => {
                self.last_good = Some(ViewTree { seq, nodes });
                self.last_good.as_ref().ok_or_else(|| IpcError::BadReply {
                    what: "module",
                    trace: Trace::capture(),
                })
            }
            Err(err) => {
                tracing::warn!(
                    target: "ouro_ipc",
                    seq,
                    error = %err,
                    "rejected malformed module View reply; preserving last good tree"
                );
                Err(err)
            }
        }
    }
}
