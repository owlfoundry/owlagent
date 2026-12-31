//! The V1 block headers carry map-key ownership even for invisible operations.
//! Yrs exposes item IDs and the wire decoder, but not the parent/key of a decoded item.
use crate::http::{fail, require};
use anyhow::{Result, ensure};
use axum::http::StatusCode as Code;
use std::collections::{BTreeMap, HashSet};
use yrs::{
    Any, ClientID, ID, IdSet,
    block::{
        BLOCK_GC_REF_NUMBER, BLOCK_SKIP_REF_NUMBER, HAS_ORIGIN, HAS_PARENT_SUB, HAS_RIGHT_ORIGIN,
        ItemContent,
    },
    encoding::read::Read,
    updates::decoder::{Decoder, DecoderV1},
};

#[derive(Default)]
struct Blocks {
    items: BTreeMap<ID, Block>,
    ids: IdSet,
    deleted: IdSet,
}

struct Block {
    end: u32,
    mode: bool,
    origins: [Option<ID>; 2],
}

impl Blocks {
    fn decode(bytes: &[u8]) -> Result<Self> {
        let mut d = DecoderV1::from(bytes);
        let mut blocks = Self::default();
        let mut clients = HashSet::new();
        for _ in 0..d.read_var::<u32>()? {
            let count: u32 = d.read_var()?;
            let client = d.read_client()?;
            ensure!(clients.insert(client));
            let mut clock: u32 = d.read_var()?;
            for _ in 0..count {
                let id = ID::new(client, clock);
                let (len, mode, origins) = match d.read_info()? {
                    BLOCK_SKIP_REF_NUMBER => {
                        let len: u32 = d.read_var()?;
                        ensure!(len != 0);
                        clock = clock
                            .checked_add(len)
                            .ok_or_else(|| fail(Code::UNPROCESSABLE_ENTITY))?;
                        continue;
                    }
                    BLOCK_GC_REF_NUMBER => (d.read_len()?, false, [None; 2]),
                    info => item_header(&mut d, info)?,
                };
                ensure!(len != 0);
                clock = clock
                    .checked_add(len)
                    .ok_or_else(|| fail(Code::UNPROCESSABLE_ENTITY))?;
                blocks.ids.insert(id, len);
                blocks.items.insert(
                    id,
                    Block {
                        end: clock,
                        mode,
                        origins,
                    },
                );
            }
        }
        clients.clear();
        for _ in 0..d.read_var::<u32>()? {
            let client = ClientID::new(d.read_var()?);
            ensure!(clients.insert(client));
            let mut end = 0;
            for _ in 0..d.read_var::<u32>()? {
                let clock = d.read_ds_clock()?;
                let len = d.read_ds_len()?;
                ensure!(clock >= end && len != 0);
                end = clock
                    .checked_add(len)
                    .ok_or_else(|| fail(Code::UNPROCESSABLE_ENTITY))?;
                blocks.deleted.insert(ID::new(client, clock), len);
            }
        }
        ensure!(d.read_to_end()?.is_empty());
        Ok(blocks)
    }

    fn containing(&self, id: ID) -> Option<(ID, &Block)> {
        self.items
            .range(..=id)
            .next_back()
            .and_then(|(start, block)| {
                (start.client == id.client && id.clock < block.end).then_some((*start, block))
            })
    }
}

fn item_header(d: &mut DecoderV1<'_>, info: u8) -> Result<(u32, bool, [Option<ID>; 2])> {
    let left = (info & HAS_ORIGIN != 0)
        .then(|| d.read_left_id())
        .transpose()?;
    let right = (info & HAS_RIGHT_ORIGIN != 0)
        .then(|| d.read_right_id())
        .transpose()?;
    let at_mode = if left.is_none() && right.is_none() {
        let root = if d.read_parent_info()? {
            d.read_string()? == "options"
        } else {
            d.read_left_id()?;
            false
        };
        let mode = info & HAS_PARENT_SUB != 0 && d.read_string()? == "mode";
        root && mode
    } else {
        true // Key is inherited from its origins.
    };
    let content = ItemContent::decode(d, info)?;
    let valid = match &content {
        ItemContent::Any(values) => {
            matches!(values.as_slice(), [Any::String(v)] if matches!(v.as_ref(), "normal" | "goal" | "worktree"))
        }
        ItemContent::Deleted(_) => true,
        _ => false,
    };
    Ok((content.len_utf16(), at_mode && valid, [left, right]))
}

pub(super) fn authorize(existing: &[u8], incoming: &[u8]) -> Result<()> {
    let decode = |bytes| Blocks::decode(bytes).map_err(|_| fail(Code::UNPROCESSABLE_ENTITY));
    let old = decode(existing)?;
    let incoming = decode(incoming)?;
    let mut affected = incoming.ids.diff(&old.ids);
    affected.merge_with(incoming.deleted.diff(&old.deleted));
    // A partial replay may straddle the committed clock. Keep the two block
    // identities distinct, and resolve already committed IDs from the old copy.
    let lookup = |id| {
        old.containing(id)
            .map(|(start, block)| ((true, start), block))
            .or_else(|| {
                incoming
                    .containing(id)
                    .map(|(start, block)| ((false, start), block))
            })
    };
    let mut pending = Vec::new();
    for (client, ranges) in affected.iter() {
        for range in ranges.iter() {
            let mut clock = range.start;
            while clock < range.end {
                let (start, block) =
                    lookup(ID::new(*client, clock)).ok_or_else(|| fail(Code::CONFLICT))?;
                pending.push((start, block));
                clock = block.end;
            }
        }
    }
    // Iterative depth-first traversal keeps long legitimate edit chains off the call stack.
    // Resolve both neighbors; the staged integration must still reject missing dependencies.
    let mut proven = HashSet::new();
    let mut visiting = HashSet::new();
    let mut stack = Vec::new();
    for (id, block) in pending {
        stack.push((id, block, false));
        while let Some((id, block, exit)) = stack.pop() {
            if exit {
                visiting.remove(&id);
                proven.insert(id);
            } else if !proven.contains(&id) {
                require(block.mode && visiting.insert(id), Code::FORBIDDEN)?;
                stack.push((id, block, true));
                for origin in block.origins.into_iter().flatten() {
                    let (start, parent) = lookup(origin).ok_or_else(|| fail(Code::CONFLICT))?;
                    stack.push((start, parent, false));
                }
            }
        }
    }
    Ok(())
}
