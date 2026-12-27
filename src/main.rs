use maelstrust::main_loop;

use crate::broadcast::BroadcastNode;

mod broadcast;
mod echo;
mod id;

fn main() -> anyhow::Result<()> {
    main_loop::<BroadcastNode, _>()
}
