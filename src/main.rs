use maelstrust::main_loop;

use crate::id::GenerateIdNode;

mod echo;
mod id;

fn main() -> anyhow::Result<()> {
    main_loop::<GenerateIdNode, _>()
}
