use crate::echo::EchoNode;
use maelstrust::main_loop;
mod echo;

fn main() -> anyhow::Result<()> {
    main_loop::<EchoNode, _>()
}
