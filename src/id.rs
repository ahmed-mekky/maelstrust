use maelstrust::{Message, MessageBody, Node};
use serde::{Deserialize, Serialize};
use std::io::StdoutLock;

#[derive(Serialize, Deserialize, Debug, Clone)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum GenerateIdPayload {
    Generate {},
    GenerateOk { id: String },
}

#[derive(Default)]
pub struct GenerateIdNode {
    node: String,
    id: usize,
}

impl Node<GenerateIdPayload> for GenerateIdNode {
    fn init(node: String, _output: std::sync::mpsc::Sender<String>) -> anyhow::Result<Self>
    where
        Self: Sized,
    {
        Ok(Self { node, id: 0 })
    }
    fn process(
        &mut self,
        msg: Message<GenerateIdPayload>,
        output: &mut StdoutLock,
    ) -> anyhow::Result<()> {
        match msg.body.payload {
            GenerateIdPayload::Generate {} => {
                self.id += 1;
                let msg = Message {
                    src: self.node.clone(),
                    dest: msg.src,
                    body: MessageBody {
                        id: None,
                        in_reply_to: msg.body.id,
                        payload: GenerateIdPayload::GenerateOk {
                            id: format!("{}-{}", self.node, self.id),
                        },
                    },
                };
                msg.send(output)?;
            }
            GenerateIdPayload::GenerateOk { .. } => {}
        };
        Ok(())
    }
}
