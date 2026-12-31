use maelstrust::{Message, MessageBody, Node};
use serde::{Deserialize, Serialize};
use std::io::StdoutLock;

#[derive(Serialize, Deserialize, Debug, Clone)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum EchoPayload {
    Echo { echo: String },
    EchoOk { echo: String },
}

#[derive(Default)]
pub struct EchoNode {
    id: String,
    msg_id: usize,
}

impl Node<EchoPayload> for EchoNode {
    fn init(id: String, _output: std::sync::mpsc::Sender<String>) -> anyhow::Result<Self>
    where
        Self: Sized,
    {
        Ok(Self { id, msg_id: 0 })
    }
    fn process(
        &mut self,
        msg: Message<EchoPayload>,
        output: &mut StdoutLock,
    ) -> anyhow::Result<()> {
        match msg.body.payload {
            EchoPayload::Echo { echo } => {
                let msg = Message {
                    src: self.id.clone(),
                    dest: msg.src,
                    body: MessageBody {
                        id: Some(self.msg_id),
                        in_reply_to: msg.body.id,
                        payload: EchoPayload::EchoOk { echo },
                    },
                };
                msg.send(output)?;
                self.msg_id += 1;
            }
            EchoPayload::EchoOk { .. } => {}
        };
        Ok(())
    }
}
