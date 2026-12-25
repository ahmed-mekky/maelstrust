use std::io::{StdoutLock, Write};

use anyhow::Context;
use serde::{Deserialize, Serialize};

fn main() -> anyhow::Result<()> {
    let stdin = std::io::stdin().lock();

    let input = serde_json::Deserializer::from_reader(stdin).into_iter::<Message>();

    let mut stdout = std::io::stdout().lock();

    let mut node = Node::default();

    for msg in input {
        let msg = msg.context("deserialize input into message")?;
        node.process(msg, &mut stdout).context("node procces")?;
    }

    Ok(())
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct Message {
    src: String,
    dest: String,
    body: MessageBody,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct MessageBody {
    #[serde(rename = "msg_id")]
    #[serde(skip_serializing_if = "Option::is_none")]
    id: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    in_reply_to: Option<usize>,
    #[serde(flatten)]
    payload: MessagePayload,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum MessagePayload {
    Init {
        #[serde(rename = "node_id")]
        id: String,
        #[serde(rename = "node_ids")]
        ids: Vec<String>,
    },
    InitOk {},
    Echo {
        echo: String,
    },
    EchoOk {
        echo: String,
    },
}

#[derive(Default)]
pub struct Node {
    id: String,
    msg_id: usize,
}

impl Node {
    pub fn process(&mut self, msg: Message, output: &mut StdoutLock) -> anyhow::Result<()> {
        match msg.body.payload {
            MessagePayload::Echo { echo } => {
                let msg = Message {
                    src: self.id.clone(),
                    dest: msg.src,
                    body: MessageBody {
                        id: Some(self.msg_id),
                        in_reply_to: msg.body.id,
                        payload: MessagePayload::EchoOk { echo },
                    },
                };
                self.msg_id += 1;
                serde_json::to_writer(&mut *output, &msg).context("serialize echo response")?;
                output.write_all(b"\n").context("write trailing newline")?;
            }
            MessagePayload::Init { id, .. } => {
                self.id = id;
                let msg = Message {
                    src: self.id.clone(),
                    dest: msg.src,
                    body: MessageBody {
                        id: Some(self.msg_id),
                        in_reply_to: msg.body.id,
                        payload: MessagePayload::InitOk {},
                    },
                };
                self.msg_id += 1;
                serde_json::to_writer(&mut *output, &msg).context("serialize init response")?;
                output.write_all(b"\n").context("write trailing newline")?;
            }
            MessagePayload::InitOk { .. } => {}
            MessagePayload::EchoOk { .. } => {}
        };
        Ok(())
    }
}
