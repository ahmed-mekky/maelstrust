use maelstrust::{Message, MessageBody, Node};
use serde::{Deserialize, Serialize};
use std::{
    collections::{HashMap, HashSet},
    io::StdoutLock,
};

#[derive(Serialize, Deserialize, Debug, Clone)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum BroadcastPayload {
    Broadcast {
        message: usize,
    },
    BroadcastOk {},
    Read {},
    ReadOk {
        messages: HashSet<usize>,
    },
    Topology {
        topology: HashMap<String, Vec<String>>,
    },
    TopologyOk {},
    Propagate {
        message: usize,
    },
}

#[derive(Default)]
pub struct BroadcastNode {
    id: String,
    messages: HashSet<usize>,
    topology: Vec<String>,
}

impl Node<BroadcastPayload> for BroadcastNode {
    fn init(id: String) -> anyhow::Result<Self>
    where
        Self: Sized,
    {
        Ok(Self {
            id,
            messages: HashSet::new(),
            topology: Vec::new(),
        })
    }
    fn process(
        &mut self,
        msg: Message<BroadcastPayload>,
        output: &mut StdoutLock,
    ) -> anyhow::Result<()> {
        match msg.body.payload {
            BroadcastPayload::Broadcast { message } => {
                self.messages.insert(message);
                Message {
                    src: self.id.clone(),
                    dest: msg.src.clone(),
                    body: MessageBody {
                        id: None,
                        in_reply_to: msg.body.id,
                        payload: BroadcastPayload::BroadcastOk {},
                    },
                }
                .send(output)?;
                for dest in self.topology.clone() {
                    if dest != msg.src {
                        Message {
                            src: self.id.clone(),
                            dest,
                            body: MessageBody {
                                id: None,
                                in_reply_to: None,
                                payload: BroadcastPayload::Propagate { message },
                            },
                        }
                        .send(output)?;
                    }
                }
            }
            BroadcastPayload::BroadcastOk {} => {}
            BroadcastPayload::Read {} => {
                Message {
                    src: self.id.clone(),
                    dest: msg.src,
                    body: MessageBody {
                        id: None,
                        in_reply_to: msg.body.id,
                        payload: BroadcastPayload::ReadOk {
                            messages: self.messages.clone(),
                        },
                    },
                }
                .send(output)?;
            }
            BroadcastPayload::ReadOk { .. } => {}
            BroadcastPayload::Topology { topology } => {
                self.topology = topology.get(&self.id).unwrap().clone();
                Message {
                    src: self.id.clone(),
                    dest: msg.src,
                    body: MessageBody {
                        id: None,
                        in_reply_to: msg.body.id,
                        payload: BroadcastPayload::TopologyOk {},
                    },
                }
                .send(output)?;
            }
            BroadcastPayload::TopologyOk {} => {}
            BroadcastPayload::Propagate { message } => {
                if self.messages.insert(message) {
                    for dest in self.topology.clone() {
                        if dest != msg.src {
                            Message {
                                src: self.id.clone(),
                                dest,
                                body: MessageBody {
                                    id: None,
                                    in_reply_to: None,
                                    payload: BroadcastPayload::Propagate { message },
                                },
                            }
                            .send(output)?;
                        }
                    }
                }
            }
        };
        Ok(())
    }
}
