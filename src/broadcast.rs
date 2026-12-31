use core::time;
use maelstrust::{Message, MessageBody, Node};
use serde::{Deserialize, Serialize};
use std::{
    collections::{HashMap, HashSet, VecDeque},
    io::StdoutLock,
    thread::sleep,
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
    Tick,
    Gossip {
        messages: HashSet<usize>,
    },
}

#[derive(Default)]
pub struct BroadcastNode {
    id: String,
    messages: HashSet<usize>,
    topology: VecDeque<String>,
}

impl Node<BroadcastPayload> for BroadcastNode {
    fn init(id: String, tx: std::sync::mpsc::Sender<String>) -> anyhow::Result<Self>
    where
        Self: Sized,
    {
        std::thread::spawn(move || {
            loop {
                sleep(time::Duration::from_millis(10));
                tx.send(
                    serde_json::to_string(&Message {
                        src: String::default(),
                        dest: String::default(),
                        body: MessageBody {
                            id: None,
                            in_reply_to: None,
                            payload: BroadcastPayload::Tick,
                        },
                    })
                    .unwrap(),
                )
                .unwrap();
            }
        });
        Ok(Self {
            id,
            messages: HashSet::new(),
            topology: VecDeque::new(),
        })
    }
    fn process(
        &mut self,
        msg: Message<BroadcastPayload>,
        output: &mut StdoutLock,
    ) -> anyhow::Result<()> {
        match msg.body.payload.clone() {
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
                self.topology = topology.get(&self.id).unwrap().clone().into();
                msg.prepare(
                    Some(self.id.clone()),
                    None,
                    None,
                    Some(BroadcastPayload::TopologyOk {}),
                )
                .send(output)?;
            }
            BroadcastPayload::TopologyOk {} => {}
            BroadcastPayload::Propagate { message } => {
                if self.messages.insert(message) {
                    for dest in self.topology.clone() {
                        if dest != msg.src {
                            msg.prepare(
                                Some(self.id.clone()),
                                Some(dest),
                                None,
                                Some(BroadcastPayload::Propagate { message }),
                            )
                            .send(output)?;
                        }
                    }
                }
            }
            BroadcastPayload::Tick => {
                if let Some(dest) = self.topology.pop_front() {
                    self.topology.push_back(dest.clone());
                    if dest != msg.src {
                        msg.prepare(
                            Some(self.id.clone()),
                            Some(dest),
                            None,
                            Some(BroadcastPayload::Gossip {
                                messages: self.messages.clone(),
                            }),
                        )
                        .send(output)?;
                    }
                }
            }
            BroadcastPayload::Gossip { messages } => {
                if messages != self.messages {
                    self.messages.extend(messages);
                    msg.prepare(
                        None,
                        None,
                        None,
                        Some(BroadcastPayload::Gossip {
                            messages: self.messages.clone(),
                        }),
                    )
                    .send(output)?;
                }
            }
        };
        Ok(())
    }
}
