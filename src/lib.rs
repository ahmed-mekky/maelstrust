use anyhow::{Context, bail};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::io::{BufRead, StdoutLock, Write};

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct Message<Payload> {
    pub src: String,
    pub dest: String,
    pub body: MessageBody<Payload>,
}

impl<Payload> Message<Payload> {
    pub fn prepare(
        &self,
        src: Option<String>,
        dest: Option<String>,
        msg_id: Option<usize>,
        payload: Option<Payload>,
    ) -> Self
    where
        Payload: Clone,
    {
        Self {
            src: src.unwrap_or(self.dest.clone()),
            dest: dest.unwrap_or(self.src.clone()),
            body: MessageBody {
                id: msg_id,
                in_reply_to: self.body.id,
                payload: payload.unwrap_or(self.body.payload.clone()),
            },
        }
    }
    pub fn send(&self, output: &mut impl Write) -> anyhow::Result<()>
    where
        Payload: Serialize,
    {
        serde_json::to_writer(&mut *output, &self).context("serialize a response")?;
        output.write_all(b"\n").context("write trailing newline")?;
        Ok(())
    }
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct MessageBody<Payload> {
    #[serde(rename = "msg_id")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub in_reply_to: Option<usize>,
    #[serde(flatten)]
    pub payload: Payload,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum InitPayload {
    Init {
        #[serde(rename = "node_id")]
        id: String,
        #[serde(rename = "node_ids")]
        ids: Vec<String>,
    },
    InitOk {},
}

pub trait Node<Payload> {
    fn init(id: String, tx: std::sync::mpsc::Sender<String>) -> anyhow::Result<Self>
    where
        Self: Sized;
    fn process(&mut self, msg: Message<Payload>, output: &mut StdoutLock) -> anyhow::Result<()>;
}

#[derive(Default)]
pub struct InitNode {
    id: String,
}

impl InitNode {
    fn process(
        &mut self,
        msg: Message<InitPayload>,
        output: &mut StdoutLock,
    ) -> anyhow::Result<()> {
        match msg.body.payload {
            InitPayload::Init { id, .. } => {
                self.id = id.clone();
                let msg = Message {
                    src: id,
                    dest: msg.src,
                    body: MessageBody {
                        id: None,
                        in_reply_to: msg.body.id,
                        payload: InitPayload::InitOk {},
                    },
                };
                msg.send(output)?;
            }
            InitPayload::InitOk { .. } => bail!("how did we get here"),
        };
        Ok(())
    }
}

pub fn main_loop<N, P>() -> anyhow::Result<()>
where
    P: DeserializeOwned,
    N: Node<P>,
{
    let (tx, rx) = std::sync::mpsc::channel::<String>();
    let init_tx = tx.clone();
    std::thread::spawn(move || {
        let stdin = std::io::stdin().lock().lines();
        for line in stdin {
            match line {
                Ok(line) => {
                    if tx.send(line).is_err() {
                        break;
                    }
                }
                Err(_) => {
                    break;
                }
            }
        }
    });

    let mut stdout = std::io::stdout().lock();

    let init_msg: Message<InitPayload> =
        serde_json::from_str(&rx.recv().expect("no init message received"))
            .context("init message could not be deserialized")?;
    let mut init_node = InitNode::default();

    init_node.process(init_msg, &mut stdout)?;

    let mut node: N = Node::init(init_node.id, init_tx)?;

    while let Ok(input) = rx.recv() {
        let msg: Message<P> = serde_json::from_str(&input)?;
        node.process(msg, &mut stdout)
            .context("Node step function failed")?;
    }

    Ok(())
}
