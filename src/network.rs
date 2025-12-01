use tokio::net::UdpSocket;
use std::net::SocketAddr;
use rand::Rng;
use log::{debug, warn};

use crate::message::Message;

pub struct NetworkLayer {
    socket: UdpSocket,
    loss_rate: f64,
}

impl NetworkLayer {
    pub async fn new(bind_addr: SocketAddr, loss_rate: f64) -> Result<Self, Box<dyn std::error::Error>> {
        let socket = UdpSocket::bind(bind_addr).await?;
        
        Ok(Self {
            socket,
            loss_rate,
        })
    }
    
    pub async fn send_message(&self, msg: &Message, dest: SocketAddr) {
        if rand::thread_rng().gen::<f64>() < self.loss_rate {
            debug!("[NET] Dropped {:?} to {}", msg.payload, dest);
            return;
        }
        
        match bincode::serialize(msg) {
            Ok(bytes) => {
                if let Err(e) = self.socket.send_to(&bytes, dest).await {
                    warn!("[NET] Error: {}", e);
                }
            }
            Err(e) => {
                warn!("[NET] Error: {}", e);
            }
        }
    }
    
    pub async fn recv_message(&self) -> Option<(Message, SocketAddr)> {
        let mut buf = [0u8; 1024];
        
        match self.socket.recv_from(&mut buf).await {
            Ok((len, src)) => {
                match bincode::deserialize(&buf[..len]) {
                    Ok(msg) => Some((msg, src)),
                    Err(e) => {
                        warn!("[NET] Error: {}", e);
                        None
                    }
                }
            }
            Err(e) => {
                warn!("[NET] Error: {}", e);
                None
            }
        }
    }
}