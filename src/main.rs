#![allow(clippy::pedantic)]
#![allow(clippy::style)]
#![allow(clippy::nursery)]

use std::{
	net::SocketAddr,
	sync::Arc,
};

use clap::{
	Parser,
	ValueEnum,
};

mod backup;
mod config;
mod coordinator;
mod failure;
mod message;
mod network;
mod node;
mod types;

use backup::Backup;
use coordinator::Coordinator;
use network::NetworkLayer;
use node::Node;

#[derive(ValueEnum, Clone)]
enum Role {
	Coordinator,
	Backup,
	Node,
}

#[derive(Parser)]
#[command(name = "mutex")]
#[command(about = "Distributed mutual exclusion system")]
struct Args {
	#[arg(long, help = "Role: coordinator, backup, or node")]
	role: Role,

	#[arg(long, help = "Node ID")]
	id: u32,

	#[arg(long, help = "Port to bind to")]
	port: u16,

	#[arg(long, help = "Coordinator address (required for nodes)")]
	coord: Option<String>,

	#[arg(long, help = "Backup address (required for coordinator and nodes)")]
	backup: Option<String>,

	#[arg(long, help = "Primary coordinator address (required for backup)")]
	primary: Option<String>,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
	env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info")).init();

	let args = Args::parse();

	let bind_addr: std::net::SocketAddr = format!("0.0.0.0:{}", args.port).parse()?;
	let network = Arc::new(NetworkLayer::new(bind_addr, 0.0).await?);

	match args.role {
		Role::Coordinator => {
			let backup_addr = args
				.backup
				.ok_or("Coordinator role requires --backup argument")?
				.parse::<SocketAddr>()?;
			let mut coordinator = Coordinator::new(args.id, 1, backup_addr, network);
			coordinator.run().await;
		}
		Role::Backup => {
			let primary_addr = args
				.primary
				.ok_or("Backup role requires --primary argument")?
				.parse::<SocketAddr>()?;
			let mut backup = Backup::new(args.id, 1, primary_addr, network);
			backup.run().await;
		}
		Role::Node => {
			let coord_addr = args
				.coord
				.ok_or("Node role requires --coord argument")?
				.parse::<SocketAddr>()?;
			let backup_addr_node = args
				.backup
				.ok_or("Node role requires --backup argument")?
				.parse::<SocketAddr>()?;
			let mut node = Node::new(args.id, bind_addr, coord_addr, backup_addr_node, network);
			node.run().await;
		}
	}

	Ok(())
}
