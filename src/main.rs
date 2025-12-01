use std::sync::Arc;

use clap::Parser;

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

#[derive(Parser)]
#[command(name = "mutex")]
#[command(about = "Distributed mutual exclusion system")]
struct Args {
	#[arg(long, help = "Role: coordinator, backup, or node")]
	role: String,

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

	let bind_addr = format!("0.0.0.0:{}", args.port);
	let network = Arc::new(NetworkLayer::new(&bind_addr).await?);

	match args.role.as_str() {
		"coordinator" => {
			let backup_addr = args
				.backup
				.ok_or("Coordinator role requires --backup argument")?;
			let coordinator = Coordinator::new(args.id, network, &backup_addr).await?;
			coordinator.run().await?;
		}
		"backup" => {
			let primary_addr = args
				.primary
				.ok_or("Backup role requires --primary argument")?;
			let backup = Backup::new(args.id, network, &primary_addr).await?;
			backup.run().await?;
		}
		"node" => {
			let coord_addr = args.coord.ok_or("Node role requires --coord argument")?;
			let backup_addr = args.backup.ok_or("Node role requires --backup argument")?;
			let node = Node::new(args.id, network, &coord_addr, &backup_addr).await?;
			node.run().await?;
		}
		_ => {
			return Err(
				format!(
					"Invalid role '{}'. Must be coordinator, backup, or node",
					args.role
				)
				.into(),
			);
		}
	}

	Ok(())
}
