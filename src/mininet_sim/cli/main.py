import asyncio
import click
import json
import logging
from typing import Optional
import socket
import sys
import time
from rich.console import Console
from rich.table import Table

from mininet_sim.link.simulator import NetworkSimulator
from mininet_sim.routing.sim_node import SimNode
from mininet_sim.transport.sender import GBNSender

CONTROL_PORT = 9999
logger = logging.getLogger("mininet_sim.cli")

def send_control_command(cmd_dict: dict) -> dict:
    """Helper to send a JSON command to the local control server."""
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.connect(("127.0.0.1", CONTROL_PORT))
        s.sendall(json.dumps(cmd_dict).encode('utf-8'))
        response_bytes = s.recv(16384)
        s.close()
        return json.loads(response_bytes.decode('utf-8'))
    except ConnectionRefusedError:
        click.secho("Error: Could not connect to the running topology. Is 'run-topology' running?", fg="red")
        sys.exit(1)
    except Exception as e:
        click.secho(f"Error: {e}", fg="red")
        sys.exit(1)

@click.group()
def main():
    """MiniNet Protocol Simulator Command Line Interface."""
    pass

# Helper to run the asyncio loop for click commands
def run_async(coro):
    return asyncio.run(coro)

async def handle_control_client(reader, writer, sim: NetworkSimulator):
    try:
        data = await reader.read(4096)
        if not data:
            return
        req = json.loads(data.decode('utf-8'))
        cmd = req.get("command")
        
        if cmd == "inject_loss":
            node_a = req["node_a"]
            node_b = req["node_b"]
            rate = float(req["rate"])
            
            link = sim.links.get((node_a, node_b))
            if link:
                link.loss_rate = rate
                reply = {"status": "ok", "message": f"Updated loss rate of {node_a}->{node_b} to {rate}"}
            else:
                reply = {"status": "error", "message": f"Link {node_a}->{node_b} not found"}
                
        elif cmd == "show_routes":
            tables = {}
            for node_id, node in sim.nodes.items():
                if hasattr(node, "routing_node"):
                    tables[node_id] = {
                        dest: [cost, next_hop]
                        for dest, (cost, next_hop) in node.routing_node.routing_table.items()
                    }
            reply = {"status": "ok", "tables": tables}
            
        elif cmd == "send":
            src = req["from"]
            dst = req["to"]
            send_data_bytes = req["data"].encode('utf-8')
            
            src_node = sim.nodes.get(src)
            dst_node = sim.nodes.get(dst)
            if src_node and dst_node and hasattr(src_node, "senders"):
                sender = GBNSender(src, dst, sim, window_size=8, timeout_ms=500.0)
                src_node.senders[dst] = sender
                
                start_time = asyncio.get_event_loop().time()
                await sender.send_data(send_data_bytes)
                duration = asyncio.get_event_loop().time() - start_time
                
                reply = {
                    "status": "ok",
                    "bytes_sent": len(send_data_bytes),
                    "timeout_retransmits": sender.timeout_retransmit_count,
                    "fast_retransmits": sender.fast_retransmit_count,
                    "duration": duration
                }
            else:
                reply = {"status": "error", "message": "Nodes not found or not supporting GBN"}
        else:
            reply = {"status": "error", "message": "Unknown command"}
            
        writer.write(json.dumps(reply).encode('utf-8'))
        await writer.drain()
    except Exception as e:
        reply = {"status": "error", "message": str(e)}
        try:
            writer.write(json.dumps(reply).encode('utf-8'))
            await writer.drain()
        except Exception:
            pass
    finally:
        writer.close()
        await writer.wait_closed()

async def start_control_server(sim: NetworkSimulator):
    server = await asyncio.start_server(lambda r, w: handle_control_client(r, w, sim), "127.0.0.1", CONTROL_PORT)
    return server

@main.command("run-topology")
@click.argument("topology_file", type=click.Path(exists=True))
def run_topology(topology_file):
    """Start the simulated network topology from a JSON file."""
    # Configure logging
    logging.basicConfig(
        level=logging.DEBUG,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
        stream=sys.stdout
    )
    
    with open(topology_file, "r") as f:
        data = json.load(f)
        
    nodes_list = data["nodes"]
    links_list = data["links"]
    update_interval = data.get("update_interval", 2.0)
    
    async def run():
        sim = NetworkSimulator()
        
        # Instantiate nodes
        nodes = {}
        for nid in nodes_list:
            nodes[nid] = SimNode(nid, sim, update_interval=update_interval)
            sim.add_node(nid, nodes[nid])
            
        # Wires links
        for link in links_list:
            src = link["src"]
            dst = link["dst"]
            loss = link.get("loss_rate", 0.0)
            min_delay = link.get("min_delay_ms", 1.0)
            max_delay = link.get("max_delay_ms", 2.0)
            cost = link.get("cost", 1.0)
            
            sim.add_link(src, dst, loss, min_delay, max_delay)
            nodes[src].add_neighbor(dst, cost)
            
        # Start nodes
        for node in nodes.values():
            node.start()
            
        # Start control server
        server = await start_control_server(sim)
        logger.info(f"Topology running. Control server listening on localhost:{CONTROL_PORT}. Press Ctrl+C to stop.")
        
        try:
            # Keep running
            while True:
                await asyncio.sleep(3600)
        except asyncio.CancelledError:
            pass
        finally:
            server.close()
            await server.wait_closed()
            for node in nodes.values():
                node.stop()
                
    try:
        asyncio.run(run())
    except KeyboardInterrupt:
        click.secho("\nStopping simulator. Goodbye!", fg="green")

@main.command("inject-loss")
@click.option("--link", nargs=2, required=True, help="Usage: --link <node_a> <node_b>")
@click.option("--rate", type=click.FloatRange(0.0, 1.0), required=True, help="Loss rate from 0.0 to 1.0")
def inject_loss(link, rate):
    """Dynamically update loss rate on a live link."""
    node_a, node_b = link
    cmd = {
        "command": "inject_loss",
        "node_a": node_a,
        "node_b": node_b,
        "rate": rate
    }
    res = send_control_command(cmd)
    if res.get("status") == "ok":
        click.secho(res["message"], fg="green")
    else:
        click.secho(f"Error: {res.get('message')}", fg="red")

def render_routing_tables(tables: dict, target_node: Optional[str] = None):
    console = Console()
    for node_id, table_data in sorted(tables.items()):
        if target_node and node_id != target_node:
            continue
        table = Table(title=f"Routing Table for {node_id}")
        table.add_column("Destination", style="cyan")
        table.add_column("Cost", style="magenta")
        table.add_column("Next Hop", style="green")
        
        for dest, (cost, next_hop) in sorted(table_data.items()):
            cost_str = "infinity" if cost == float('inf') else f"{cost:.1f}"
            table.add_row(dest, cost_str, str(next_hop))
            
        console.print(table)

@main.command("show-routes")
@click.option("--node", help="Filter by specific node ID")
@click.option("--watch", is_flag=True, help="Live refresh routing table every second")
def show_routes(node, watch):
    """Print the current routing table(s)."""
    cmd = {"command": "show_routes"}
    
    if not watch:
        res = send_control_command(cmd)
        if res.get("status") == "ok":
            render_routing_tables(res["tables"], node)
        else:
            click.secho(f"Error: {res.get('message')}", fg="red")
    else:
        try:
            while True:
                res = send_control_command(cmd)
                if res.get("status") == "ok":
                    click.clear()
                    click.echo("Watching routing tables (Press Ctrl+C to exit)...")
                    render_routing_tables(res["tables"], node)
                else:
                    click.secho(f"Error: {res.get('message')}", fg="red")
                time.sleep(1.0)
        except KeyboardInterrupt:
            pass

@main.command("send")
@click.option("--from", "src_id", required=True, help="Sender node ID")
@click.option("--to", "dst_id", required=True, help="Receiver node ID")
@click.option("--data", help="Plain text to send")
@click.option("--file", "file_path", type=click.Path(exists=True), help="File path to read data from")
def send(src_id, dst_id, data, file_path):
    """Trigger a GBN transfer between two nodes."""
    if not data and not file_path:
        click.secho("Error: Must specify either --data or --file", fg="red")
        sys.exit(1)
        
    if file_path:
        with open(file_path, "r") as f:
            data_content = f.read()
    else:
        data_content = data
        
    cmd = {
        "command": "send",
        "from": src_id,
        "to": dst_id,
        "data": data_content
    }
    
    click.echo(f"Initiating transfer of {len(data_content)} bytes from {src_id} to {dst_id}...")
    res = send_control_command(cmd)
    if res.get("status") == "ok":
        click.secho("\nTransfer completed successfully!", fg="green")
        click.echo(f"Bytes Sent:         {res['bytes_sent']} bytes")
        click.echo(f"Timeout Retransmits: {res['timeout_retransmits']}")
        click.echo(f"Fast Retransmits:    {res['fast_retransmits']}")
        click.echo(f"Transfer Time:       {res['duration']:.4f} seconds")
    else:
        click.secho(f"Error: {res.get('message')}", fg="red")

@main.command("demo")
def demo():
    """Spin up Phase 5 four-node topology, show convergence & run GBN transfer."""
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s"
    )
    
    async def run():
        sim = NetworkSimulator()
        nodes = {
            f"N{i}": SimNode(f"N{i}", sim, update_interval=2.0)
            for i in range(1, 5)
        }
        for node in nodes.values():
            sim.add_node(node.node_id, node)
            
        # Line topology: N1-N2-N3-N4 with 10% loss on physical links
        for u, v in [("N1", "N2"), ("N2", "N3"), ("N3", "N4")]:
            sim.add_link(u, v, loss_rate=0.10, min_delay_ms=2.0, max_delay_ms=5.0)
            sim.add_link(v, u, loss_rate=0.10, min_delay_ms=2.0, max_delay_ms=5.0)
            nodes[u].add_neighbor(v, 1.0)
            nodes[v].add_neighbor(u, 1.0)
            
        # Start routing convergence
        click.secho("1. Starting 4-node line topology with 10% loss rates on all links...", fg="cyan", bold=True)
        for node in nodes.values():
            node.start()
            
        # Track convergence live in background
        start_time = time.time()
        
        async def poll_convergence():
            last_tables = None
            stable_since = None
            while True:
                current_state = {}
                for nid, node in nodes.items():
                    current_state[nid] = {
                        d: tuple(v) for d, v in node.routing_node.routing_table.items()
                    }
                    
                if current_state == last_tables:
                    if stable_since is None:
                        stable_since = time.time()
                    elif time.time() - stable_since >= 4.0:
                        return stable_since - start_time
                else:
                    last_tables = current_state
                    stable_since = None
                await asyncio.sleep(0.1)

        # Wait for routing convergence
        click.echo("Awaiting routing table convergence...")
        conv_time = await poll_convergence()
        
        click.secho(f"\n[bold]Routing converged in {conv_time:.2f} seconds![/bold]", fg="green")
        
        # Display converged tables
        tables_dict = {}
        for nid, node in nodes.items():
            tables_dict[nid] = node.routing_node.routing_table
        render_routing_tables(tables_dict)
        
        # Initiate GBN Send from N1 to N4 (requires hop-by-hop forwarding through N2 and N3!)
        click.secho("\n2. Initiating GBN reliable file transfer from N1 to N4 (3-hop routed transfer)...", fg="cyan", bold=True)
        # Create sender/receiver
        sender = GBNSender("N1", "N4", sim, window_size=8, timeout_ms=500.0)
        nodes["N1"].senders["N4"] = sender
        
        data_to_send = "Hello World! This message has been sent reliably over a 3-hop virtual network with 10% packet loss on every hop, utilizing Bellman-Ford Distance Vector routing and sliding window Go-Back-N reliable transport protocol."
        
        gbn_start = time.time()
        await sender.send_data(data_to_send.encode('utf-8'))
        gbn_duration = time.time() - gbn_start
        
        # Verify receiver payload
        receiver = nodes["N4"].receivers.get("N1")
        if receiver:
            stream = await receiver.receive_stream()
            decoded_stream = stream.decode('utf-8')
            click.echo(f"Received Stream: '{decoded_stream}'")
            if decoded_stream == data_to_send:
                click.secho("\nSuccess: Stream verification passed (byte-for-byte identical)!", fg="green")
            else:
                click.secho("\nFailure: Stream verification failed!", fg="red")
        else:
            click.secho("\nFailure: GBNReceiver did not capture the stream!", fg="red")
            
        click.secho("\nTransfer Performance Stats:", fg="magenta")
        click.echo(f"Bytes Transmitted:   {len(data_to_send.encode('utf-8'))} bytes")
        click.echo(f"Timeout Retransmits: {sender.timeout_retransmit_count}")
        click.echo(f"Fast Retransmits:    {sender.fast_retransmit_count}")
        click.echo(f"Elapsed GBN Time:    {gbn_duration:.4f} seconds")
        
        # Stop nodes
        for node in nodes.values():
            node.stop()
            
    asyncio.run(run())

if __name__ == "__main__":
    main()
