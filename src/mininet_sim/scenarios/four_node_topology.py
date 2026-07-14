import asyncio
import copy
import time
from typing import Dict, Tuple
from rich.console import Console
from rich.table import Table
from mininet_sim.link.simulator import NetworkSimulator
from mininet_sim.routing.node import RoutingNode

async def run_convergence_scenario() -> Tuple[float, Dict[str, Dict[str, Tuple[float, str]]]]:
    """
    Wires up 4 RoutingNodes in a line topology:
    N1 - N2 - N3 - N4
    All link costs are 1.0.
    Measures and prints convergence time.
    """
    sim = NetworkSimulator()
    
    # Create nodes with update_interval = 2.0s
    nodes = {
        f"N{i}": RoutingNode(f"N{i}", sim, update_interval=2.0)
        for i in range(1, 5)
    }
    
    for node in nodes.values():
        sim.add_node(node.node_id, node)
        
    # Wire line topology: N1 - N2 - N3 - N4
    # Bidirectional links with 0 loss and minimal delay
    for u, v in [("N1", "N2"), ("N2", "N3"), ("N3", "N4")]:
        sim.add_link(u, v, loss_rate=0.0, min_delay_ms=1.0, max_delay_ms=2.0)
        sim.add_link(v, u, loss_rate=0.0, min_delay_ms=1.0, max_delay_ms=2.0)
        nodes[u].add_neighbor(v, 1.0)
        nodes[v].add_neighbor(u, 1.0)
        
    start_time = time.time()
    
    # Start periodic broadcasts
    for node in nodes.values():
        node.start()
        
    last_table_state = None
    stable_since = None
    convergence_duration = 0.0
    
    # Poll for network-wide convergence (stable tables for 2 update intervals = 4.0s)
    try:
        while True:
            # Capture current tables state
            current_state = {
                node_id: copy.deepcopy(node.routing_table)
                for node_id, node in nodes.items()
            }
            
            if current_state == last_table_state:
                if stable_since is None:
                    stable_since = time.time()
                elif time.time() - stable_since >= 4.0:
                    convergence_duration = stable_since - start_time
                    break
            else:
                last_table_state = current_state
                stable_since = None
                
            await asyncio.sleep(0.1)
    finally:
        for node in nodes.values():
            node.stop()
            
    # Format and print the converged routing tables
    console = Console()
    console.print("\n[bold green]Scenario completed![/bold green]")
    console.print(f"Measured Convergence Time: [bold yellow]{convergence_duration:.2f} seconds[/bold yellow] (excluding verification buffer)")
    
    for node_id, node in nodes.items():
        table = Table(title=f"Routing Table for {node_id}")
        table.add_column("Destination", style="cyan")
        table.add_column("Cost", style="magenta")
        table.add_column("Next Hop", style="green")
        
        # Sort by destination ID
        for dest in sorted(node.routing_table.keys()):
            cost, next_hop = node.routing_table[dest]
            cost_str = "infinity" if cost == float('inf') else f"{cost:.1f}"
            table.add_row(dest, cost_str, str(next_hop))
            
        console.print(table)
        
    # Return the clean summary
    final_tables = {
        node_id: node.routing_table
        for node_id, node in nodes.items()
    }
    return convergence_duration, final_tables

if __name__ == "__main__":
    asyncio.run(run_convergence_scenario())
