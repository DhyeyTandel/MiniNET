import asyncio
from mininet_sim.scenarios.four_node_topology import run_convergence_scenario

def test_four_node_convergence():
    async def run():
        elapsed_time, routing_tables = await run_convergence_scenario()
        
        # Verify convergence completes within a reasonable bound (under 10.0 seconds)
        assert elapsed_time < 10.0, f"Convergence took too long: {elapsed_time:.2f}s"
        
        # Verify all nodes have routes to each of N1, N2, N3, N4
        all_nodes = {"N1", "N2", "N3", "N4"}
        for node_id in all_nodes:
            table = routing_tables[node_id]
            for dest in all_nodes:
                assert dest in table, f"Node {node_id} has no route to {dest}"
                cost, next_hop = table[dest]
                assert cost < float('inf'), f"Node {node_id}'s route to {dest} is unreachable"
                
                # Check correct routing distance
                # Since costs are 1.0 per hop:
                expected_cost = abs(int(node_id[1]) - int(dest[1]))
                assert cost == expected_cost, f"Node {node_id} to {dest} cost is {cost}, expected {expected_cost}"

    asyncio.run(run())
