import asyncio
import json
from mininet_sim.link.simulator import NetworkSimulator
from mininet_sim.link.packet import Packet
from mininet_sim.routing.node import RoutingNode

def test_routing_linear_convergence():
    async def run():
        sim = NetworkSimulator()
        
        # A - B - C
        # A-B (cost 1), B-C (cost 2)
        node_a = RoutingNode("A", sim, update_interval=0.01)
        node_b = RoutingNode("B", sim, update_interval=0.01)
        node_c = RoutingNode("C", sim, update_interval=0.01)
        
        sim.add_node("A", node_a)
        sim.add_node("B", node_b)
        sim.add_node("C", node_c)
        
        sim.add_link("A", "B", loss_rate=0.0, min_delay_ms=0.1, max_delay_ms=0.2)
        sim.add_link("B", "A", loss_rate=0.0, min_delay_ms=0.1, max_delay_ms=0.2)
        sim.add_link("B", "C", loss_rate=0.0, min_delay_ms=0.1, max_delay_ms=0.2)
        sim.add_link("C", "B", loss_rate=0.0, min_delay_ms=0.1, max_delay_ms=0.2)
        
        node_a.add_neighbor("B", 1.0)
        node_b.add_neighbor("A", 1.0)
        node_b.add_neighbor("C", 2.0)
        node_c.add_neighbor("B", 2.0)
        
        # Start the update tasks
        node_a.start()
        node_b.start()
        node_c.start()
        
        # Wait for convergence
        converged = False
        nodes = [node_a, node_b, node_c]
        for _ in range(50):
            await asyncio.sleep(0.01)
            if all(n.has_converged(3) for n in nodes):
                converged = True
                break
                
        node_a.stop()
        node_b.stop()
        node_c.stop()
        
        assert converged, "Network did not converge in time"
        
        # A should learn route to C via B with cost 3.0
        assert "C" in node_a.routing_table
        cost, next_hop = node_a.routing_table["C"]
        assert cost == 3.0
        assert next_hop == "B"

    asyncio.run(run())

def test_routing_poison_reverse():
    async def run():
        sim = NetworkSimulator()
        
        # A - B - C
        # B reaches C via A (cost 2) because direct link B-C cost is 10
        # A reaches C directly with cost 1
        node_a = RoutingNode("A", sim, update_interval=0.01)
        node_b = RoutingNode("B", sim, update_interval=0.01)
        node_c = RoutingNode("C", sim, update_interval=0.01)
        
        sim.add_node("A", node_a)
        sim.add_node("B", node_b)
        sim.add_node("C", node_c)
        
        sim.add_link("A", "B", loss_rate=0.0, min_delay_ms=0.1, max_delay_ms=0.2)
        sim.add_link("B", "A", loss_rate=0.0, min_delay_ms=0.1, max_delay_ms=0.2)
        sim.add_link("B", "C", loss_rate=0.0, min_delay_ms=0.1, max_delay_ms=0.2)
        sim.add_link("C", "B", loss_rate=0.0, min_delay_ms=0.1, max_delay_ms=0.2)
        sim.add_link("A", "C", loss_rate=0.0, min_delay_ms=0.1, max_delay_ms=0.2)
        sim.add_link("C", "A", loss_rate=0.0, min_delay_ms=0.1, max_delay_ms=0.2)
        
        node_a.add_neighbor("B", 1.0)
        node_a.add_neighbor("C", 1.0)
        
        node_b.add_neighbor("A", 1.0)
        node_b.add_neighbor("C", 10.0)
        
        node_c.add_neighbor("A", 1.0)
        node_c.add_neighbor("B", 10.0)
        
        # Start update loops to let the routing tables converge
        node_a.start()
        node_b.start()
        node_c.start()
        
        for _ in range(50):
            await asyncio.sleep(0.01)
            if all(n.has_converged(3) for n in [node_a, node_b, node_c]):
                break
                
        node_a.stop()
        node_b.stop()
        node_c.stop()
        
        # Verify B's routing table has route to C via next_hop A
        cost, next_hop = node_b.routing_table["C"]
        assert next_hop == "A"
        assert cost == 2.0
        
        # Intercept outgoing advertisement from B to A
        sent_packets = []
        async def intercept_send(packet: Packet):
            if packet.src_id == "B" and packet.dst_id == "A":
                sent_packets.append(packet)
        sim.send_packet = intercept_send
        
        # Trigger broadcast directly
        node_b.broadcast_updates()
        await asyncio.sleep(0.01)
        
        assert len(sent_packets) == 1
        pkt = sent_packets[0]
        payload = json.loads(pkt.payload.decode('utf-8'))
        table = payload["table"]
        
        # Because B's next_hop for C is A, B must advertise C as infinity (poisoned) to A
        assert table["C"] == "infinity"

    asyncio.run(run())

def test_routing_link_failure():
    async def run():
        sim = NetworkSimulator()
        
        # A - B - C
        # Alternate route: A - C directly (cost 5)
        # Fail link A-B. A should switch to C directly.
        node_a = RoutingNode("A", sim, update_interval=0.01)
        node_b = RoutingNode("B", sim, update_interval=0.01)
        node_c = RoutingNode("C", sim, update_interval=0.01)
        
        sim.add_node("A", node_a)
        sim.add_node("B", node_b)
        sim.add_node("C", node_c)
        
        sim.add_link("A", "B", loss_rate=0.0, min_delay_ms=0.1, max_delay_ms=0.2)
        sim.add_link("B", "A", loss_rate=0.0, min_delay_ms=0.1, max_delay_ms=0.2)
        sim.add_link("B", "C", loss_rate=0.0, min_delay_ms=0.1, max_delay_ms=0.2)
        sim.add_link("C", "B", loss_rate=0.0, min_delay_ms=0.1, max_delay_ms=0.2)
        sim.add_link("A", "C", loss_rate=0.0, min_delay_ms=0.1, max_delay_ms=0.2)
        sim.add_link("C", "A", loss_rate=0.0, min_delay_ms=0.1, max_delay_ms=0.2)
        
        node_a.add_neighbor("B", 1.0)
        node_a.add_neighbor("C", 5.0)
        node_b.add_neighbor("A", 1.0)
        node_b.add_neighbor("C", 1.0)
        node_c.add_neighbor("B", 1.0)
        node_c.add_neighbor("A", 5.0)
        
        # Start update loops
        nodes = [node_a, node_b, node_c]
        for n in nodes:
            n.start()
            
        # Wait for initial convergence (A to C should be cost 2.0 via B)
        for _ in range(50):
            await asyncio.sleep(0.01)
            if all(n.has_converged(3) for n in nodes):
                break
                
        assert node_a.routing_table["C"] == (2.0, "B")
        
        # Now fail link A-B
        node_a.remove_neighbor("B")
        node_b.remove_neighbor("A")
        
        # Wait for reconvergence (A to C should become cost 5.0 via C)
        reconverged = False
        for _ in range(50):
            await asyncio.sleep(0.01)
            if all(n.has_converged(3) for n in nodes):
                reconverged = True
                break
                
        for n in nodes:
            n.stop()
            
        assert reconverged, "Network did not reconverge after link failure"
        assert node_a.routing_table["C"] == (5.0, "C")
        
        # Fail the remaining link A-C
        node_a.remove_neighbor("C")
        node_c.remove_neighbor("A")
        
        for n in nodes:
            n.start()
            
        # Wait for final convergence (C should be unreachable from A)
        reconverged = False
        for _ in range(50):
            await asyncio.sleep(0.01)
            if all(n.has_converged(3) for n in nodes):
                reconverged = True
                break
                
        for n in nodes:
            n.stop()
            
        assert reconverged, "Network did not reconverge after total disconnection"
        # Since C is unreachable, cost to C should be float('inf')
        assert node_a.routing_table["C"][0] == float('inf')

    asyncio.run(run())
