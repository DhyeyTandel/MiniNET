import asyncio
import json
from mininet_sim.link.packet import Packet, PacketFlags
from mininet_sim.link.simulator import NetworkSimulator
from mininet_sim.routing.sim_node import SimNode

def test_sim_node_basics():
    async def run():
        sim = NetworkSimulator()
        node = SimNode("A", sim, update_interval=0.1)
        sim.add_node("A", node)
        
        # Test add/remove neighbor
        node.add_neighbor("B", 1.0)
        assert node.routing_node.neighbors["B"] == 1.0
        
        node.remove_neighbor("B")
        assert node.routing_node.neighbors["B"] == float('inf')
        
        # Test start and stop
        node.start()
        assert node.routing_node.update_task is not None
        node.stop()
        assert node.routing_node.update_task is None

    asyncio.run(run())

def test_sim_node_routing_update_delivery():
    async def run():
        sim = NetworkSimulator()
        node = SimNode("A", sim, update_interval=0.1)
        sim.add_node("A", node)
        
        # Construct a routing update packet
        payload_data = {
            "type": "routing_update",
            "table": {"B": 1.5}
        }
        pkt = Packet(
            src_id="B",
            dst_id="A",
            seq_num=0,
            ack_num=0,
            flags=PacketFlags.NONE,
            payload=json.dumps(payload_data).encode('utf-8'),
            checksum=sum(json.dumps(payload_data).encode('utf-8')) % 65535,
            timestamp=0.0
        )
        
        node.on_receive(pkt)
        assert node.routing_node.neighbor_tables["B"]["B"] == 1.5

    asyncio.run(run())

def test_sim_node_transport_forwarding():
    async def run():
        sim = NetworkSimulator()
        node_a = SimNode("A", sim, update_interval=0.1)
        node_b = SimNode("B", sim, update_interval=0.1)
        sim.add_node("A", node_a)
        sim.add_node("B", node_b)
        
        # A needs route to B to forward
        node_a.add_neighbor("B", 1.0)
        # Create link
        sim.add_link("A", "B", loss_rate=0.0, min_delay_ms=0.0, max_delay_ms=0.0)
        
        # Construct a packet destined for B received at A (A forwards it to B)
        pkt = Packet(
            src_id="X",
            dst_id="B",
            seq_num=5,
            ack_num=0,
            flags=PacketFlags.NONE,
            payload=b"routed_data",
            checksum=sum(b"routed_data") % 65535,
            timestamp=0.0
        )
        
        # Intercept deliveries at B
        received_packets = []
        node_b.on_receive = lambda p: received_packets.append(p)
        
        node_a.on_receive(pkt)
        await asyncio.sleep(0.01) # let the forwarded task run
        
        assert len(received_packets) == 1
        assert received_packets[0].payload == b"routed_data"

    asyncio.run(run())

def test_sim_node_transport_delivery():
    async def run():
        sim = NetworkSimulator()
        node = SimNode("A", sim, update_interval=0.1)
        sim.add_node("A", node)
        
        # Test 1: Receive data packet (not ACK) destined for self. Should create and deliver to GBNReceiver
        data_pkt = Packet(
            src_id="B",
            dst_id="A",
            seq_num=0,
            ack_num=0,
            flags=PacketFlags.NONE,
            payload=b"hello",
            checksum=sum(b"hello") % 65535,
            timestamp=0.0
        )
        
        node.on_receive(data_pkt)
        assert "B" in node.receivers
        assert len(node.receivers["B"].received_chunks) == 1
        assert node.receivers["B"].received_chunks[0] == b"hello"
        
        # Test 2: Receive ACK packet destined for self. Should deliver to GBNSender
        class MockSender:
            def __init__(self):
                self.received = []
            def on_receive(self, packet):
                self.received.append(packet)
                
        mock_sender = MockSender()
        node.senders["B"] = mock_sender
        
        ack_pkt = Packet(
            src_id="B",
            dst_id="A",
            seq_num=0,
            ack_num=1,
            flags=PacketFlags.ACK,
            payload=b"",
            checksum=sum(b"") % 65535,
            timestamp=0.0
        )
        
        node.on_receive(ack_pkt)
        assert len(mock_sender.received) == 1
        assert mock_sender.received[0].ack_num == 1

    asyncio.run(run())

