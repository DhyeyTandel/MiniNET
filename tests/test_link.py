import asyncio
from mininet_sim.link.packet import Packet, PacketFlags
from mininet_sim.link.simulator import NetworkSimulator

class MockNode:
    def __init__(self):
        self.received_packets = []

    def on_receive(self, packet: Packet):
        self.received_packets.append(packet)

def test_loss_rate_zero():
    async def run():
        sim = NetworkSimulator()
        node_a = MockNode()
        node_b = MockNode()
        sim.add_node("A", node_a)
        sim.add_node("B", node_b)
        
        # Link from A to B with 0 delay and 0 loss
        sim.add_link("A", "B", loss_rate=0.0, min_delay_ms=0.0, max_delay_ms=0.0)

        # Send 1000 packets
        for i in range(1000):
            p = Packet(
                src_id="A",
                dst_id="B",
                seq_num=i,
                ack_num=0,
                flags=PacketFlags.NONE,
                payload=b"test",
                checksum=0,
                timestamp=0.0
            )
            await sim.send_packet(p)

        # Allow asyncio tasks to execute
        await asyncio.sleep(0.05)
        assert len(node_b.received_packets) == 1000

    asyncio.run(run())

def test_loss_rate_one():
    async def run():
        sim = NetworkSimulator()
        node_a = MockNode()
        node_b = MockNode()
        sim.add_node("A", node_a)
        sim.add_node("B", node_b)
        
        # Link from A to B with 0 delay and 100% loss
        sim.add_link("A", "B", loss_rate=1.0, min_delay_ms=0.0, max_delay_ms=0.0)

        # Send 1000 packets
        for i in range(1000):
            p = Packet(
                src_id="A",
                dst_id="B",
                seq_num=i,
                ack_num=0,
                flags=PacketFlags.NONE,
                payload=b"test",
                checksum=0,
                timestamp=0.0
            )
            await sim.send_packet(p)

        # Allow asyncio tasks to execute
        await asyncio.sleep(0.05)
        assert len(node_b.received_packets) == 0

    asyncio.run(run())

def test_loss_rate_probabilistic():
    async def run():
        sim = NetworkSimulator()
        node_a = MockNode()
        node_b = MockNode()
        sim.add_node("A", node_a)
        sim.add_node("B", node_b)
        
        # Link from A to B with 0 delay and 20% loss (80% success)
        sim.add_link("A", "B", loss_rate=0.2, min_delay_ms=0.0, max_delay_ms=0.0)

        # Send 5000 packets
        for i in range(5000):
            p = Packet(
                src_id="A",
                dst_id="B",
                seq_num=i,
                ack_num=0,
                flags=PacketFlags.NONE,
                payload=b"test",
                checksum=0,
                timestamp=0.0
            )
            await sim.send_packet(p)

        # Allow asyncio tasks to execute
        await asyncio.sleep(0.1)
        
        received_count = len(node_b.received_packets)
        arrival_rate = received_count / 5000.0
        
        # We expect arrival rate to be around 80% (0.80)
        # Tolerance: 76% to 84% (0.76 to 0.84)
        assert 0.76 <= arrival_rate <= 0.84, f"Arrival rate {arrival_rate:.4f} not in expected range [0.76, 0.84]"

    asyncio.run(run())
