import asyncio
import os
from mininet_sim.link.simulator import NetworkSimulator
from mininet_sim.link.packet import Packet, PacketFlags
from mininet_sim.link.link import VirtualLink
from mininet_sim.transport.sender import GBNSender
from mininet_sim.transport.receiver import GBNReceiver

def test_gbn_zero_loss():
    async def run():
        sim = NetworkSimulator()
        sender = GBNSender("A", "B", sim, window_size=8, timeout_ms=100.0)
        receiver = GBNReceiver("B", "A", sim, window_size=8)
        
        sim.add_node("A", sender)
        sim.add_node("B", receiver)
        
        # 0% loss bidirectional link
        sim.add_link("A", "B", loss_rate=0.0, min_delay_ms=1.0, max_delay_ms=3.0)
        sim.add_link("B", "A", loss_rate=0.0, min_delay_ms=1.0, max_delay_ms=3.0)
        
        data = os.urandom(50 * 1024)  # 50KB
        
        recv_task = asyncio.create_task(receiver.receive_stream())
        await sender.send_data(data)
        
        # Wait up to 10 seconds
        received = await asyncio.wait_for(recv_task, timeout=10.0)
        assert received == data

    asyncio.run(run())

def test_gbn_twenty_percent_loss():
    async def run():
        sim = NetworkSimulator()
        # Window size 8, timeout 200ms
        sender = GBNSender("A", "B", sim, window_size=8, timeout_ms=200.0)
        receiver = GBNReceiver("B", "A", sim, window_size=8)
        
        sim.add_node("A", sender)
        sim.add_node("B", receiver)
        
        # 20% loss on data channel, 10% loss on ACK channel
        sim.add_link("A", "B", loss_rate=0.2, min_delay_ms=2.0, max_delay_ms=5.0)
        sim.add_link("B", "A", loss_rate=0.1, min_delay_ms=2.0, max_delay_ms=5.0)
        
        data = os.urandom(50 * 1024)  # 50KB
        
        recv_task = asyncio.create_task(receiver.receive_stream())
        await sender.send_data(data)
        
        # Wait up to 30 seconds for GBN to complete over lossy link
        received = await asyncio.wait_for(recv_task, timeout=30.0)
        assert received == data

    asyncio.run(run())

def test_gbn_corruption_handling():
    async def run():
        sim = NetworkSimulator()
        sender = GBNSender("A", "B", sim, window_size=4, timeout_ms=100.0)
        receiver = GBNReceiver("B", "A", sim, window_size=4)
        
        sim.add_node("A", sender)
        sim.add_node("B", receiver)
        
        # Link A -> B has 10% corruption rate, 0% loss
        sim.add_link("A", "B", loss_rate=0.0, min_delay_ms=1.0, max_delay_ms=3.0, corruption_rate=0.1)
        sim.add_link("B", "A", loss_rate=0.0, min_delay_ms=1.0, max_delay_ms=3.0, corruption_rate=0.0)
        
        data = os.urandom(10 * 1024)  # 10KB
        
        recv_task = asyncio.create_task(receiver.receive_stream())
        await sender.send_data(data)
        
        received = await asyncio.wait_for(recv_task, timeout=10.0)
        assert received == data

    asyncio.run(run())


class DropOnceLink(VirtualLink):
    def __init__(self, drop_seq, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.drop_seq = drop_seq
        self.dropped = False

    async def send(self, packet: Packet):
        # Drop the specific data packet exactly once
        if packet.seq_num == self.drop_seq and not self.dropped and not (packet.flags & PacketFlags.ACK):
            self.dropped = True
            # Log the drop
            import logging
            logger = logging.getLogger("mininet_sim.link")
            logger.debug(f"DropOnceLink: Dropped packet seq={packet.seq_num} exactly once")
            return
        await super().send(packet)

def test_fast_retransmit(caplog):
    import logging
    caplog.set_level(logging.DEBUG, logger="mininet_sim.transport")
    
    async def run():
        sim = NetworkSimulator()
        sender = GBNSender("A", "B", sim, window_size=8, timeout_ms=1000.0) # long timeout so we don't trigger timeout_retransmit
        receiver = GBNReceiver("B", "A", sim, window_size=8)
        
        sim.add_node("A", sender)
        sim.add_node("B", receiver)
        
        # We manually build the simulator's link from A to B using DropOnceLink
        drop_link = DropOnceLink(drop_seq=2, loss_rate=0.0, min_delay_ms=1.0, max_delay_ms=2.0)
        # Wire it like simulator does
        def delivery_callback(packet: Packet):
            receiver_obj = sim.nodes.get("B")
            if receiver_obj and hasattr(receiver_obj, "on_receive"):
                receiver_obj.on_receive(packet)
        drop_link.on_receive_callback = delivery_callback
        sim.links[("A", "B")] = drop_link
        
        # Link from B to A is standard
        sim.add_link("B", "A", loss_rate=0.0, min_delay_ms=1.0, max_delay_ms=2.0)
        
        # Send enough packets to exceed window and generate dup ACKs (e.g., 10 packets)
        data = bytes(range(10)) * 100 # 1000 bytes, which will result in 1 data packet + 1 FIN packet?
        # Let's chunk data such that we have multiple packets. Let's make data 15KB so we have ~15 packets
        data = os.urandom(15 * 1024)
        
        recv_task = asyncio.create_task(receiver.receive_stream())
        await sender.send_data(data)
        
        received = await asyncio.wait_for(recv_task, timeout=15.0)
        assert received == data
        
        # Verify that "via fast_retransmit" is present in caplog
        fast_retransmit_logs = [record.message for record in caplog.records if "via fast_retransmit" in record.message]
        assert len(fast_retransmit_logs) > 0, "No fast retransmit occurred"

    asyncio.run(run())

def test_gbn_backoff_calculation():
    sim = NetworkSimulator()
    sender = GBNSender("A", "B", sim, window_size=8, timeout_ms=100.0)
    
    assert sender.get_current_timeout() == 0.1
    
    # 1st timeout retransmit (doubles to 2x)
    sender.backoff_factor = min(4.0, sender.backoff_factor * 2.0)
    assert sender.get_current_timeout() == 0.2
    
    # 2nd timeout retransmit (doubles to 4x)
    sender.backoff_factor = min(4.0, sender.backoff_factor * 2.0)
    assert sender.get_current_timeout() == 0.4
    
    # 3rd timeout retransmit (capped at 4x)
    sender.backoff_factor = min(4.0, sender.backoff_factor * 2.0)
    assert sender.get_current_timeout() == 0.4
    
    # 4th timeout retransmit (still capped at 4x)
    sender.backoff_factor = min(4.0, sender.backoff_factor * 2.0)
    assert sender.get_current_timeout() == 0.4
    
    # Simulate receiving an ACK that advances the window
    sender.base = 0
    sender.next_seq = 2
    # Create an ACK packet for seq 1
    p = Packet(
        src_id="B",
        dst_id="A",
        seq_num=0,
        ack_num=1,
        flags=PacketFlags.ACK,
        payload=b"",
        checksum=sum(b"") % 65535,
        timestamp=0.0
    )
    sender.on_receive(p)
    
    # Assert backoff is reset
    assert sender.backoff_factor == 1.0
    assert sender.get_current_timeout() == 0.1

