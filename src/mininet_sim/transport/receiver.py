import asyncio
import logging
from mininet_sim.link.packet import Packet, PacketFlags
from mininet_sim.link.simulator import NetworkSimulator
from mininet_sim.transport.sender import calc_checksum

logger = logging.getLogger("mininet_sim.transport")

class GBNReceiver:
    def __init__(
        self,
        node_id: str,
        src_id: str,
        simulator: NetworkSimulator,
        window_size: int = 8
    ):
        self.node_id = node_id
        self.src_id = src_id
        self.simulator = simulator
        self.window_size = window_size
        self.expected_seq = 0
        self.last_ack_seq = (2 * window_size) - 1
        self.received_chunks = []
        self.stream_completed = asyncio.Event()

    def on_receive(self, packet: Packet) -> None:
        # Verify checksum
        if packet.checksum != calc_checksum(packet.payload):
            logger.debug("GBNReceiver: Packet checksum mismatch, dropping")
            self.send_ack()
            return

        if packet.seq_num == self.expected_seq:
            logger.debug(f"GBNReceiver: Received expected seq={packet.seq_num}")
            self.received_chunks.append(packet.payload)
            self.last_ack_seq = self.expected_seq
            self.expected_seq = (self.expected_seq + 1) % (2 * self.window_size)
            
            self.send_ack()

            if packet.flags & PacketFlags.FIN:
                logger.debug("GBNReceiver: Received FIN, completing stream")
                self.stream_completed.set()
        else:
            logger.debug(
                f"GBNReceiver: Out of order packet seq={packet.seq_num}, "
                f"expected={self.expected_seq}. Dropping and sending ACK={self.last_ack_seq}"
            )
            self.send_ack()

    def send_ack(self) -> None:
        ack_pkt = Packet(
            src_id=self.node_id,
            dst_id=self.src_id,
            seq_num=0,
            ack_num=self.last_ack_seq,
            flags=PacketFlags.ACK,
            payload=b"",
            checksum=calc_checksum(b""),
            timestamp=asyncio.get_event_loop().time()
        )
        # Asynchronously schedule transmission to model virtual link
        asyncio.create_task(self.simulator.send_packet(ack_pkt))

    async def receive_stream(self) -> bytes:
        await self.stream_completed.wait()
        return b"".join(self.received_chunks)
