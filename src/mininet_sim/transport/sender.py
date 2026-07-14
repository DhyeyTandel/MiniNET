import asyncio
import logging
from mininet_sim.link.packet import Packet, PacketFlags
from mininet_sim.link.simulator import NetworkSimulator

logger = logging.getLogger("mininet_sim.transport")

def calc_checksum(data: bytes) -> int:
    return sum(data) % 65535

class GBNSender:
    def __init__(
        self,
        node_id: str,
        dst_id: str,
        simulator: NetworkSimulator,
        window_size: int = 8,
        timeout_ms: float = 500.0
    ):
        self.node_id = node_id
        self.dst_id = dst_id
        self.simulator = simulator
        self.window_size = window_size
        self.timeout_sec = timeout_ms / 1000.0
        
        self.base = 0
        self.next_seq = 0
        self.packets = []
        self.total = 0
        self.timer_start_time = None
        self.ack_event = asyncio.Event()

        # Phase 3: Fast retransmit & Backoff state
        self.last_ack_num = None
        self.dup_ack_count = 0
        self.backoff_factor = 1.0
        self.fast_retransmit_pending = False
        
        # CLI statistics
        self.timeout_retransmit_count = 0
        self.fast_retransmit_count = 0

    def start_timer(self):
        self.timer_start_time = asyncio.get_event_loop().time()

    def get_current_timeout(self) -> float:
        return self.timeout_sec * self.backoff_factor

    def get_remaining_timeout(self) -> float:
        if self.timer_start_time is None:
            return self.get_current_timeout()
        elapsed = asyncio.get_event_loop().time() - self.timer_start_time
        return max(0.0, self.get_current_timeout() - elapsed)

    def on_receive(self, packet: Packet) -> None:
        # Verify checksum
        if packet.checksum != calc_checksum(packet.payload):
            logger.debug("GBNSender: Corrupted ACK packet dropped")
            return

        if not (packet.flags & PacketFlags.ACK):
            return

        if packet.ack_num == self.last_ack_num:
            self.dup_ack_count += 1
            if self.dup_ack_count == 3:
                logger.debug(f"GBNSender: 3rd duplicate ACK={packet.ack_num} detected")
                self.fast_retransmit_pending = True
                self.ack_event.set()
        else:
            self.last_ack_num = packet.ack_num
            self.dup_ack_count = 0

        # Find if the ACKed sequence number matches any packet currently in flight
        # Active window range is [self.base, self.next_seq - 1]
        found_idx = -1
        for idx in range(self.base, self.next_seq):
            if idx % (2 * self.window_size) == packet.ack_num:
                found_idx = idx
                break

        if found_idx != -1:
            logger.debug(f"GBNSender: Received cumulative ACK={packet.ack_num} (abs={found_idx})")
            self.base = found_idx + 1
            self.backoff_factor = 1.0  # Reset backoff on window advancement
            self.dup_ack_count = 0     # Reset duplicate count
            if self.base == self.next_seq:
                self.timer_start_time = None  # All packets ACKed, stop timer
            else:
                self.start_timer()  # Restart timer for the new oldest unacked packet
            self.ack_event.set()
        else:
            logger.debug(f"GBNSender: Duplicate or out-of-window ACK={packet.ack_num}")

    async def send_data(self, data: bytes) -> None:
        # Chunk data into 1024-byte payloads
        chunk_size = 1024
        chunks = [data[i : i + chunk_size] for i in range(0, len(data), chunk_size)]
        
        self.packets = []
        for idx, chunk in enumerate(chunks):
            p = Packet(
                src_id=self.node_id,
                dst_id=self.dst_id,
                seq_num=idx % (2 * self.window_size),
                ack_num=0,
                flags=PacketFlags.NONE,
                payload=chunk,
                checksum=calc_checksum(chunk),
                timestamp=asyncio.get_event_loop().time()
            )
            self.packets.append(p)

        # Append FIN packet to signal completion
        fin_idx = len(chunks)
        fin_packet = Packet(
            src_id=self.node_id,
            dst_id=self.dst_id,
            seq_num=fin_idx % (2 * self.window_size),
            ack_num=0,
            flags=PacketFlags.FIN,
            payload=b"",
            checksum=calc_checksum(b""),
            timestamp=asyncio.get_event_loop().time()
        )
        self.packets.append(fin_packet)

        self.base = 0
        self.next_seq = 0
        self.total = len(self.packets)
        self.timer_start_time = None
        self.ack_event.clear()
        
        self.last_ack_num = None
        self.dup_ack_count = 0
        self.backoff_factor = 1.0
        self.fast_retransmit_pending = False
        self.timeout_retransmit_count = 0
        self.fast_retransmit_count = 0

        while self.base < self.total:
            # Send packets as long as the window is not full
            while self.next_seq - self.base < self.window_size and self.next_seq < self.total:
                pkt = self.packets[self.next_seq]
                logger.debug(f"GBNSender: Sending seq={pkt.seq_num} (abs={self.next_seq})")
                await self.simulator.send_packet(pkt)
                if self.base == self.next_seq:
                    self.start_timer()
                self.next_seq += 1

            if self.fast_retransmit_pending:
                self.fast_retransmit_pending = False
                logger.debug(f"GBNSender: fast_retransmit starting from abs={self.base}")
                self.fast_retransmit_count += 1
                self.start_timer()
                for idx in range(self.base, self.next_seq):
                    pkt = self.packets[idx]
                    logger.debug(f"GBNSender: Retransmitting seq={pkt.seq_num} (abs={idx}) via fast_retransmit")
                    await self.simulator.send_packet(pkt)

            # Wait for an ACK or a timeout
            try:
                timeout = self.get_remaining_timeout()
                await asyncio.wait_for(self.ack_event.wait(), timeout=timeout)
                self.ack_event.clear()
            except asyncio.TimeoutError:
                logger.debug(f"GBNSender: timeout_retransmit starting from abs={self.base}")
                # Exponential backoff
                self.backoff_factor = min(4.0, self.backoff_factor * 2.0)
                self.timeout_retransmit_count += 1
                self.start_timer()
                for idx in range(self.base, self.next_seq):
                    pkt = self.packets[idx]
                    logger.debug(f"GBNSender: Retransmitting seq={pkt.seq_num} (abs={idx}) via timeout_retransmit")
                    await self.simulator.send_packet(pkt)
