import asyncio
import random
import logging
from typing import Callable, Optional
from mininet_sim.link.packet import Packet

logger = logging.getLogger("mininet_sim.link")

class VirtualLink:
    def __init__(
        self,
        loss_rate: float,
        min_delay_ms: float,
        max_delay_ms: float,
        corruption_rate: float = 0.0,
        on_receive_callback: Optional[Callable[[Packet], None]] = None
    ):
        self.loss_rate = loss_rate
        self.min_delay_ms = min_delay_ms
        self.max_delay_ms = max_delay_ms
        self.corruption_rate = corruption_rate
        self.on_receive_callback = on_receive_callback

    async def send(self, packet: Packet) -> None:
        # Check for packet loss
        if random.random() < self.loss_rate:
            logger.debug(
                f"Packet DROPPED: seq_num={packet.seq_num}, ack_num={packet.ack_num}, "
                f"from={packet.src_id} to={packet.dst_id}"
            )
            return

        # Check for corruption
        corrupted_packet = packet
        if random.random() < self.corruption_rate:
            logger.debug(
                f"Packet CORRUPTED: seq_num={packet.seq_num}, ack_num={packet.ack_num}, "
                f"from={packet.src_id} to={packet.dst_id}"
            )
            # Simple corruption: invert the checksum or modify the payload
            corrupted_payload = bytearray(packet.payload)
            if corrupted_payload:
                corrupted_payload[0] ^= 0xFF
            corrupted_packet = Packet(
                src_id=packet.src_id,
                dst_id=packet.dst_id,
                seq_num=packet.seq_num,
                ack_num=packet.ack_num,
                flags=packet.flags,
                payload=bytes(corrupted_payload),
                checksum=packet.checksum ^ 0xFFFF,  # corrupt checksum
                timestamp=packet.timestamp
            )

        # Calculate random uniform delay
        delay_ms = random.uniform(self.min_delay_ms, self.max_delay_ms)
        delay_seconds = delay_ms / 1000.0

        logger.debug(
            f"Packet SCHEDULED: seq_num={packet.seq_num}, delay={delay_ms:.2f}ms, "
            f"from={packet.src_id} to={packet.dst_id}"
        )

        async def deliver():
            await asyncio.sleep(delay_seconds)
            if self.on_receive_callback:
                try:
                    self.on_receive_callback(corrupted_packet)
                except Exception as e:
                    logger.exception(f"Error in receiver callback: {e}")

        asyncio.create_task(deliver())
