from dataclasses import dataclass
from enum import IntFlag

class PacketFlags(IntFlag):
    NONE = 0
    SYN = 1
    ACK = 2
    FIN = 4
    DUP = 8

@dataclass
class Packet:
    src_id: str
    dst_id: str
    seq_num: int
    ack_num: int
    flags: PacketFlags
    payload: bytes
    checksum: int
    timestamp: float
