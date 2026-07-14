import asyncio
import json
import logging
from typing import Dict
from mininet_sim.link.packet import Packet, PacketFlags
from mininet_sim.link.simulator import NetworkSimulator
from mininet_sim.routing.node import RoutingNode
from mininet_sim.transport.sender import GBNSender
from mininet_sim.transport.receiver import GBNReceiver

logger = logging.getLogger("mininet_sim.routing")

class SimNode:
    def __init__(self, node_id: str, simulator: NetworkSimulator, update_interval: float = 2.0):
        self.node_id = node_id
        self.simulator = simulator
        self.routing_node = RoutingNode(node_id, simulator, update_interval)
        self.senders: Dict[str, GBNSender] = {}
        self.receivers: Dict[str, GBNReceiver] = {}

    def add_neighbor(self, neighbor_id: str, cost: float) -> None:
        self.routing_node.add_neighbor(neighbor_id, cost)

    def remove_neighbor(self, neighbor_id: str) -> None:
        self.routing_node.remove_neighbor(neighbor_id)

    def start(self) -> None:
        self.routing_node.start()

    def stop(self) -> None:
        self.routing_node.stop()

    def on_receive(self, packet: Packet) -> None:
        # Check if routing update
        try:
            payload_data = json.loads(packet.payload.decode('utf-8'))
            is_routing = (payload_data.get("type") == "routing_update")
        except Exception:
            is_routing = False

        if is_routing:
            self.routing_node.on_receive(packet)
            return

        # Transport packet
        if packet.dst_id == self.node_id:
            # Deliver to GBN
            if packet.flags & PacketFlags.ACK:
                sender = self.senders.get(packet.src_id)
                if sender:
                    sender.on_receive(packet)
            else:
                receiver = self.receivers.get(packet.src_id)
                if not receiver:
                    receiver = GBNReceiver(self.node_id, packet.src_id, self.simulator)
                    self.receivers[packet.src_id] = receiver
                receiver.on_receive(packet)
        else:
            # Forward the packet
            logger.debug(f"SimNode {self.node_id}: Forwarding transport packet from {packet.src_id} to {packet.dst_id}")
            asyncio.create_task(self.simulator.send_packet_from(self.node_id, packet))
