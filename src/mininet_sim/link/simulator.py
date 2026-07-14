import logging
from typing import Dict, Tuple, Any
from mininet_sim.link.link import VirtualLink
from mininet_sim.link.packet import Packet

logger = logging.getLogger("mininet_sim.link")

class NetworkSimulator:
    def __init__(self):
        self.nodes: Dict[str, Any] = {}
        self.links: Dict[Tuple[str, str], VirtualLink] = {}

    def add_node(self, node_id: str, node_obj: Any) -> None:
        self.nodes[node_id] = node_obj

    def add_link(
        self,
        node_a: str,
        node_b: str,
        loss_rate: float,
        min_delay_ms: float,
        max_delay_ms: float,
        corruption_rate: float = 0.0
    ) -> None:
        """
        Adds a directed link from node_a to node_b.
        To make a bidirectional link, call this twice (once in each direction).
        """
        def delivery_callback(packet: Packet):
            receiver = self.nodes.get(node_b)
            if receiver and hasattr(receiver, "on_receive"):
                receiver.on_receive(packet)
            else:
                logger.warning(f"Node {node_b} not found or has no on_receive method")

        link = VirtualLink(
            loss_rate=loss_rate,
            min_delay_ms=min_delay_ms,
            max_delay_ms=max_delay_ms,
            corruption_rate=corruption_rate,
            on_receive_callback=delivery_callback
        )
        self.links[(node_a, node_b)] = link

    async def send_packet(self, packet: Packet) -> None:
        await self.send_packet_from(packet.src_id, packet)

    async def send_packet_from(self, current_node_id: str, packet: Packet) -> None:
        src = current_node_id
        dst = packet.dst_id
        
        # Determine next hop via source's routing table if available
        src_node = self.nodes.get(src)
        next_hop = None
        if src_node and hasattr(src_node, "routing_node"):
            route = src_node.routing_node.routing_table.get(dst)
            if route:
                cost, hop = route
                if hop and cost < float('inf'):
                    next_hop = hop
                    
        link_src = src
        link_dst = next_hop if next_hop else dst
        
        link = self.links.get((link_src, link_dst))
        if link:
            await link.send(packet)
        else:
            logger.warning(f"No link found from {link_src} to {link_dst}")
