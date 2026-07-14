import asyncio
import json
import logging
from typing import Dict, Tuple, Any, List, Optional
from mininet_sim.link.packet import Packet, PacketFlags
from mininet_sim.link.simulator import NetworkSimulator

logger = logging.getLogger("mininet_sim.routing")

def calc_checksum(data: bytes) -> int:
    return sum(data) % 65535

def serialize_cost(cost: float) -> Any:
    if cost == float('inf'):
        return "infinity"
    return cost

def deserialize_cost(cost: Any) -> float:
    if cost == "infinity":
        return float('inf')
    return float(cost)

class RoutingNode:
    def __init__(
        self,
        node_id: str,
        simulator: NetworkSimulator,
        update_interval: float = 2.0
    ):
        self.node_id = node_id
        self.simulator = simulator
        self.update_interval = update_interval
        
        self.neighbors: Dict[str, float] = {}
        # Neighbor routing tables: neighbor_id -> {dest_id -> cost}
        self.neighbor_tables: Dict[str, Dict[str, float]] = {}
        
        # Routing table: dest_id -> (cost, next_hop)
        self.routing_table: Dict[str, Tuple[float, str]] = {
            self.node_id: (0.0, self.node_id)
        }
        
        self.last_changed_time: float = asyncio.get_event_loop().time()
        self._changed_in_current_cycle: bool = False
        self.history_changed: List[bool] = []
        self.update_task: Optional[asyncio.Task] = None

    def add_neighbor(self, neighbor_id: str, cost: float) -> None:
        self.neighbors[neighbor_id] = cost
        # Initialize route to neighbor if it doesn't exist or is worse
        if neighbor_id not in self.routing_table or cost < self.routing_table[neighbor_id][0]:
            self.routing_table[neighbor_id] = (cost, neighbor_id)
            self.last_changed_time = asyncio.get_event_loop().time()
            self._changed_in_current_cycle = True
            logger.debug(f"RoutingNode {self.node_id}: Added neighbor {neighbor_id} with cost {cost}")

    def remove_neighbor(self, neighbor_id: str) -> None:
        """Helper to remove neighbor or simulate link failure."""
        if neighbor_id in self.neighbors:
            self.neighbors[neighbor_id] = float('inf')
            if neighbor_id in self.neighbor_tables:
                del self.neighbor_tables[neighbor_id]
            self.recalculate_routing_table()
            logger.debug(f"RoutingNode {self.node_id}: Removed neighbor/link to {neighbor_id}")

    def recalculate_routing_table(self) -> None:
        # Always start with a cost of 0 to ourselves
        new_table = {self.node_id: (0.0, self.node_id)}
        
        # Collect all destinations from neighbor announcements and from current table
        all_dests = set(self.routing_table.keys())
        for n_table in self.neighbor_tables.values():
            all_dests.update(n_table.keys())
        all_dests.discard(self.node_id)
        
        for dest in all_dests:
            min_cost = float('inf')
            best_next_hop = None
            
            for neighbor_id, link_cost in self.neighbors.items():
                if link_cost == float('inf'):
                    continue
                neighbor_table = self.neighbor_tables.get(neighbor_id, {})
                advertised_cost = neighbor_table.get(dest, float('inf'))
                
                cost_via_neighbor = advertised_cost + link_cost
                if cost_via_neighbor < min_cost:
                    min_cost = cost_via_neighbor
                    best_next_hop = neighbor_id
            
            if best_next_hop is not None and min_cost < float('inf'):
                new_table[dest] = (min_cost, best_next_hop)
            else:
                new_table[dest] = (float('inf'), None)

        # Detect changes in routing table
        changed = False
        if set(new_table.keys()) != set(self.routing_table.keys()):
            changed = True
        else:
            for dest, val in new_table.items():
                if self.routing_table[dest] != val:
                    changed = True
                    break
        
        if changed:
            self.routing_table = new_table
            self.last_changed_time = asyncio.get_event_loop().time()
            self._changed_in_current_cycle = True
            logger.debug(f"RoutingNode {self.node_id}: Routing table changed: {self.routing_table}")

    def on_receive(self, packet: Packet) -> None:
        try:
            payload_data = json.loads(packet.payload.decode('utf-8'))
        except Exception:
            # Ignore transport packets
            return
        
        if payload_data.get("type") != "routing_update":
            return
        
        serialized_table = payload_data.get("table", {})
        advertised_table = {dest: deserialize_cost(cost) for dest, cost in serialized_table.items()}
        
        neighbor_id = packet.src_id
        logger.debug(f"RoutingNode {self.node_id}: Received routing update from {neighbor_id}: {advertised_table}")
        
        self.neighbor_tables[neighbor_id] = advertised_table
        self.recalculate_routing_table()

    def broadcast_updates(self) -> None:
        for neighbor_id, link_cost in self.neighbors.items():
            if link_cost == float('inf'):
                continue
            
            adv_table = {}
            for dest, (cost, next_hop) in self.routing_table.items():
                # Poison reverse: B is next hop to dest -> B gets infinity
                if next_hop == neighbor_id and dest != self.node_id:
                    adv_table[dest] = float('inf')
                    logger.debug(
                        f"RoutingNode {self.node_id}: Advertising poisoned route for {dest} "
                        f"to neighbor {neighbor_id} (cost=infinity)"
                    )
                else:
                    adv_table[dest] = cost
                    
            serialized_table = {dest: serialize_cost(cost) for dest, cost in adv_table.items()}
            payload_data = {
                "type": "routing_update",
                "table": serialized_table
            }
            
            raw_payload = json.dumps(payload_data).encode('utf-8')
            packet = Packet(
                src_id=self.node_id,
                dst_id=neighbor_id,
                seq_num=0,
                ack_num=0,
                flags=PacketFlags.NONE,
                payload=raw_payload,
                checksum=calc_checksum(raw_payload),
                timestamp=asyncio.get_event_loop().time()
            )
            
            asyncio.create_task(self.simulator.send_packet(packet))

    async def run_update_loop(self) -> None:
        try:
            while True:
                # Record change status from the previous cycle
                self.history_changed.append(self._changed_in_current_cycle)
                self._changed_in_current_cycle = False
                
                self.broadcast_updates()
                await asyncio.sleep(self.update_interval)
        except asyncio.CancelledError:
            pass

    def start(self) -> None:
        if self.update_task is None:
            self.update_task = asyncio.create_task(self.run_update_loop())

    def stop(self) -> None:
        if self.update_task is not None:
            self.update_task.cancel()
            self.update_task = None

    def has_converged(self, n_cycles: int) -> bool:
        if self._changed_in_current_cycle:
            return False
        if len(self.history_changed) < n_cycles:
            return False
        return not any(self.history_changed[-n_cycles:])
