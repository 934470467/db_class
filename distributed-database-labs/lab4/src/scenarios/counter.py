#!/usr/bin/env python3
"""
计数器场景实现
基于CRDT的分布式计数器
"""

import threading
import time
import uuid
from typing import Dict, List, Set
from dataclasses import dataclass
from collections import defaultdict

@dataclass
class CounterConfig:
    """计数器配置"""
    consistency: str = 'strong'  # 'strong' 或 'eventual'
    initial_value: int = 0
    sync_interval_ms: float = 100.0  # 同步间隔

class StrongConsistencyCounter:
    """强一致性计数器（基于锁）"""
    
    def __init__(self, node_id: int, config: CounterConfig):
        self.node_id = node_id
        self.config = config
        self._value = config.initial_value
        self._lock = threading.Lock()
        self._operations = []  # 操作日志
        
    def increment(self, delta: int = 1) -> str:
        """增加计数值"""
        with self._lock:
            op_id = str(uuid.uuid4())
            self._value += delta
            self._operations.append({
                'id': op_id,
                'node': self.node_id,
                'delta': delta,
                'time': time.time()
            })
            return op_id
    
    def decrement(self, delta: int = 1) -> str:
        """减少计数值"""
        return self.increment(-delta)
    
    def read(self) -> int:
        """读取当前值"""
        with self._lock:
            return self._value
    
    def merge(self, other_operations: List[Dict]):
        """合并其他节点的操作（用于同步）"""
        with self._lock:
            # 找出未合并的操作
            existing_ids = {op['id'] for op in self._operations}
            new_operations = [
                op for op in other_operations 
                if op['id'] not in existing_ids
            ]
            
            # 应用新操作
            for op in new_operations:
                self._value += op['delta']
                self._operations.append(op)
    
    def get_operations(self) -> List[Dict]:
        """获取操作日志"""
        with self._lock:
            return self._operations.copy()
    
    def get_state(self) -> Dict:
        """获取状态"""
        with self._lock:
            return {
                'value': self._value,
                'operations': len(self._operations),
                'node_id': self.node_id,
                'consistency': 'strong'
            }

class CRDTCounter:
    """基于CRDT的最终一致性计数器"""
    
    def __init__(self, node_id: int, config: CounterConfig):
        self.node_id = node_id
        self.config = config
        
        # G-Counter: 每个节点维护自己的计数
        self._counters = defaultdict(int)  # node_id -> count
        self._counters[node_id] = config.initial_value
        
        # 操作日志（用于去重）
        self._seen_operations: Set[str] = set()
        self._operation_lock = threading.Lock()
        
        # 最后一次同步时间
        self._last_sync_time = 0
    
    def increment(self, delta: int = 1) -> str:
        """增加计数值"""
        op_id = str(uuid.uuid4())
        
        with self._operation_lock:
            self._counters[self.node_id] += delta
            self._seen_operations.add(op_id)
        
        return op_id
    
    def decrement(self, delta: int = 1) -> str:
        """减少计数值"""
        return self.increment(-delta)
    
    def read(self) -> int:
        """读取当前值（合并所有节点的计数）"""
        with self._operation_lock:
            return sum(self._counters.values())
    
    def merge(self, other_state: Dict):
        """合并其他节点的状态（CRDT merge操作）"""
        other_counters = other_state.get('counters', {})
        other_operations = other_state.get('seen_operations', set())
        
        with self._operation_lock:
            # 合并计数器（取最大值）
            for node_id, count in other_counters.items():
                self._counters[node_id] = max(
                    self._counters.get(node_id, 0),
                    count
                )
            
            # 合并操作ID集合
            self._seen_operations.update(other_operations)
    
    def get_state(self) -> Dict:
        """获取当前状态（用于同步）"""
        with self._operation_lock:
            return {
                'counters': dict(self._counters),
                'seen_operations': self._seen_operations.copy(),
                'node_id': self.node_id,
                'consistency': 'eventual'
            }
    
    def get_detailed_state(self) -> Dict:
        """获取详细状态"""
        with self._operation_lock:
            total = sum(self._counters.values())
            return {
                'total_value': total,
                'per_node': dict(self._counters),
                'operations_seen': len(self._seen_operations),
                'node_id': self.node_id
            }

class CounterSystem:
    """计数器系统（模拟分布式）"""
    
    def __init__(self, n_nodes: int = 3, config: CounterConfig = None):
        if config is None:
            config = CounterConfig()
        
        self.config = config
        self.n_nodes = n_nodes
        
        # 创建节点
        if config.consistency == 'strong':
            self.nodes = [
                StrongConsistencyCounter(i, config) 
                for i in range(n_nodes)
            ]
            self._is_strong = True
        else:
            self.nodes = [
                CRDTCounter(i, config) 
                for i in range(n_nodes)
            ]
            self._is_strong = False
        
        # 网络连接和分区
        self._connections = [[True] * n_nodes for _ in range(n_nodes)]
        for i in range(n_nodes):
            self._connections[i][i] = True
        
        # 同步线程
        self._stop_event = threading.Event()
        self._sync_threads = []
        
        # 启动同步线程
        for i in range(n_nodes):
            thread = threading.Thread(
                target=self._sync_loop,
                args=(i,),
                daemon=True
            )
            self._sync_threads.append(thread)
            thread.start()
    
    def _sync_loop(self, node_id: int):
        """同步循环"""
        sync_interval = self.config.sync_interval_ms / 1000.0
        
        while not self._stop_event.is_set():
            time.sleep(sync_interval)
            
            # 与所有连接的节点同步
            for other_id in range(self.n_nodes):
                if (other_id != node_id and 
                    self._connections[node_id][other_id]):
                    
                    if self._is_strong:
                        # 强一致性同步：交换操作日志
                        other_ops = self.nodes[other_id].get_operations()
                        self.nodes[node_id].merge(other_ops)
                    else:
                        # CRDT同步：交换完整状态
                        other_state = self.nodes[other_id].get_state()
                        self.nodes[node_id].merge(other_state)
    
    def increment(self, node_id: int, delta: int = 1) -> str:
        """在指定节点增加计数"""
        if node_id < 0 or node_id >= self.n_nodes:
            raise ValueError(f"无效节点ID: {node_id}")
        
        return self.nodes[node_id].increment(delta)
    
    def read(self, node_id: int) -> int:
        """从指定节点读取计数"""
        if node_id < 0 or node_id >= self.n_nodes:
            raise ValueError(f"无效节点ID: {node_id}")
        
        return self.nodes[node_id].read()
    
    def set_partition(self, from_node: int, to_node: int, connected: bool):
        """设置网络分区"""
        if (0 <= from_node < self.n_nodes and 
            0 <= to_node < self.n_nodes):
            self._connections[from_node][to_node] = connected
            self._connections[to_node][from_node] = connected
    
    def force_sync(self, node_id: int):
        """强制节点立即同步"""
        if 0 <= node_id < self.n_nodes:
            # 与所有连接的节点同步
            for other_id in range(self.n_nodes):
                if (other_id != node_id and 
                    self._connections[node_id][other_id]):
                    
                    if self._is_strong:
                        other_ops = self.nodes[other_id].get_operations()
                        self.nodes[node_id].merge(other_ops)
                    else:
                        other_state = self.nodes[other_id].get_state()
                        self.nodes[node_id].merge(other_state)
    
    def get_state(self, node_id: int = None) -> Dict:
        """获取系统状态"""
        if node_id is not None:
            if 0 <= node_id < self.n_nodes:
                if hasattr(self.nodes[node_id], 'get_detailed_state'):
                    return self.nodes[node_id].get_detailed_state()
                else:
                    return self.nodes[node_id].get_state()
            else:
                raise ValueError(f"无效节点ID: {node_id}")
        
        # 获取所有节点状态
        states = {}
        for i in range(self.n_nodes):
            if hasattr(self.nodes[i], 'get_detailed_state'):
                states[f'node_{i}'] = self.nodes[i].get_detailed_state()
            else:
                states[f'node_{i}'] = self.nodes[i].get_state()
        
        # 检查一致性（所有节点值是否相同）
        values = [self.read(i) for i in range(self.n_nodes)]
        consistent = all(v == values[0] for v in values)
        
        # 连接信息
        connections = []
        for i in range(self.n_nodes):
            for j in range(i + 1, self.n_nodes):
                if self._connections[i][j]:
                    connections.append(f"{i}-{j}")
        
        return {
            'nodes': states,
            'values': values,
            'consistent': consistent,
            'connections': connections,
            'consistency': 'strong' if self._is_strong else 'eventual',
            'n_nodes': self.n_nodes
        }
    
    def stop(self):
        """停止系统"""
        self._stop_event.set()
        for thread in self._sync_threads:
            thread.join(timeout=1.0)

# 测试代码
if __name__ == '__main__':
    print("测试计数器系统...")
    
    # 测试强一致性计数器
    print("\n1. 测试强一致性计数器:")
    config = CounterConfig(consistency='strong', sync_interval_ms=50)
    system = CounterSystem(n_nodes=3, config=config)
    
    # 在各个节点增加计数
    system.increment(0, 5)
    system.increment(1, 3)
    system.increment(2, 2)
    
    print("   初始操作:")
    for i in range(3):
        value = system.read(i)
        print(f"   节点{i}: {value}")
    
    # 等待同步
    print("   等待同步...")
    time.sleep(0.2)
    
    print("   同步后:")
    for i in range(3):
        value = system.read(i)
        print(f"   节点{i}: {value}")
    
    # 测试弱一致性计数器（CRDT）
    print("\n2. 测试最终一致性计数器（CRDT）:")
    config = CounterConfig(consistency='eventual', sync_interval_ms=100)
    system = CounterSystem(n_nodes=3, config=config)
    
    # 在各个节点增加计数
    system.increment(0, 10)
    system.increment(1, 20)
    system.increment(2, 30)
    
    print("   初始操作（可能有分区）:")
    for i in range(3):
        value = system.read(i)
        state = system.get_state(i)
        print(f"   节点{i}: {value}, 状态: {state['per_node']}")
    
    # 模拟分区：节点0与节点1断开
    print("   模拟网络分区：节点0与节点1断开")
    system.set_partition(0, 1, False)
    
    # 在分区后继续操作
    system.increment(0, 5)
    system.increment(1, 5)
    
    print("   分区后操作:")
    for i in range(3):
        value = system.read(i)
        state = system.get_state(i)
        print(f"   节点{i}: {value}")
    
    # 恢复网络
    print("   恢复网络...")
    system.set_partition(0, 1, True)
    time.sleep(0.3)
    
    print("   恢复后最终状态:")
    for i in range(3):
        value = system.read(i)
        state = system.get_state(i)
        print(f"   节点{i}: {value}, 状态: {state['per_node']}")
    
    system.stop()
    print("\n✅ 计数器系统测试完成")