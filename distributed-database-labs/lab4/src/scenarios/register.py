#!/usr/bin/env python3
"""
寄存器场景实现
包含强一致性和弱一致性两种实现
"""

import threading
import time
import random
from typing import Optional, List
from dataclasses import dataclass

@dataclass
class RegisterConfig:
    """寄存器配置"""
    consistency: str = 'strong'  # 'strong' 或 'weak'
    initial_value: int = 0
    replication_delay_ms: tuple = (5, 25)  # 复制延迟范围（毫秒）

class LinearizableRegister:
    """线性化寄存器（强一致性）"""
    
    def __init__(self, config: RegisterConfig):
        self.config = config
        self._value = config.initial_value
        self._lock = threading.Lock()
        self._version = 0  # 版本号，用于跟踪写操作
    
    def write(self, value: int):
        """写入值"""
        with self._lock:
            self._value = value
            self._version += 1
            return self._version
    
    def read(self) -> int:
        """读取值"""
        with self._lock:
            return self._value
    
    def get_state(self) -> dict:
        """获取状态"""
        with self._lock:
            return {
                'value': self._value,
                'version': self._version,
                'consistency': 'linearizable'
            }

class EventualConsistencyRegister:
    """最终一致性寄存器（弱一致性）"""
    
    def __init__(self, config: RegisterConfig):
        self.config = config
        
        # 主副本和从副本
        self._primary_value = config.initial_value
        self._replica_value = config.initial_value
        
        # 锁
        self._primary_lock = threading.Lock()
        self._replica_lock = threading.Lock()
        
        # 复制队列和线程
        self._replication_queue = []
        self._stop_event = threading.Event()
        self._replication_thread = threading.Thread(
            target=self._replication_loop,
            daemon=True
        )
        self._replication_thread.start()
        
        # 读路由控制（用于故障注入）
        self._route_reads_to_replica = False
        
        # 版本跟踪
        self._primary_version = 0
        self._replica_version = 0
        
        # 最后写入时间
        self._last_write_time = 0
    
    def _replication_loop(self):
        """后台复制线程"""
        while not self._stop_event.is_set():
            time.sleep(0.01)  # 检查频率
            
            if not self._replication_queue:
                continue
            
            # 获取待复制的值
            with self._primary_lock:
                if not self._replication_queue:
                    continue
                value, version = self._replication_queue.pop(0)
            
            # 模拟网络延迟
            delay_ms = random.uniform(*self.config.replication_delay_ms)
            time.sleep(delay_ms / 1000.0)
            
            # 更新副本
            with self._replica_lock:
                self._replica_value = value
                self._replica_version = version
                # print(f"[Replication] Value {value} (v{version}) replicated to replica")
    
    def write(self, value: int):
        """写入值（主副本）"""
        with self._primary_lock:
            self._primary_value = value
            self._primary_version += 1
            self._last_write_time = time.time()
            
            # 添加到复制队列（异步复制）
            self._replication_queue.append((value, self._primary_version))
            
            return self._primary_version
    
    def read(self) -> int:
        """读取值"""
        if self._route_reads_to_replica:
            # 从副本读取（可能读到旧值）
            with self._replica_lock:
                # 检查副本是否太旧（超过500ms）
                if time.time() - self._last_write_time > 0.5:
                    # 强制从主副本同步
                    with self._primary_lock:
                        self._replica_value = self._primary_value
                        self._replica_version = self._primary_version
                
                return self._replica_value
        else:
            # 从主副本读取
            with self._primary_lock:
                return self._primary_value
    
    def get_state(self) -> dict:
        """获取状态"""
        with self._primary_lock:
            primary_state = {
                'value': self._primary_value,
                'version': self._primary_version
            }
        
        with self._replica_lock:
            replica_state = {
                'value': self._replica_value,
                'version': self._replica_version
            }
        
        return {
            'primary': primary_state,
            'replica': replica_state,
            'consistency': 'eventual',
            'replication_queue_size': len(self._replication_queue),
            'route_to_replica': self._route_reads_to_replica
        }
    
    def set_route_to_replica(self, route: bool):
        """设置读路由（用于故障注入）"""
        self._route_reads_to_replica = route
    
    def stop(self):
        """停止复制线程"""
        self._stop_event.set()
        self._replication_thread.join(timeout=1.0)

class RegisterSystem:
    """寄存器系统（模拟分布式）"""
    
    def __init__(self, n_nodes: int = 3, config: RegisterConfig = None):
        if config is None:
            config = RegisterConfig()
        
        self.config = config
        self.n_nodes = n_nodes
        
        # 创建节点
        if config.consistency == 'strong':
            self.nodes = [LinearizableRegister(config) for _ in range(n_nodes)]
            # 强一致性系统：所有节点同步（简化模拟）
            self._is_strong = True
        else:
            self.nodes = [EventualConsistencyRegister(config) for _ in range(n_nodes)]
            self._is_strong = False
        
        # 节点间通信模拟
        self._connections = [[True] * n_nodes for _ in range(n_nodes)]
        for i in range(n_nodes):
            self._connections[i][i] = True
        
        # 消息队列（模拟网络通信）
        self._message_queues = [[] for _ in range(n_nodes)]
        self._message_lock = threading.Lock()
        
        # 启动消息处理线程
        self._stop_event = threading.Event()
        self._message_threads = []
        for i in range(n_nodes):
            thread = threading.Thread(
                target=self._message_processing_loop,
                args=(i,),
                daemon=True
            )
            self._message_threads.append(thread)
            thread.start()
    
    def _message_processing_loop(self, node_id: int):
        """消息处理循环"""
        while not self._stop_event.is_set():
            time.sleep(0.001)  # 减少CPU使用
            
            with self._message_lock:
                if not self._message_queues[node_id]:
                    continue
                
                # 处理消息
                messages = self._message_queues[node_id].copy()
                self._message_queues[node_id].clear()
            
            # 处理消息（这里简化处理）
            for msg in messages:
                # 在实际系统中，这里会处理各种消息类型
                pass
    
    def write(self, node_id: int, value: int):
        """在指定节点写入"""
        if node_id < 0 or node_id >= self.n_nodes:
            raise ValueError(f"无效节点ID: {node_id}")
        
        version = self.nodes[node_id].write(value)
        
        # 如果是强一致性系统，同步到其他节点
        if self._is_strong:
            for i in range(self.n_nodes):
                if i != node_id and self._connections[node_id][i]:
                    # 同步写入
                    self.nodes[i].write(value)
        
        return version
    
    def read(self, node_id: int) -> int:
        """从指定节点读取"""
        if node_id < 0 or node_id >= self.n_nodes:
            raise ValueError(f"无效节点ID: {node_id}")
        
        return self.nodes[node_id].read()
    
    def set_partition(self, from_node: int, to_node: int, connected: bool):
        """设置网络分区"""
        if (0 <= from_node < self.n_nodes and 
            0 <= to_node < self.n_nodes):
            self._connections[from_node][to_node] = connected
            self._connections[to_node][from_node] = connected
    
    def set_route_to_replica(self, node_id: int, route: bool):
        """设置弱一致性节点的读路由"""
        if not self._is_strong and 0 <= node_id < self.n_nodes:
            if isinstance(self.nodes[node_id], EventualConsistencyRegister):
                self.nodes[node_id].set_route_to_replica(route)
    
    def get_state(self, node_id: Optional[int] = None) -> dict:
        """获取系统状态"""
        if node_id is not None:
            if 0 <= node_id < self.n_nodes:
                return self.nodes[node_id].get_state()
            else:
                raise ValueError(f"无效节点ID: {node_id}")
        
        # 获取所有节点状态
        states = {}
        for i in range(self.n_nodes):
            states[f'node_{i}'] = self.nodes[i].get_state()
        
        # 添加连接信息
        connections = []
        for i in range(self.n_nodes):
            for j in range(i + 1, self.n_nodes):
                if self._connections[i][j]:
                    connections.append(f"{i}-{j}")
        
        return {
            'nodes': states,
            'connections': connections,
            'consistency': 'strong' if self._is_strong else 'weak',
            'n_nodes': self.n_nodes
        }
    
    def stop(self):
        """停止系统"""
        self._stop_event.set()
        
        # 停止弱一致性节点的复制线程
        if not self._is_strong:
            for node in self.nodes:
                if isinstance(node, EventualConsistencyRegister):
                    node.stop()
        
        # 等待消息线程结束
        for thread in self._message_threads:
            thread.join(timeout=1.0)

# 测试代码
if __name__ == '__main__':
    print("测试寄存器系统...")
    
    # 测试强一致性寄存器
    print("\n1. 测试强一致性寄存器:")
    config = RegisterConfig(consistency='strong')
    system = RegisterSystem(n_nodes=3, config=config)
    
    # 写入节点0
    system.write(0, 100)
    print(f"   写入节点0: 100")
    
    # 从所有节点读取
    for i in range(3):
        value = system.read(i)
        print(f"   节点{i} 读取: {value}")
    
    # 测试弱一致性寄存器
    print("\n2. 测试弱一致性寄存器:")
    config = RegisterConfig(consistency='weak')
    system = RegisterSystem(n_nodes=3, config=config)
    
    # 写入节点0
    system.write(0, 200)
    print(f"   写入节点0: 200")
    
    # 立即从其他节点读取（可能读到旧值）
    print("   立即读取（可能有复制延迟）:")
    for i in range(3):
        value = system.read(i)
        state = system.get_state(i)
        print(f"   节点{i}: {value}, 状态: {state}")
    
    # 等待复制
    print("   等待复制完成...")
    time.sleep(0.1)
    
    # 再次读取
    print("   复制后读取:")
    for i in range(3):
        value = system.read(i)
        print(f"   节点{i}: {value}")
    
    system.stop()
    print("\n✅ 寄存器系统测试完成")