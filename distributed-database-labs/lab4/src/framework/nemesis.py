#!/usr/bin/env python3
"""
故障注入器（Nemesis）
模拟分布式系统中的各种故障
"""

import time
import random
import threading
from typing import List, Dict, Any, Optional
from dataclasses import dataclass
from enum import Enum

class FaultType(Enum):
    """故障类型"""
    NONE = 'none'                    # 无故障
    PARTITION = 'partition'          # 网络分区
    CRASH = 'crash'                  # 节点崩溃
    DELAY = 'delay'                  # 网络延迟
    PACKET_LOSS = 'packet_loss'      # 丢包
    CORRUPTION = 'corruption'        # 数据损坏
    BYZANTINE = 'byzantine'          # 拜占庭故障

@dataclass
class FaultConfig:
    """故障配置"""
    fault_type: FaultType = FaultType.NONE  # 故障类型
    duration: float = 5.0                   # 故障持续时间（秒）
    interval: float = 10.0                  # 故障间隔（秒）
    severity: float = 0.5                   # 故障严重程度 (0.0-1.0)
    target_nodes: Optional[List[int]] = None  # 目标节点

class Nemesis:
    """故障注入器"""
    
    def __init__(self, config: FaultConfig):
        self.config = config
        self.stop_event = threading.Event()
        self.thread: Optional[threading.Thread] = None
        self.is_active = False
        self.start_time = 0.0
        
        # 故障效果存储
        self.effects: Dict[str, Any] = {}
    
    def start(self):
        """启动故障注入器"""
        if self.thread and self.thread.is_alive():
            print("⚠️  故障注入器已在运行")
            return
        
        self.stop_event.clear()
        self.thread = threading.Thread(target=self._run, daemon=True)
        self.thread.start()
        print(f"✅ 故障注入器启动: {self.config.fault_type.value}")
    
    def stop(self):
        """停止故障注入器"""
        self.stop_event.set()
        if self.thread:
            self.thread.join(timeout=2.0)
        print("🛑 故障注入器停止")
    
    def _run(self):
        """故障注入主循环"""
        cycle = 0
        
        while not self.stop_event.is_set():
            cycle += 1
            
            # 等待下一个故障周期
            time.sleep(self.config.interval)
            
            if self.stop_event.is_set():
                break
            
            print(f"\n🔧 故障周期 {cycle}: 注入 {self.config.fault_type.value} 故障")
            
            # 注入故障
            self._inject_fault()
            
            # 保持故障状态一段时间
            time.sleep(self.config.duration)
            
            # 恢复故障
            self._recover_fault()
    
    def _inject_fault(self):
        """注入故障"""
        self.is_active = True
        self.start_time = time.time()
        
        if self.config.fault_type == FaultType.PARTITION:
            self._inject_partition()
        elif self.config.fault_type == FaultType.CRASH:
            self._inject_crash()
        elif self.config.fault_type == FaultType.DELAY:
            self._inject_delay()
        elif self.config.fault_type == FaultType.PACKET_LOSS:
            self._inject_packet_loss()
        elif self.config.fault_type == FaultType.CORRUPTION:
            self._inject_corruption()
        elif self.config.fault_type == FaultType.BYZANTINE:
            self._inject_byzantine()
    
    def _recover_fault(self):
        """恢复故障"""
        self.is_active = False
        self.effects.clear()
        print(f"  ✅ 故障恢复")
    
    def _inject_partition(self):
        """注入网络分区故障"""
        print(f"  🚧 网络分区: 节点间通信中断")
        self.effects['partitioned'] = True
    
    def _inject_crash(self):
        """注入节点崩溃故障"""
        print(f"  💥 节点崩溃: 目标节点停止服务")
        self.effects['crashed'] = True
    
    def _inject_delay(self):
        """注入网络延迟故障"""
        delay_ms = self.config.severity * 1000  # 最多延迟1秒
        print(f"  ⏱️  网络延迟: {delay_ms:.0f}ms")
        self.effects['delay_ms'] = delay_ms
    
    def _inject_packet_loss(self):
        """注入丢包故障"""
        loss_rate = self.config.severity  # 丢包率
        print(f"  📦 丢包率: {loss_rate*100:.0f}%")
        self.effects['loss_rate'] = loss_rate
    
    def _inject_corruption(self):
        """注入数据损坏故障"""
        print(f"  🦠 数据损坏: 传输数据可能被修改")
        self.effects['corruption'] = True
    
    def _inject_byzantine(self):
        """注入拜占庭故障"""
        print(f"  👑 拜占庭故障: 节点可能返回任意值")
        self.effects['byzantine'] = True
    
    def apply_effect(self, node_id: int = 0) -> Dict[str, Any]:
        """
        获取当前故障效果
        
        Returns:
            故障效果字典
        """
        if not self.is_active:
            return {}
        
        # 检查是否影响此节点
        if (self.config.target_nodes and 
            node_id not in self.config.target_nodes):
            return {}
        
        # 根据故障类型返回效果
        effects = {}
        
        if self.config.fault_type == FaultType.DELAY:
            # 添加随机延迟
            delay_ms = self.effects.get('delay_ms', 0)
            if delay_ms > 0:
                time.sleep(random.uniform(0, delay_ms) / 1000.0)
                effects['delayed'] = True
        
        elif self.config.fault_type == FaultType.PACKET_LOSS:
            # 随机丢包
            loss_rate = self.effects.get('loss_rate', 0)
            if random.random() < loss_rate:
                effects['lost'] = True
        
        elif self.config.fault_type == FaultType.CORRUPTION:
            # 数据损坏（返回错误数据）
            if random.random() < 0.3:  # 30%概率损坏
                effects['corrupted'] = True
        
        elif self.config.fault_type == FaultType.BYZANTINE:
            # 拜占庭行为（返回随机值）
            if random.random() < 0.5:  # 50%概率异常
                effects['byzantine'] = True
        
        return effects
    
    def should_block_communication(self, from_node: int, to_node: int) -> bool:
        """检查是否应该阻断通信"""
        if not self.is_active:
            return False
        
        if self.config.fault_type != FaultType.PARTITION:
            return False
        
        # 简单的分区逻辑：奇偶节点隔离
        if self.config.severity > 0.5:
            # 严格分区：奇数节点和偶数节点不能通信
            return (from_node % 2) != (to_node % 2)
        else:
            # 宽松分区：有概率阻断
            return random.random() < 0.7
    
    def should_crash_node(self, node_id: int) -> bool:
        """检查节点是否应该崩溃"""
        if not self.is_active:
            return False
        
        if self.config.fault_type != FaultType.CRASH:
            return False
        
        # 检查是否为目标节点
        if (self.config.target_nodes and 
            node_id in self.config.target_nodes):
            return True
        
        return False

class CompositeNemesis:
    """复合故障注入器（支持多种故障）"""
    
    def __init__(self):
        self.nemeses: List[Nemesis] = []
        self.stop_event = threading.Event()
    
    def add_nemesis(self, nemesis: Nemesis):
        """添加故障注入器"""
        self.nemeses.append(nemesis)
    
    def start(self):
        """启动所有故障注入器"""
        for nemesis in self.nemeses:
            nemesis.start()
    
    def stop(self):
        """停止所有故障注入器"""
        self.stop_event.set()
        for nemesis in self.nemeses:
            nemesis.stop()
    
    def apply_effects(self, node_id: int = 0) -> Dict[str, Any]:
        """应用所有故障效果"""
        effects = {}
        for nemesis in self.nemeses:
            effects.update(nemesis.apply_effect(node_id))
        return effects
    
    def should_block_communication(self, from_node: int, to_node: int) -> bool:
        """检查是否应该阻断通信"""
        for nemesis in self.nemeses:
            if nemesis.should_block_communication(from_node, to_node):
                return True
        return False
    
    def should_crash_node(self, node_id: int) -> bool:
        """检查节点是否应该崩溃"""
        for nemesis in self.nemeses:
            if nemesis.should_crash_node(node_id):
                return True
        return False

# 测试代码
if __name__ == '__main__':
    print("测试故障注入器...")
    
    # 创建网络分区故障配置
    partition_config = FaultConfig(
        fault_type=FaultType.PARTITION,
        duration=3.0,
        interval=8.0,
        severity=0.7
    )
    
    # 创建故障注入器
    nemesis = Nemesis(partition_config)
    
    print("启动故障注入器...")
    nemesis.start()
    
    # 模拟一些操作
    for i in range(20):
        time.sleep(1)
        
        # 检查通信是否应该被阻断
        should_block = nemesis.should_block_communication(1, 2)
        
        if should_block:
            print(f"时间 {i}s: 🚧 节点1和节点2通信被阻断")
        else:
            print(f"时间 {i}s: ✅ 节点1和节点2通信正常")
    
    print("\n停止故障注入器...")
    nemesis.stop()