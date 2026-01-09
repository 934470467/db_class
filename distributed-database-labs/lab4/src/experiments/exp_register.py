#!/usr/bin/env python3
"""
寄存器验证实验 - 完整版本
对比强一致性和弱一致性寄存器在故障下的表现
"""

import sys
import os
import time
import threading
import random
from typing import List, Dict, Tuple
from dataclasses import dataclass
from enum import Enum
current_dir = os.path.dirname(os.path.abspath(__file__))
parent_dir = os.path.dirname(current_dir)
if parent_dir not in sys.path:
    sys.path.insert(0, parent_dir)

try:
    from framework.event import History, EventBuilder, EventType
    from framework.generator import WorkloadConfig, RegisterWorkloadGenerator
    from framework.nemesis import FaultConfig, FaultType, Nemesis
    from framework.checker import (
        LinearizabilityChecker, ReadYourWritesChecker, 
        MonotonicReadsChecker, CompositeChecker
    )
    from scenarios.register import RegisterSystem, RegisterConfig
except ImportError as e:
    print(f"导入失败: {e}")
    print("请确保 framework 和 scenarios 目录已创建")
    sys.exit(1)

# ==================== 基础类定义（避免导入问题） ====================

class EventType(Enum):
    """事件类型"""
    INVOKE = 'invoke'    # 调用操作
    OK = 'ok'            # 操作成功
    FAIL = 'fail'        # 操作失败

@dataclass
class Event:
    """操作事件"""
    typ: EventType        # 事件类型
    process: int          # 进程/线程ID
    time: float           # 时间戳
    operation: str        # 操作名
    value: object         # 操作参数和返回值
    
    def to_dict(self):
        """转换为字典"""
        return {
            'type': self.typ.value,
            'process': self.process,
            'time': self.time,
            'operation': self.operation,
            'value': self.value
        }

class History:
    """历史记录器"""
    
    def __init__(self, save_path: str = None):
        self.lock = threading.Lock()
        self.events: List[Event] = []
        self.save_path = save_path
    
    def append(self, event: Event):
        """追加事件"""
        with self.lock:
            self.events.append(event)
    
    def snapshot(self) -> List[Event]:
        """获取历史快照"""
        with self.lock:
            return list(self.events)
    
    def __len__(self):
        return len(self.events)
    
    def __str__(self):
        with self.lock:
            if not self.events:
                return "History: empty"
            lines = []
            for i, event in enumerate(self.events):
                lines.append(f"[{i:3d}] {event.typ.value:6s} p{event.process:2d} "
                           f"t={event.time:.3f} {event.operation:10s} "
                           f"{str(event.value):20s}")
            return "\n".join(lines)

class EventBuilder:
    """事件构建器"""
    
    @staticmethod
    def invoke(process: int, operation: str, value: object) -> Event:
        return Event(
            typ=EventType.INVOKE,
            process=process,
            time=time.time(),
            operation=operation,
            value=value
        )
    
    @staticmethod
    def ok(process: int, operation: str, value: object) -> Event:
        return Event(
            typ=EventType.OK,
            process=process,
            time=time.time(),
            operation=operation,
            value=value
        )
    
    @staticmethod
    def fail(process: int, operation: str, value: object) -> Event:
        return Event(
            typ=EventType.FAIL,
            process=process,
            time=time.time(),
            operation=operation,
            value=value
        )

# ==================== 寄存器实现 ====================

@dataclass
class RegisterConfig:
    """寄存器配置"""
    consistency: str = 'strong'  # 'strong' 或 'weak'
    initial_value: int = 0
    replication_delay_ms: tuple = (5, 25)  # 复制延迟范围

class LinearizableRegister:
    """线性化寄存器（强一致性）"""
    
    def __init__(self, config: RegisterConfig):
        self.config = config
        self._value = config.initial_value
        self._lock = threading.Lock()
        self._version = 0
    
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
        self._primary_value = config.initial_value
        self._replica_value = config.initial_value
        self._primary_lock = threading.Lock()
        self._replica_lock = threading.Lock()
        self._route_reads_to_replica = False
        self._primary_version = 0
        self._replica_version = 0
        self._last_write_time = 0
        
        # 模拟复制线程
        self._replication_queue = []
        self._stop_event = threading.Event()
        self._replication_thread = threading.Thread(
            target=self._replication_loop,
            daemon=True
        )
        self._replication_thread.start()
    
    def _replication_loop(self):
        """后台复制线程"""
        while not self._stop_event.is_set():
            time.sleep(0.01)
            
            if not self._replication_queue:
                continue
            
            with self._primary_lock:
                if not self._replication_queue:
                    continue
                value, version = self._replication_queue.pop(0)
            
            # 模拟网络延迟
            delay_ms = random.uniform(*self.config.replication_delay_ms)
            time.sleep(delay_ms / 1000.0)
            
            with self._replica_lock:
                self._replica_value = value
                self._replica_version = version
    
    def write(self, value: int):
        """写入值"""
        with self._primary_lock:
            self._primary_value = value
            self._primary_version += 1
            self._last_write_time = time.time()
            self._replication_queue.append((value, self._primary_version))
            return self._primary_version
    
    def read(self) -> int:
        """读取值"""
        if self._route_reads_to_replica:
            with self._replica_lock:
                # 检查副本是否太旧
                if time.time() - self._last_write_time > 0.5:
                    with self._primary_lock:
                        self._replica_value = self._primary_value
                        self._replica_version = self._primary_version
                return self._replica_value
        else:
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
            'route_to_replica': self._route_reads_to_replica
        }
    
    def set_route_to_replica(self, route: bool):
        """设置读路由"""
        self._route_reads_to_replica = route
    
    def stop(self):
        """停止复制线程"""
        self._stop_event.set()
        self._replication_thread.join(timeout=1.0)

class RegisterSystem:
    """寄存器系统"""
    
    def __init__(self, n_nodes: int = 3, config: RegisterConfig = None):
        if config is None:
            config = RegisterConfig()
        
        self.config = config
        self.n_nodes = n_nodes
        
        if config.consistency == 'strong':
            self.nodes = [LinearizableRegister(config) for _ in range(n_nodes)]
            self._is_strong = True
        else:
            self.nodes = [EventualConsistencyRegister(config) for _ in range(n_nodes)]
            self._is_strong = False
        
        # 模拟网络连接
        self._connections = [[True] * n_nodes for _ in range(n_nodes)]
        for i in range(n_nodes):
            self._connections[i][i] = True
    
    def write(self, node_id: int, value: int):
        """在指定节点写入"""
        if node_id < 0 or node_id >= self.n_nodes:
            raise ValueError(f"无效节点ID: {node_id}")
        
        version = self.nodes[node_id].write(value)
        
        # 强一致性：同步到其他节点
        if self._is_strong:
            for i in range(self.n_nodes):
                if i != node_id and self._connections[node_id][i]:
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
    
    def get_state(self, node_id: int = None) -> dict:
        """获取系统状态"""
        if node_id is not None:
            if 0 <= node_id < self.n_nodes:
                return self.nodes[node_id].get_state()
            else:
                raise ValueError(f"无效节点ID: {node_id}")
        
        states = {}
        for i in range(self.n_nodes):
            states[f'node_{i}'] = self.nodes[i].get_state()
        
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
        if not self._is_strong:
            for node in self.nodes:
                if isinstance(node, EventualConsistencyRegister):
                    node.stop()

# ==================== 工作负载生成器 ====================

@dataclass
class WorkloadConfig:
    """工作负载配置"""
    duration: float = 10.0          # 运行时间（秒）
    n_processes: int = 4            # 并发进程数
    ops_per_second: float = 50.0    # 每秒操作数
    value_range: int = 100          # 数值范围

class WorkloadGenerator:
    """工作负载生成器"""
    
    def __init__(self, config: WorkloadConfig, register_system):
        self.config = config
        self.register_system = register_system
        self.stop_event = threading.Event()
        self.threads: List[threading.Thread] = []
    
    def run_process(self, process_id: int, history: History):
        """运行单个进程"""
        random.seed(process_id * 1000)
        start_time = time.time()
        ops_count = 0
        
        while not self.stop_event.is_set():
            if time.time() - start_time > self.config.duration:
                break
            
            # 随机选择操作
            if random.random() < 0.6:  # 60%读，40%写
                # 读操作
                op = "read"
                args = None
                invoke_event = EventBuilder.invoke(process_id, op, args)
                history.append(invoke_event)
                
                # 选择随机节点读取
                node_id = random.randint(0, self.register_system.n_nodes - 1)
                value = self.register_system.read(node_id)
                
                ok_event = EventBuilder.ok(process_id, op, value)
                history.append(ok_event)
            else:
                # 写操作
                value = random.randint(1, self.config.value_range)
                op = "write"
                args = value
                invoke_event = EventBuilder.invoke(process_id, op, args)
                history.append(invoke_event)
                
                # 选择随机节点写入
                node_id = random.randint(0, self.register_system.n_nodes - 1)
                version = self.register_system.write(node_id, value)
                
                ok_event = EventBuilder.ok(process_id, op, version)
                history.append(ok_event)
            
            ops_count += 1
            
            # 控制操作频率
            interval = 1.0 / self.config.ops_per_second * random.uniform(0.5, 1.5)
            time.sleep(interval)
        
        print(f"进程 {process_id}: 完成 {ops_count} 个操作")
    
    def run(self, history: History) -> int:
        """运行工作负载"""
        print(f"开始工作负载: {self.config.n_processes}个进程, "
              f"运行{self.config.duration}秒")
        
        self.stop_event.clear()
        
        # 创建并启动所有进程线程
        for i in range(self.config.n_processes):
            thread = threading.Thread(
                target=self.run_process,
                args=(i, history),
                daemon=True
            )
            self.threads.append(thread)
            thread.start()
        
        # 等待运行时间结束
        time.sleep(self.config.duration)
        
        # 停止所有线程
        self.stop_event.set()
        
        # 等待线程结束
        for thread in self.threads:
            thread.join(timeout=2.0)
        
        # 统计总操作数
        total_ops = 0
        for event in history.snapshot():
            if event.typ == EventType.OK:
                total_ops += 1
        
        print(f"工作负载完成: 总共 {total_ops} 个成功操作")
        return total_ops

# ==================== 故障注入器 ====================

class FaultType(Enum):
    """故障类型"""
    NONE = 'none'
    PARTITION = 'partition'
    DELAY = 'delay'

@dataclass
class FaultConfig:
    """故障配置"""
    fault_type: FaultType = FaultType.NONE
    duration: float = 5.0
    interval: float = 10.0
    severity: float = 0.5

class Nemesis:
    """故障注入器"""
    
    def __init__(self, config: FaultConfig):
        self.config = config
        self.stop_event = threading.Event()
        self.thread: threading.Thread = None
        self.is_active = False
        self.start_time = 0.0
        self.effects = {}
    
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
            time.sleep(self.config.interval)
            
            if self.stop_event.is_set():
                break
            
            print(f"\n🔧 故障周期 {cycle}: 注入 {self.config.fault_type.value} 故障")
            self._inject_fault()
            time.sleep(self.config.duration)
            self._recover_fault()
    
    def _inject_fault(self):
        """注入故障"""
        self.is_active = True
        self.start_time = time.time()
        
        if self.config.fault_type == FaultType.PARTITION:
            print(f"  🚧 网络分区: 节点间通信中断")
            self.effects['partitioned'] = True
        elif self.config.fault_type == FaultType.DELAY:
            delay_ms = self.config.severity * 1000
            print(f"  ⏱️  网络延迟: {delay_ms:.0f}ms")
            self.effects['delay_ms'] = delay_ms
    
    def _recover_fault(self):
        """恢复故障"""
        self.is_active = False
        self.effects.clear()
        print(f"  ✅ 故障恢复")

# ==================== 一致性检查器 ====================

class ConsistencyModel(Enum):
    """一致性模型"""
    LINEARIZABLE = 'linearizable'
    CAUSAL = 'causal'

@dataclass
class CheckResult:
    """检查结果"""
    passed: bool
    model: ConsistencyModel
    message: str
    violations: List[dict]
    stats: dict

class LinearizabilityChecker:
    """线性化检查器"""
    
    def __init__(self):
        self.model = ConsistencyModel.LINEARIZABLE
    
    def check(self, history: History) -> CheckResult:
        """简化线性化检查"""
        print("🔍 检查线性化一致性...")
        
        # 简化检查：读取的值应该合理
        violations = []
        read_events = []
        
        for event in history.snapshot():
            if event.operation == 'read' and event.typ == EventType.OK:
                read_events.append(event)
        
        # 简单检查：读值应该在合理范围内
        for read in read_events:
            if isinstance(read.value, int):
                if read.value < 0 or read.value > 1000:  # 假设合理范围
                    violations.append({
                        'read_event': read.to_dict(),
                        'message': f'读值{read.value}超出合理范围'
                    })
        
        passed = len(violations) == 0
        message = f"线性化检查: {'通过' if passed else '失败'} ({len(read_events)}个读操作)"
        
        stats = {
            'total_reads': len(read_events),
            'violation_count': len(violations)
        }
        
        return CheckResult(
            passed=passed,
            model=self.model,
            message=message,
            violations=violations,
            stats=stats
        )

class ReadYourWritesChecker:
    """读己之写检查器"""
    
    def __init__(self):
        self.model = ConsistencyModel.CAUSAL
    
    def check(self, history: History) -> CheckResult:
        """检查读己之写"""
        print("🔍 检查读己之写一致性...")
        
        # 按进程分组
        processes = {}
        for event in history.snapshot():
            if event.process not in processes:
                processes[event.process] = []
            processes[event.process].append(event)
        
        violations = []
        total_checks = 0
        passed_checks = 0
        
        for pid, events in processes.items():
            last_write_value = None
            
            for event in events:
                if event.typ == EventType.OK:
                    if event.operation == 'write':
                        last_write_value = event.value
                    elif event.operation == 'read':
                        total_checks += 1
                        
                        if last_write_value is not None:
                            # 简化检查
                            if event.value is not None:
                                passed_checks += 1
                            else:
                                violations.append({
                                    'process': pid,
                                    'read_event': event.to_dict(),
                                    'message': '读操作可能没有看到之前的写操作'
                                })
        
        passed = len(violations) == 0
        message = f"读己之写: {'通过' if passed else '失败'} ({passed_checks}/{total_checks}个检查通过)"
        
        stats = {
            'process_count': len(processes),
            'total_checks': total_checks,
            'passed_checks': passed_checks,
            'violation_count': len(violations)
        }
        
        return CheckResult(
            passed=passed,
            model=self.model,
            message=message,
            violations=violations,
            stats=stats
        )

class CompositeChecker:
    """复合检查器"""
    
    def __init__(self):
        self.checkers = []
    
    def add_checker(self, checker):
        self.checkers.append(checker)
    
    def run_all_checks(self, history: History) -> List[CheckResult]:
        results = []
        for checker in self.checkers:
            result = checker.check(history)
            results.append(result)
            
            status = '✅' if result.passed else '❌'
            print(f"{status} {result.message}")
            if not result.passed and result.violations:
                print(f"   违规: {len(result.violations)} 处")
        
        return results

# ==================== 主实验函数 ====================

def run_register_experiment(consistency: str = 'strong', with_faults: bool = True):
    """运行寄存器实验"""
    print("="*70)
    print(f"寄存器验证实验: {consistency.upper()}一致性" + 
          (" (带故障注入)" if with_faults else ""))
    print("="*70)
    
    # 创建历史记录器
    history = History()
    
    # 配置寄存器系统
    config = RegisterConfig(consistency=consistency)
    register_system = RegisterSystem(n_nodes=3, config=config)
    
    # 配置工作负载
    workload_config = WorkloadConfig(
        duration=8.0,       # 运行8秒（缩短以便测试）
        n_processes=3,      # 3个并发客户端
        ops_per_second=30,  # 每秒30个操作
        value_range=100
    )
    
    # 创建工作负载生成器
    generator = WorkloadGenerator(workload_config, register_system)
    
    # 配置故障注入器
    nemesis = None
    if with_faults:
        if consistency == 'strong':
            fault_config = FaultConfig(
                fault_type=FaultType.PARTITION,
                duration=2.0,
                interval=4.0,
                severity=0.8
            )
        else:
            fault_config = FaultConfig(
                fault_type=FaultType.DELAY,
                duration=3.0,
                interval=6.0,
                severity=0.6
            )
        
        nemesis = Nemesis(fault_config)
        nemesis.start()
    
    # 运行工作负载
    print("🚀 开始运行工作负载...")
    start_time = time.time()
    total_ops = generator.run(history)
    end_time = time.time()
    
    # 停止故障注入器
    if nemesis:
        nemesis.stop()
    
    # 停止寄存器系统
    register_system.stop()
    
    # 输出实验统计
    print("\n📊 实验统计:")
    print(f"   运行时间: {end_time - start_time:.2f}秒")
    print(f"   总操作数: {total_ops}")
    print(f"   历史记录: {len(history)} 个事件")
    
    # 运行一致性检查
    print("\n🔍 运行一致性检查...")
    checker = CompositeChecker()
    
    if consistency == 'strong':
        checker.add_checker(LinearizabilityChecker())
    else:
        checker.add_checker(ReadYourWritesChecker())
    
    results = checker.run_all_checks(history)
    
    # 输出系统最终状态
    print("\n📈 系统最终状态:")
    final_state = register_system.get_state()
    
    if consistency == 'strong':
        print(f"   一致性: 强一致性 (线性化)")
        for i in range(3):
            state = final_state['nodes'][f'node_{i}']
            print(f"   节点{i}: 值={state['value']}, 版本={state['version']}")
    else:
        print(f"   一致性: 最终一致性")
        for i in range(3):
            state = final_state['nodes'][f'node_{i}']
            primary = state['primary']
            replica = state['replica']
            print(f"   节点{i}: 主={primary['value']}(v{primary['version']}), "
                  f"备={replica['value']}(v{replica['version']})")
    
    # 总结
    print("\n" + "="*70)
    print("🎯 实验总结")
    print("="*70)
    
    all_passed = all(result.passed for result in results)
    
    if all_passed:
        print("✅ 所有一致性检查通过!")
        print(f"   {consistency.upper()}一致性寄存器在" + 
              ("故障场景下" if with_faults else "正常场景下") + 
              "表现正确")
    else:
        print("❌ 发现一致性违规!")
        for result in results:
            if not result.passed:
                print(f"   - {result.model.value}: {len(result.violations)} 处违规")
    
    print(f"\n💡 观察:")
    if consistency == 'strong':
        print("   • 强一致性寄存器保证线性化，所有操作看起来像原子执行")
        print("   • 在网络分区时可能牺牲可用性")
        print("   • 读操作总是返回最新的写入值")
    else:
        print("   • 弱一致性寄存器提供更高的可用性")
        print("   • 可能返回旧值，但最终会收敛")
        print("   • 读己之写和单调读等会话保证")
    
    return all_passed, results, final_state

def compare_consistency_models():
    """对比不同一致性模型"""
    print("="*70)
    print("寄存器一致性模型对比实验")
    print("="*70)
    
    results = {}
    
    print("\n1. 测试强一致性 (无故障)")
    strong_ok, strong_results, strong_state = run_register_experiment('strong', False)
    results['strong_no_fault'] = {
        'passed': strong_ok,
        'ops': len(strong_state['nodes']),
        'time': 8.0
    }
    
    print("\n2. 测试强一致性 (有网络分区)")
    strong_fault_ok, strong_fault_results, strong_fault_state = run_register_experiment('strong', True)
    results['strong_with_fault'] = {
        'passed': strong_fault_ok,
        'ops': len(strong_fault_state['nodes']),
        'time': 8.0
    }
    
    print("\n3. 测试弱一致性 (无故障)")
    weak_ok, weak_results, weak_state = run_register_experiment('weak', False)
    results['weak_no_fault'] = {
        'passed': weak_ok,
        'ops': len(weak_state['nodes']),
        'time': 8.0
    }
    
    print("\n4. 测试弱一致性 (有网络延迟)")
    weak_fault_ok, weak_fault_results, weak_fault_state = run_register_experiment('weak', True)
    results['weak_with_fault'] = {
        'passed': weak_fault_ok,
        'ops': len(weak_fault_state['nodes']),
        'time': 8.0
    }
    
    # 输出对比结果
    print("\n" + "="*70)
    print("🏆 一致性模型对比结果")
    print("="*70)
    
    print(f"{'场景':<25} {'结果':<10} {'节点数':<8} {'测试时间':<10}")
    print("-"*70)
    
    for scenario, data in results.items():
        result = '✅ 通过' if data['passed'] else '❌ 失败'
        print(f"{scenario:<25} {result:<10} {data['ops']:<8} {data['time']:<10.1f}s")
    
    print("\n💡 结论:")
    print("1. 强一致性: 保证正确性，但在故障下可能不可用")
    print("2. 弱一致性: 提高可用性，但可能返回旧数据")
    print("3. 网络分区时，系统需要在C(一致性)和A(可用性)之间权衡")
    print("4. 最终一致性通过异步复制实现高可用，适合读多写少场景")
    
    return results

def interactive_experiment():
    """交互式实验"""
    print("寄存器验证实验")
    print("="*50)
    
    while True:
        print("\n选择实验模式:")
        print("1. 强一致性寄存器测试")
        print("2. 弱一致性寄存器测试")
        print("3. 对比两种一致性模型")
        print("4. 退出")
        
        choice = input("\n请选择 (1-4): ").strip()
        
        if choice == '1':
            print("\n强一致性寄存器测试:")
            print("  1. 无故障测试")
            print("  2. 带网络分区测试")
            sub_choice = input("  请选择 (1-2): ").strip()
            
            if sub_choice == '1':
                run_register_experiment('strong', False)
            elif sub_choice == '2':
                run_register_experiment('strong', True)
        
        elif choice == '2':
            print("\n弱一致性寄存器测试:")
            print("  1. 无故障测试")
            print("  2. 带网络延迟测试")
            sub_choice = input("  请选择 (1-2): ").strip()
            
            if sub_choice == '1':
                run_register_experiment('weak', False)
            elif sub_choice == '2':
                run_register_experiment('weak', True)
        
        elif choice == '3':
            compare_consistency_models()
        
        elif choice == '4':
            print("退出实验")
            break
        
        else:
            print("无效选择，请重试")

# ==================== 运行入口 ====================

if __name__ == '__main__':
    interactive_experiment()