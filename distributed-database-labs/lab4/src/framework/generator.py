#!/usr/bin/env python3
"""
工作负载生成器
生成并发操作序列
"""

import time
import random
import threading
from typing import Callable, List, Any, Optional
from dataclasses import dataclass
from enum import Enum

from .event import Event, EventType, EventBuilder, History

class WorkloadType(Enum):
    """工作负载类型"""
    READ_HEAVY = 'read_heavy'      # 读密集型
    WRITE_HEAVY = 'write_heavy'    # 写密集型
    MIXED = 'mixed'                # 混合型
    STRESS = 'stress'              # 压力测试

@dataclass
class WorkloadConfig:
    """工作负载配置"""
    duration: float = 10.0          # 运行时间（秒）
    n_processes: int = 4            # 并发进程数
    ops_per_second: float = 100.0   # 每秒操作数
    workload_type: WorkloadType = WorkloadType.MIXED  # 工作负载类型
    key_range: int = 10             # 键值范围
    value_range: int = 100          # 数值范围

class WorkloadGenerator:
    """工作负载生成器基类"""
    
    def __init__(self, config: WorkloadConfig):
        self.config = config
        self.stop_event = threading.Event()
        self.threads: List[threading.Thread] = []
    
    def generate_operation(self, process_id: int) -> tuple:
        """
        生成一个操作
        
        Returns:
            (operation_name, arguments)
        """
        raise NotImplementedError("子类必须实现此方法")
    
    def apply_operation(self, process_id: int, operation: str, args: Any):
        """
        应用操作到系统
        
        Returns:
            操作结果
        """
        raise NotImplementedError("子类必须实现此方法")
    
    def run_process(self, process_id: int, history: History):
        """运行单个进程的工作负载"""
        random.seed(process_id * 1000)  # 为每个进程设置不同的随机种子
        
        start_time = time.time()
        ops_count = 0
        
        while not self.stop_event.is_set():
            # 检查是否超时
            if time.time() - start_time > self.config.duration:
                break
            
            # 生成操作
            operation, args = self.generate_operation(process_id)
            
            # 记录invoke事件
            invoke_event = EventBuilder.invoke(process_id, operation, args)
            history.append(invoke_event)
            
            try:
                # 应用操作
                result = self.apply_operation(process_id, operation, args)
                
                # 记录成功事件
                ok_event = EventBuilder.ok(process_id, operation, result)
                history.append(ok_event)
                
                ops_count += 1
                
            except Exception as e:
                # 记录失败事件
                fail_event = EventBuilder.fail(process_id, operation, str(e))
                history.append(fail_event)
            
            # 控制操作频率
            target_interval = 1.0 / self.config.ops_per_second
            # 添加一些随机性
            actual_interval = target_interval * random.uniform(0.5, 1.5)
            time.sleep(actual_interval)
        
        print(f"进程 {process_id}: 完成 {ops_count} 个操作")
    
    def run(self, history: History) -> int:
        """
        运行工作负载
        
        Returns:
            总操作数
        """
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
        total_ops = len(history.filter_events(event_type=EventType.OK))
        print(f"工作负载完成: 总共 {total_ops} 个成功操作")
        
        return total_ops

class RegisterWorkloadGenerator(WorkloadGenerator):
    """寄存器工作负载生成器"""
    
    def __init__(self, config: WorkloadConfig, register):
        super().__init__(config)
        self.register = register
        
        # 根据工作负载类型调整概率
        if config.workload_type == WorkloadType.READ_HEAVY:
            self.read_prob = 0.8
        elif config.workload_type == WorkloadType.WRITE_HEAVY:
            self.read_prob = 0.2
        else:  # MIXED or STRESS
            self.read_prob = 0.5
    
    def generate_operation(self, process_id: int) -> tuple:
        """生成寄存器操作"""
        if random.random() < self.read_prob:
            # 读操作
            return "read", None
        else:
            # 写操作
            value = random.randint(1, self.config.value_range)
            return "write", value
    
    def apply_operation(self, process_id: int, operation: str, args: Any):
        """应用寄存器操作"""
        if operation == "read":
            return self.register.read()
        elif operation == "write":
            self.register.write(args)
            return None
        else:
            raise ValueError(f"未知操作: {operation}")

class CounterWorkloadGenerator(WorkloadGenerator):
    """计数器工作负载生成器"""
    
    def __init__(self, config: WorkloadConfig, counter):
        super().__init__(config)
        self.counter = counter
    
    def generate_operation(self, process_id: int) -> tuple:
        """生成计数器操作"""
        if random.random() < 0.7:
            # 增量操作
            delta = random.randint(1, 10)
            return "increment", delta
        else:
            # 读操作
            return "read", None
    
    def apply_operation(self, process_id: int, operation: str, args: Any):
        """应用计数器操作"""
        if operation == "increment":
            self.counter.increment(args)
            return None
        elif operation == "read":
            return self.counter.read()
        else:
            raise ValueError(f"未知操作: {operation}")

class BankWorkloadGenerator(WorkloadGenerator):
    """银行转账工作负载生成器"""
    
    def __init__(self, config: WorkloadConfig, bank):
        super().__init__(config)
        self.bank = bank
        self.accounts = list(range(config.key_range))
    
    def generate_operation(self, process_id: int) -> tuple:
        """生成银行操作"""
        rand = random.random()
        
        if rand < 0.4:
            # 转账操作
            from_account = random.choice(self.accounts)
            to_account = random.choice([a for a in self.accounts if a != from_account])
            amount = random.randint(1, 100)
            return "transfer", (from_account, to_account, amount)
        
        elif rand < 0.7:
            # 存款操作
            account = random.choice(self.accounts)
            amount = random.randint(1, 200)
            return "deposit", (account, amount)
        
        elif rand < 0.9:
            # 取款操作
            account = random.choice(self.accounts)
            amount = random.randint(1, 100)
            return "withdraw", (account, amount)
        
        else:
            # 查询余额
            account = random.choice(self.accounts)
            return "balance", account
    
    def apply_operation(self, process_id: int, operation: str, args: Any):
        """应用银行操作"""
        if operation == "transfer":
            from_acc, to_acc, amount = args
            self.bank.transfer(from_acc, to_acc, amount)
            return None
        elif operation == "deposit":
            account, amount = args
            self.bank.deposit(account, amount)
            return None
        elif operation == "withdraw":
            account, amount = args
            self.bank.withdraw(account, amount)
            return None
        elif operation == "balance":
            return self.bank.get_balance(args)
        else:
            raise ValueError(f"未知操作: {operation}")

# 测试代码
if __name__ == '__main__':
    print("测试工作负载生成器...")
    
    # 创建简单的寄存器实现
    class SimpleRegister:
        def __init__(self):
            self.value = 0
        
        def read(self):
            return self.value
        
        def write(self, value):
            self.value = value
    
    # 配置
    config = WorkloadConfig(
        duration=2.0,      # 运行2秒
        n_processes=2,     # 2个并发进程
        ops_per_second=10, # 每秒10个操作
        workload_type=WorkloadType.MIXED
    )
    
    # 创建历史记录器
    history = History()
    
    # 创建寄存器和工作负载生成器
    register = SimpleRegister()
    generator = RegisterWorkloadGenerator(config, register)
    
    # 运行工作负载
    total_ops = generator.run(history)
    
    print(f"\n生成的历史记录 ({len(history)} 个事件):")
    print(history)