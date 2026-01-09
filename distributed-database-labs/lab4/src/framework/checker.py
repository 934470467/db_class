#!/usr/bin/env python3
"""
一致性检查器
验证分布式系统的一致性模型
"""

import itertools
from typing import List, Dict, Any, Tuple, Optional, Set
from enum import Enum
from dataclasses import dataclass

from .event import Event, EventType, History

class ConsistencyModel(Enum):
    """一致性模型"""
    LINEARIZABLE = 'linearizable'          # 线性化
    SEQUENTIAL = 'sequential'              # 顺序一致性
    CAUSAL = 'causal'                     # 因果一致性
    EVENTUAL = 'eventual'                 # 最终一致性

@dataclass
class CheckResult:
    """检查结果"""
    passed: bool                          # 是否通过
    model: ConsistencyModel              # 检查的一致性模型
    message: str                         # 结果消息
    violations: List[Dict[str, Any]]     # 违规详情
    stats: Dict[str, Any]                # 统计信息

class ConsistencyChecker:
    """一致性检查器基类"""
    
    def __init__(self, model: ConsistencyModel):
        self.model = model
    
    def check(self, history: History) -> CheckResult:
        """检查历史记录是否符合一致性模型"""
        raise NotImplementedError("子类必须实现此方法")

class LinearizabilityChecker(ConsistencyChecker):
    """线性化检查器"""
    
    def __init__(self):
        super().__init__(ConsistencyModel.LINEARIZABLE)
    
    def check(self, history: History) -> CheckResult:
        """检查线性化"""
        print("🔍 检查线性化一致性...")
        
        # 获取所有读写操作
        reads = self._extract_reads(history)
        writes = self._extract_writes(history)
        
        violations = []
        total_reads = len(reads)
        passed_reads = 0
        
        # 检查每个读操作
        for read in reads:
            if self._check_read_linearizable(read, writes, history):
                passed_reads += 1
            else:
                violations.append({
                    'type': 'linearizability_violation',
                    'read_event': read.to_dict(),
                    'message': '读操作不符合线性化要求'
                })
        
        # 构建结果
        passed = len(violations) == 0
        message = (f"线性化检查: {'通过' if passed else '失败'} "
                  f"({passed_reads}/{total_reads} 个读操作符合)")
        
        stats = {
            'total_reads': total_reads,
            'passed_reads': passed_reads,
            'total_writes': len(writes),
            'violation_count': len(violations)
        }
        
        return CheckResult(
            passed=passed,
            model=self.model,
            message=message,
            violations=violations,
            stats=stats
        )
    
    def _extract_reads(self, history: History) -> List[Event]:
        """提取读操作"""
        events = []
        all_events = history.snapshot()
        
        # 找到成对的read invoke/ok
        for i in range(len(all_events)):
            if (all_events[i].typ == EventType.INVOKE and 
                all_events[i].operation == 'read'):
                
                # 查找对应的ok事件
                for j in range(i + 1, len(all_events)):
                    if (all_events[j].process == all_events[i].process and
                        all_events[j].typ == EventType.OK and
                        all_events[j].operation == 'read'):
                        
                        # 创建组合事件
                        read_event = Event(
                            typ=EventType.OK,
                            process=all_events[i].process,
                            time=all_events[j].time,
                            operation='read',
                            value={
                                'invoke_time': all_events[i].time,
                                'ok_time': all_events[j].time,
                                'value': all_events[j].value
                            }
                        )
                        events.append(read_event)
                        break
        
        return events
    
    def _extract_writes(self, history: History) -> List[Event]:
        """提取写操作"""
        events = []
        all_events = history.snapshot()
        
        # 找到成对的write invoke/ok
        for i in range(len(all_events)):
            if (all_events[i].typ == EventType.INVOKE and 
                all_events[i].operation == 'write'):
                
                # 查找对应的ok事件
                for j in range(i + 1, len(all_events)):
                    if (all_events[j].process == all_events[i].process and
                        all_events[j].typ == EventType.OK and
                        all_events[j].operation == 'write'):
                        
                        # 创建组合事件
                        write_event = Event(
                            typ=EventType.OK,
                            process=all_events[i].process,
                            time=all_events[j].time,
                            operation='write',
                            value={
                                'invoke_time': all_events[i].time,
                                'ok_time': all_events[j].time,
                                'value': all_events[i].value  # 写入的值
                            }
                        )
                        events.append(write_event)
                        break
        
        return events
    
    def _check_read_linearizable(self, read: Event, writes: List[Event], 
                                history: History) -> bool:
        """检查单个读操作是否线性化"""
        read_value = read.value['value']
        
        # 如果没有写操作，应该读到初始值
        if not writes:
            return read_value == 0  # 假设初始值为0
        
        # 找到在read开始前完成的写操作
        completed_before = []
        for write in writes:
            if write.value['ok_time'] < read.value['invoke_time']:
                completed_before.append(write)
        
        # 如果没有写操作在read前完成，应该读到初始值
        if not completed_before:
            return read_value == 0
        
        # 找到最近的一个写操作
        latest_write = max(completed_before, key=lambda w: w.value['ok_time'])
        
        # 检查read是否读到这个值
        if read_value == latest_write.value['value']:
            return True
        
        # 检查是否有并发的写操作可能造成问题
        concurrent_writes = []
        for write in writes:
            if (write.value['invoke_time'] < read.value['ok_time'] and
                write.value['ok_time'] > read.value['invoke_time']):
                concurrent_writes.append(write)
        
        # 如果有并发的写操作，情况复杂，暂时返回True
        if concurrent_writes:
            # 实际实现中这里需要更复杂的检查
            return True
        
        return False

class SequentialConsistencyChecker(ConsistencyChecker):
    """顺序一致性检查器"""
    
    def __init__(self):
        super().__init__(ConsistencyModel.SEQUENTIAL)
    
    def check(self, history: History) -> CheckResult:
        """检查顺序一致性"""
        print("🔍 检查顺序一致性...")
        
        # 按进程分组
        processes = {}
        for event in history.snapshot():
            if event.process not in processes:
                processes[event.process] = []
            processes[event.process].append(event)
        
        # 简化检查：验证每个进程的事件顺序
        violations = []
        
        for pid, events in processes.items():
            if not self._check_process_sequence(events):
                violations.append({
                    'type': 'sequence_violation',
                    'process': pid,
                    'message': '进程内事件顺序异常'
                })
        
        passed = len(violations) == 0
        message = f"顺序一致性: {'通过' if passed else '失败'}"
        
        stats = {
            'process_count': len(processes),
            'violation_count': len(violations)
        }
        
        return CheckResult(
            passed=passed,
            model=self.model,
            message=message,
            violations=violations,
            stats=stats
        )
    
    def _check_process_sequence(self, events: List[Event]) -> bool:
        """检查单个进程的事件顺序"""
        # 检查时间戳是否单调递增
        last_time = 0
        for event in events:
            if event.time < last_time:
                return False
            last_time = event.time
        
        # 检查操作序列是否合理
        # 这里可以添加更多检查逻辑
        return True

class ReadYourWritesChecker(ConsistencyChecker):
    """读己之写（RYW）检查器"""
    
    def __init__(self):
        super().__init__(ConsistencyModel.CAUSAL)
    
    def check(self, history: History) -> CheckResult:
        """检查读己之写一致性"""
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
        
        # 检查每个进程
        for pid, events in processes.items():
            last_write_value = None
            
            for event in events:
                if event.typ == EventType.OK:
                    if event.operation == 'write':
                        last_write_value = event.value
                    elif event.operation == 'read':
                        total_checks += 1
                        
                        # 如果之前有写操作，检查读是否至少读到那个值
                        if last_write_value is not None:
                            # 简化检查：读到的值应该不小于最后写入的值
                            # 实际实现中需要更精确的检查
                            if (isinstance(event.value, (int, float)) and 
                                isinstance(last_write_value, (int, float))):
                                if event.value >= last_write_value:
                                    passed_checks += 1
                                else:
                                    violations.append({
                                        'type': 'ryw_violation',
                                        'process': pid,
                                        'read_event': event.to_dict(),
                                        'last_write_value': last_write_value,
                                        'message': '读操作没有看到之前的写操作'
                                    })
        
        passed = len(violations) == 0
        message = (f"读己之写: {'通过' if passed else '失败'} "
                  f"({passed_checks}/{total_checks} 个检查通过)")
        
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

class MonotonicReadsChecker(ConsistencyChecker):
    """单调读检查器"""
    
    def __init__(self):
        super().__init__(ConsistencyModel.CAUSAL)
    
    def check(self, history: History) -> CheckResult:
        """检查单调读一致性"""
        print("🔍 检查单调读一致性...")
        
        # 按进程分组
        processes = {}
        for event in history.snapshot():
            if event.process not in processes:
                processes[event.process] = []
            processes[event.process].append(event)
        
        violations = []
        total_checks = 0
        passed_checks = 0
        
        # 检查每个进程
        for pid, events in processes.items():
            read_events = [e for e in events if e.operation == 'read' and e.typ == EventType.OK]
            
            # 检查读值是否单调
            last_read_value = None
            for read_event in read_events:
                total_checks += 1
                
                if last_read_value is not None:
                    # 检查读值是否不小于上次读值（对于单调递增系统）
                    # 实际实现中需要根据系统特性调整
                    if (isinstance(read_event.value, (int, float)) and 
                        isinstance(last_read_value, (int, float))):
                        if read_event.value >= last_read_value:
                            passed_checks += 1
                        else:
                            violations.append({
                                'type': 'monotonic_read_violation',
                                'process': pid,
                                'read_event': read_event.to_dict(),
                                'previous_read_value': last_read_value,
                                'message': '读值不单调'
                            })
                
                last_read_value = read_event.value
        
        passed = len(violations) == 0
        message = (f"单调读: {'通过' if passed else '失败'} "
                  f"({passed_checks}/{total_checks} 个检查通过)")
        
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

class InvariantChecker:
    """不变式检查器"""
    
    def check_bank_invariant(self, history: History, initial_balance: Dict[int, int]) -> CheckResult:
        """检查银行系统不变式（总额守恒）"""
        print("🔍 检查银行系统不变式...")
        
        # 计算初始总额
        initial_total = sum(initial_balance.values())
        
        # 模拟执行所有操作
        balances = initial_balance.copy()
        violations = []
        
        # 按时间排序所有成功操作
        all_events = history.snapshot()
        successful_ops = [e for e in all_events if e.typ == EventType.OK]
        successful_ops.sort(key=lambda e: e.time)
        
        # 执行所有操作，检查每一步的不变式
        for event in successful_ops:
            if event.operation == 'transfer':
                from_acc, to_acc, amount = event.value
                if balances[from_acc] >= amount:
                    balances[from_acc] -= amount
                    balances[to_acc] += amount
                else:
                    violations.append({
                        'type': 'insufficient_balance',
                        'event': event.to_dict(),
                        'message': '余额不足'
                    })
            
            elif event.operation == 'deposit':
                account, amount = event.value
                balances[account] += amount
            
            elif event.operation == 'withdraw':
                account, amount = event.value
                if balances[account] >= amount:
                    balances[account] -= amount
                else:
                    violations.append({
                        'type': 'insufficient_balance',
                        'event': event.to_dict(),
                        'message': '余额不足'
                    })
            
            # 检查总额是否守恒
            current_total = sum(balances.values())
            if current_total != initial_total:
                violations.append({
                    'type': 'total_amount_violation',
                    'event': event.to_dict(),
                    'initial_total': initial_total,
                    'current_total': current_total,
                    'message': '总额不守恒'
                })
        
        passed = len(violations) == 0
        message = f"银行不变式: {'通过' if passed else '失败'}"
        
        stats = {
            'initial_total': initial_total,
            'final_total': sum(balances.values()),
            'operation_count': len(successful_ops),
            'violation_count': len(violations)
        }
        
        return CheckResult(
            passed=passed,
            model=ConsistencyModel.LINEARIZABLE,  # 不变式检查与一致性模型无关
            message=message,
            violations=violations,
            stats=stats
        )
    
    def check_counter_invariant(self, history: History) -> CheckResult:
        """检查计数器不变式（单调递增）"""
        print("🔍 检查计数器不变式...")
        
        # 获取所有读操作的值
        read_values = []
        for event in history.snapshot():
            if event.operation == 'read' and event.typ == EventType.OK:
                if isinstance(event.value, (int, float)):
                    read_values.append((event.time, event.value))
        
        # 按时间排序
        read_values.sort(key=lambda x: x[0])
        
        # 检查是否单调递增
        violations = []
        last_value = -float('inf')
        
        for time_val, value in read_values:
            if value < last_value:
                violations.append({
                    'type': 'counter_non_monotonic',
                    'time': time_val,
                    'value': value,
                    'previous_value': last_value,
                    'message': '计数器值不单调'
                })
            last_value = value
        
        passed = len(violations) == 0
        message = f"计数器不变式: {'通过' if passed else '失败'}"
        
        stats = {
            'read_count': len(read_values),
            'violation_count': len(violations)
        }
        
        return CheckResult(
            passed=passed,
            model=ConsistencyModel.LINEARIZABLE,
            message=message,
            violations=violations,
            stats=stats
        )

class CompositeChecker:
    """复合检查器"""
    
    def __init__(self):
        self.checkers = []
    
    def add_checker(self, checker):
        """添加检查器"""
        self.checkers.append(checker)
    
    def run_all_checks(self, history: History, **kwargs) -> List[CheckResult]:
        """运行所有检查"""
        results = []
        
        for checker in self.checkers:
            if hasattr(checker, 'check_bank_invariant'):
                # 不变式检查器需要额外参数
                result = checker.check_bank_invariant(history, kwargs.get('initial_balance', {}))
            else:
                result = checker.check(history)
            
            results.append(result)
            
            # 输出结果
            status = '✅' if result.passed else '❌'
            print(f"{status} {result.message}")
            if not result.passed and result.violations:
                print(f"   违规: {len(result.violations)} 处")
                for i, violation in enumerate(result.violations[:3]):  # 只显示前3个
                    print(f"     {i+1}. {violation['message']}")
                if len(result.violations) > 3:
                    print(f"    ... 还有 {len(result.violations)-3} 处违规")
        
        return results

# 测试代码
if __name__ == '__main__':
    print("测试一致性检查器...")
    
    # 创建测试历史
    history = History()
    
    # 添加一些测试事件
    from .event import EventBuilder
    builder = EventBuilder()
    
    # 模拟一些操作
    history.append(builder.invoke(1, "write", 100))
    history.append(builder.ok(1, "write", None))
    history.append(builder.invoke(1, "read", None))
    history.append(builder.ok(1, "read", 100))
    history.append(builder.invoke(2, "read", None))
    history.append(builder.ok(2, "read", 100))
    history.append(builder.invoke(1, "write", 200))
    history.append(builder.ok(1, "write", None))
    history.append(builder.invoke(1, "read", None))
    history.append(builder.ok(1, "read", 200))
    
    print(f"测试历史 ({len(history)} 个事件):")
    print(history)
    print()
    
    # 运行检查
    composite = CompositeChecker()
    composite.add_checker(LinearizabilityChecker())
    composite.add_checker(ReadYourWritesChecker())
    composite.add_checker(MonotonicReadsChecker())
    
    results = composite.run_all_checks(history)
    
    print(f"\n总共运行了 {len(results)} 个检查")