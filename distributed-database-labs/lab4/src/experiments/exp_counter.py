#!/usr/bin/env python3
"""
计数器验证实验
验证基于CRDT的分布式计数器
"""

import time
from typing import Dict

from ..framework.event import History
from ..framework.generator import WorkloadConfig, CounterWorkloadGenerator
from ..framework.nemesis import FaultConfig, FaultType, Nemesis
from ..framework.checker import (
    CompositeChecker, 
    ReadYourWritesChecker,
    MonotonicReadsChecker
)
from ..framework.checker import InvariantChecker
from ..scenarios.counter import CounterSystem, CounterConfig

def run_counter_experiment(consistency: str = 'eventual', with_faults: bool = True):
    """运行计数器实验"""
    print("="*70)
    print(f"计数器验证实验: {consistency.upper()}一致性" + 
          (" (带故障注入)" if with_faults else ""))
    print("="*70)
    
    # 创建历史记录器
    history = History()
    
    # 配置计数器系统
    config = CounterConfig(
        consistency=consistency,
        sync_interval_ms=50 if consistency == 'eventual' else 20
    )
    counter_system = CounterSystem(n_nodes=3, config=config)
    
    # 配置工作负载
    workload_config = WorkloadConfig(
        duration=12.0,      # 运行12秒
        n_processes=4,      # 4个并发客户端
        ops_per_second=40,  # 每秒40个操作
        value_range=10      # 增量范围1-10
    )
    
    # 创建工作负载生成器
    generator = CounterWorkloadGenerator(workload_config, counter_system)
    
    # 配置故障注入器
    nemesis = None
    if with_faults:
        # 计数器系统：主要测试网络分区
        fault_config = FaultConfig(
            fault_type=FaultType.PARTITION,
            duration=4.0,
            interval=8.0,
            severity=0.7,
            target_nodes=[0, 1]  # 影响节点0和1
        )
        nemesis = Nemesis(fault_config)
    
    # 记录初始状态
    initial_state = counter_system.get_state()
    print(f"初始状态: {initial_state['values']}")
    
    # 启动故障注入器
    if nemesis:
        print("🔧 启动故障注入器...")
        nemesis.start()
    
    # 运行工作负载
    print("🚀 开始运行工作负载...")
    start_time = time.time()
    total_ops = generator.run(history)
    end_time = time.time()
    
    # 停止故障注入器
    if nemesis:
        nemesis.stop()
    
    # 停止计数器系统
    counter_system.stop()
    
    # 获取最终状态
    final_state = counter_system.get_state()
    
    # 输出实验统计
    print("\n📊 实验统计:")
    print(f"   运行时间: {end_time - start_time:.2f}秒")
    print(f"   总操作数: {total_ops}")
    print(f"   历史记录: {len(history)} 个事件")
    print(f"   最终值: {final_state['values']}")
    print(f"   是否一致: {final_state['consistent']}")
    
    # 运行一致性检查
    print("\n🔍 运行一致性检查...")
    
    checker = CompositeChecker()
    
    # 计数器特定检查
    if consistency == 'eventual':
        # CRDT计数器：检查会话保证
        checker.add_checker(ReadYourWritesChecker())
        checker.add_checker(MonotonicReadsChecker())
    
    # 不变式检查
    invariant_checker = InvariantChecker()
    checker.add_checker(invariant_checker)
    
    # 运行检查
    results = checker.run_all_checks(history)
    
    # 特别检查计数器不变式
    print("\n🔧 检查计数器不变式...")
    counter_invariant_result = invariant_checker.check_counter_invariant(history)
    
    if counter_invariant_result.passed:
        print("✅ 计数器不变式检查通过: 值单调递增")
    else:
        print(f"❌ 计数器不变式检查失败: {len(counter_invariant_result.violations)} 处违规")
        for violation in counter_invariant_result.violations[:3]:
            print(f"   - {violation['message']}")
    
    # 输出CRDT特定信息
    if consistency == 'eventual':
        print("\n📈 CRDT计数器详情:")
        for i in range(3):
            state = counter_system.get_state(i)
            if 'per_node' in state:
                print(f"   节点{i}: 总值={state['total_value']}, "
                      f"分节点计数={state['per_node']}")
    
    # 总结
    print("\n" + "="*70)
    print("🎯 实验总结")
    print("="*70)
    
    # 检查所有结果
    all_passed = all(result.passed for result in results) and counter_invariant_result.passed
    
    if all_passed:
        print("✅ 所有检查通过!")
        
        if consistency == 'eventual':
            print("   CRDT计数器在网络分区下仍能保持最终一致性")
            print("   所有节点最终收敛到相同值")
        else:
            print("   强一致性计数器保证全局一致性")
    else:
        print("❌ 发现违规!")
        
        # 输出具体问题
        for result in results:
            if not result.passed:
                print(f"   - {result.model.value if hasattr(result, 'model') else '不变式'}: "
                      f"{len(result.violations)} 处违规")
        
        if not counter_invariant_result.passed:
            print(f"   - 计数器不变式: {len(counter_invariant_result.violations)} 处违规")
    
    print(f"\n💡 观察:")
    if consistency == 'eventual':
        print("   • CRDT计数器允许网络分区期间继续操作")
        print("   • 使用G-Counter，操作可交换可结合")
        print("   • 最终所有副本通过merge操作收敛")
        print("   • 适合需要高可用性的计数场景")
    else:
        print("   • 强一致性计数器需要节点间协调")
        print("   • 网络分区时可能不可用")
        print("   • 但保证严格的全局顺序")
    
    return all_passed, results, final_state

def demonstrate_crdt_properties():
    """演示CRDT属性"""
    print("="*70)
    print("CRDT计数器属性演示")
    print("="*70)
    
    # 创建CRDT计数器系统
    config = CounterConfig(consistency='eventual', sync_interval_ms=100)
    system = CounterSystem(n_nodes=3, config=config)
    
    print("1. 初始状态:")
    state = system.get_state()
    print(f"   各节点值: {state['values']}")
    
    print("\n2. 模拟网络分区:")
    print("   断开节点0与节点1、2的连接")
    system.set_partition(0, 1, False)
    system.set_partition(0, 2, False)
    
    print("\n3. 分区期间操作:")
    print("   节点0: increment(5)")
    system.increment(0, 5)
    print("   节点1: increment(3)")
    system.increment(1, 3)
    print("   节点2: increment(2)")
    system.increment(2, 2)
    
    print("\n   分区状态下各节点值:")
    for i in range(3):
        value = system.read(i)
        state = system.get_state(i)
        if 'per_node' in state:
            print(f"   节点{i}: {value}, 详细: {state['per_node']}")
        else:
            print(f"   节点{i}: {value}")
    
    print("\n4. 恢复网络:")
    print("   恢复所有连接")
    system.set_partition(0, 1, True)
    system.set_partition(0, 2, True)
    
    print("\n5. 等待同步...")
    time.sleep(0.5)
    
    print("\n   同步后各节点值:")
    for i in range(3):
        value = system.read(i)
        print(f"   节点{i}: {value}")
    
    # 强制同步并检查
    for i in range(3):
        system.force_sync(i)
    
    final_state = system.get_state()
    print(f"\n   最终一致: {final_state['consistent']}")
    print(f"   最终值: {final_state['values']}")
    
    system.stop()
    
    print("\n💡 CRDT关键属性:")
    print("   • 交换律: increment操作的顺序不影响最终结果")
    print("   • 结合律: 多个操作可以任意分组合并")
    print("   • 幂等性: 重复合并相同操作不改变状态")
    print("   • 最终一致性: 所有副本最终收敛")

def interactive_counter_experiment():
    """交互式计数器实验"""
    print("分布式计数器验证实验")
    print("="*50)
    
    while True:
        print("\n选择实验:")
        print("1. 强一致性计数器测试")
        print("2. CRDT最终一致性计数器测试")
        print("3. 演示CRDT属性")
        print("4. 对比测试")
        print("5. 退出")
        
        choice = input("\n请选择 (1-5): ").strip()
        
        if choice == '1':
            print("\n强一致性计数器:")
            print("  1. 无故障测试")
            print("  2. 带网络分区测试")
            sub_choice = input("  请选择 (1-2): ").strip()
            
            if sub_choice == '1':
                run_counter_experiment('strong', False)
            elif sub_choice == '2':
                run_counter_experiment('strong', True)
        
        elif choice == '2':
            print("\nCRDT计数器:")
            print("  1. 基本功能测试")
            print("  2. 网络分区恢复测试")
            sub_choice = input("  请选择 (1-2): ").strip()
            
            if sub_choice == '1':
                run_counter_experiment('eventual', False)
            elif sub_choice == '2':
                run_counter_experiment('eventual', True)
        
        elif choice == '3':
            demonstrate_crdt_properties()
        
        elif choice == '4':
            print("\n对比测试:")
            print("  运行两种一致性模型的完整测试...")
            
            print("\n" + "="*50)
            print("强一致性计数器:")
            run_counter_experiment('strong', True)
            
            print("\n" + "="*50)
            print("CRDT计数器:")
            run_counter_experiment('eventual', True)
        
        elif choice == '5':
            print("退出实验")
            break
        
        else:
            print("无效选择，请重试")

if __name__ == '__main__':
    interactive_counter_experiment()