#!/usr/bin/env python3
"""
实验四启动脚本 - 简化版
"""

import sys
import os

# 添加当前目录到Python路径
sys.path.insert(0, os.path.dirname(__file__))

def main():
    print("分布式系统验证实验 - 简化版")
    print("="*50)
    
    print("\n选择实验:")
    print("1. 寄存器实验 (强一致性 vs 弱一致性)")
    print("2. 计数器实验 (CRDT演示)")
    print("3. 退出")
    
    choice = input("\n请选择 (1-3): ").strip()
    
    if choice == '1':
        run_register_experiment()
    elif choice == '2':
        run_counter_experiment()
    elif choice == '3':
        print("退出")
        return
    else:
        print("无效选择")

def run_register_experiment():
    """运行寄存器实验（简化版）"""
    print("\n" + "="*50)
    print("寄存器验证实验 - 简化版")
    print("="*50)
    
    # 这里先创建简单的测试
    print("1. 创建简单的寄存器系统...")
    
    # 直接在这里实现，避免导入问题
    class SimpleRegister:
        def __init__(self, value=0):
            self.value = value
        
        def read(self):
            return self.value
        
        def write(self, v):
            self.value = v
    
    # 测试强一致性
    print("\n测试强一致性寄存器:")
    reg1 = SimpleRegister(0)
    reg1.write(100)
    print(f"  写入: 100")
    print(f"  读取: {reg1.read()}")
    
    # 测试弱一致性（有复制延迟）
    print("\n测试弱一致性寄存器（有复制延迟）:")
    class WeakRegister:
        def __init__(self):
            self.primary = 0
            self.replica = 0
            self.replication_delay = True
        
        def write(self, v):
            self.primary = v
            print(f"  写入主副本: {v}")
            # 模拟异步复制
            if not self.replication_delay:
                self.replica = v
        
        def read(self):
            if self.replication_delay:
                print(f"  从副本读取（可能旧值）: {self.replica}")
                return self.replica
            else:
                print(f"  从主副本读取: {self.primary}")
                return self.primary
    
    reg2 = WeakRegister()
    reg2.write(200)
    print(f"  立即读取: {reg2.read()} (可能读到旧值0)")
    
    # 模拟复制完成
    print("\n模拟复制完成...")
    reg2.replication_delay = False
    reg2.replica = 200
    print(f"  复制后读取: {reg2.read()}")
    
    print("\n💡 观察:")
    print("  • 强一致性: 总是读到最新值")
    print("  • 弱一致性: 可能读到旧值，但最终一致")
    print("  • 网络延迟影响数据新鲜度")

def run_counter_experiment():
    """运行计数器实验（简化版）"""
    print("\n" + "="*50)
    print("CRDT计数器实验 - 简化版")
    print("="*50)
    
    print("演示CRDT计数器的关键属性:")
    print()
    
    # 模拟分布式计数器
    print("1. 模拟3个节点的分布式计数器:")
    
    counters = [0, 0, 0]  # 三个节点
    
    print(f"   初始状态: {counters}")
    print(f"   总计数: {sum(counters)}")
    
    # 模拟操作
    print("\n2. 各节点独立增加计数:")
    counters[0] += 5
    counters[1] += 3
    counters[2] += 2
    
    print(f"   节点0增加5: {counters}")
    print(f"   节点1增加3: {counters}")
    print(f"   节点2增加2: {counters}")
    print(f"   分区状态总计数: {sum(counters)} (不一致)")
    
    # 模拟同步
    print("\n3. 模拟网络恢复和同步:")
    total = sum(counters)
    # 同步后所有节点知道总数
    counters = [total, total, total]
    
    print(f"   同步后状态: {counters}")
    print(f"   最终总计数: {sum(counters)}")
    print(f"   是否一致: {all(c == total for c in counters)}")
    
    # 演示CRDT属性
    print("\n4. CRDT关键属性演示:")
    print("   a) 交换律: 5 + 3 + 2 = 2 + 5 + 3 = 3 + 2 + 5")
    print("   b) 结合律: (5 + 3) + 2 = 5 + (3 + 2)")
    print("   c) 最终一致性: 所有节点最终值相同")
    
    print("\n💡 结论:")
    print("  • CRDT计数器在网络分区期间仍可工作")
    print("  • 操作满足交换律和结合律")
    print("  • 最终所有节点收敛到相同值")
    print("  • 适合需要高可用性的场景")

if __name__ == '__main__':
    main()