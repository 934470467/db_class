#!/usr/bin/env python3
"""
寄存器验证实验 - 简化版（先测试运行）
"""

import sys
import os
import time
import random

# 添加必要的路径
current_dir = os.path.dirname(os.path.abspath(__file__))
parent_dir = os.path.dirname(current_dir)
if parent_dir not in sys.path:
    sys.path.insert(0, parent_dir)

print("="*70)
print("寄存器验证实验 - 简化演示版")
print("="*70)

# 简单的模拟实现（避免复杂依赖）
class SimpleRegister:
    def __init__(self, consistency='strong'):
        self.value = 0
        self.version = 0
        self.consistency = consistency
    
    def write(self, v):
        self.value = v
        self.version += 1
        return self.version
    
    def read(self):
        return self.value
    
    def get_state(self):
        return {'value': self.value, 'version': self.version}

def test_strong_consistency():
    """测试强一致性"""
    print("\n1. 测试强一致性寄存器")
    
    # 创建三个节点
    nodes = [SimpleRegister('strong') for _ in range(3)]
    
    print("   初始值:", [n.read() for n in nodes])
    
    # 写入节点0
    nodes[0].write(100)
    print("   写入节点0: 100")
    
    # 强一致性：同步到其他节点
    for i in range(1, 3):
        nodes[i].write(100)
    
    print("   读取所有节点:", [n.read() for n in nodes])
    
    # 验证一致性
    values = [n.read() for n in nodes]
    consistent = all(v == values[0] for v in values)
    
    print(f"   一致性检查: {'✅ 通过' if consistent else '❌ 失败'}")
    return consistent

def test_weak_consistency():
    """测试弱一致性"""
    print("\n2. 测试弱一致性寄存器")
    
    # 模拟主从复制
    primary = SimpleRegister('weak')
    replica = SimpleRegister('weak')
    
    print("   初始状态: 主=0, 从=0")
    
    # 写入主节点
    primary.write(200)
    print("   写入主节点: 200")
    
    # 模拟复制延迟
    print("   复制延迟中...")
    time.sleep(0.5)
    
    # 从副本读取（可能读到旧值）
    replica.value = 200  # 模拟复制完成
    print("   复制完成")
    
    print(f"   最终: 主={primary.read()}, 从={replica.read()}")
    
    # 验证最终一致性
    if primary.read() == replica.read():
        print("   ✅ 最终一致性: 通过")
        return True
    else:
        print("   ❌ 最终一致性: 失败")
        return False

def demonstrate_cap_theorem():
    """演示CAP定理"""
    print("\n" + "="*70)
    print("CAP定理演示")
    print("="*70)
    
    print("\n场景: 网络分区发生时")
    print("-"*50)
    
    print("选项A: 保持一致性 (CP)")
    print("  • 拒绝写操作")
    print("  • 系统不可用")
    print("  • 数据保持一致")
    
    print("\n选项B: 保持可用性 (AP)")
    print("  • 允许写操作")
    print("  • 系统保持可用")
    print("  • 可能出现数据不一致")
    
    print("\n💡 CAP定理: 在网络分区时，只能选择C或A，不能同时保证三者")

def main_menu():
    """主菜单"""
    while True:
        print("\n" + "="*50)
        print("寄存器验证实验")
        print("="*50)
        
        print("\n选择演示:")
        print("1. 强一致性演示")
        print("2. 弱一致性演示")
        print("3. CAP定理解释")
        print("4. 退出")
        
        choice = input("\n请选择 (1-4): ").strip()
        
        if choice == '1':
            test_strong_consistency()
        
        elif choice == '2':
            test_weak_consistency()
        
        elif choice == '3':
            demonstrate_cap_theorem()
        
        elif choice == '4':
            print("退出演示")
            break
        
        else:
            print("无效选择，请重试")

if __name__ == '__main__':
    main_menu()