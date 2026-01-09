#!/usr/bin/env python3
"""
实验四主运行脚本 - 修正版
"""

import sys
import os

# 添加src目录到Python路径
current_dir = os.path.dirname(os.path.abspath(__file__))
src_dir = os.path.join(current_dir, 'src')
if src_dir not in sys.path:
    sys.path.insert(0, src_dir)

def main():
    print("分布式系统验证实验")
    print("="*50)
    
    while True:
        print("\n选择实验场景:")
        print("1. 寄存器验证实验")
        print("2. 计数器验证实验")
        print("3. 银行系统验证实验")
        print("4. 运行所有实验")
        print("5. 退出")
        
        choice = input("\n请选择 (1-5): ").strip()
        
        if choice == '1':
            try:
                from experiments.exp_register import interactive_experiment
                interactive_experiment()
            except ImportError as e:
                print(f"导入失败: {e}")
                print("请确保已创建所有文件")
        
        elif choice == '2':
            try:
                from experiments.exp_counter import interactive_counter_experiment
                interactive_counter_experiment()
            except ImportError as e:
                print(f"导入失败: {e}")
                print("请先完成实验文件创建")
        
        elif choice == '3':
            print("银行系统实验需要单独实现")
            print("建议先完成寄存器实验")
        
        elif choice == '4':
            print("运行所有实验...")
            
            try:
                from experiments.exp_register import compare_consistency_models
                from experiments.exp_counter import demonstrate_crdt_properties
                
                print("\n" + "="*50)
                print("1. 寄存器实验")
                print("="*50)
                compare_consistency_models()
                
                print("\n" + "="*50)
                print("2. 计数器实验")
                print("="*50)
                demonstrate_crdt_properties()
                
                print("\n" + "="*50)
                print("所有实验完成！")
                print("="*50)
                
            except ImportError as e:
                print(f"导入失败: {e}")
                print("请先创建实验文件")
        
        elif choice == '5':
            print("退出实验程序")
            break
        
        else:
            print("无效选择，请重试")

if __name__ == '__main__':
    main()