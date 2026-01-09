#!/usr/bin/env python3
"""
XAMPP MySQL连接测试脚本
确认数据库连接正常
"""

import pymysql
import sys

def test_xampp_connection():
    """测试XAMPP MySQL连接"""
    print("🔍 测试XAMPP MySQL连接")
    print("="*50)
    
    # XAMPP默认配置
    config = {
        'host': 'localhost',
        'port': 3306,
        'user': 'root',
        'password': '',      # XAMPP默认无密码
        'charset': 'utf8mb4'
    }
    
    try:
        # 尝试连接
        print(f"尝试连接: {config['user']}@{config['host']}:{config['port']}")
        conn = pymysql.connect(**config)
        cursor = conn.cursor()
        
        # 测试基本查询
        cursor.execute("SELECT VERSION()")
        version = cursor.fetchone()[0]
        print(f"✅ 连接成功！数据库版本: {version}")
        
        # 查看所有数据库
        cursor.execute("SHOW DATABASES")
        databases = [db[0] for db in cursor.fetchall()]
        print(f"📁 现有数据库 ({len(databases)}个):")
        for db in databases:
            print(f"  - {db}")
        
        # 检查实验数据库
        target_db = 'distributed_join_lab'
        if target_db in databases:
            print(f"✅ 实验数据库 '{target_db}' 已存在")
        else:
            print(f"⚠️  实验数据库 '{target_db}' 不存在，需要创建")
            create = input("是否创建数据库？ (y/n): ").lower()
            if create == 'y':
                cursor.execute(f"CREATE DATABASE {target_db}")
                conn.commit()
                print(f"✅ 数据库 '{target_db}' 创建成功")
        
        cursor.close()
        conn.close()
        return True
        
    except pymysql.Error as e:
        print(f"❌ 连接失败: {e}")
        print("\n可能原因和解决方案:")
        print("1. XAMPP MySQL未启动 → 打开XAMPP控制面板，启动MySQL")
        print("2. 端口被占用 → 检查3306端口: netstat -ano | findstr :3306")
        print("3. 防火墙阻止 → 暂时关闭防火墙测试")
        return False

def test_with_database():
    """测试连接到具体数据库"""
    print("\n" + "="*50)
    print("测试连接到 distributed_join_lab 数据库")
    print("="*50)
    
    try:
        conn = pymysql.connect(
            host='localhost',
            port=3306,
            user='root',
            password='',
            database='distributed_join_lab',  # 直接连接目标数据库
            charset='utf8mb4'
        )
        cursor = conn.cursor()
        
        print("✅ 成功连接到 distributed_join_lab")
        
        # 查看表
        cursor.execute("SHOW TABLES")
        tables = cursor.fetchall()
        
        if tables:
            print(f"📊 现有表 ({len(tables)}个):")
            for table in tables:
                print(f"  - {table[0]}")
        else:
            print("📭 数据库为空，没有表")
        
        cursor.close()
        conn.close()
        return True
        
    except pymysql.Error as e:
        print(f"❌ 连接失败: {e}")
        return False

if __name__ == '__main__':
    # 第一步：测试基本连接
    if test_xampp_connection():
        # 第二步：测试具体数据库连接
        test_with_database()
        
        print("\n" + "="*50)
        print("✅ 连接测试完成！")
        print("下一步:")
        print("1. 在DBeaver中执行 setup/database_setup.sql")
        print("2. 运行 python setup/generate_data.py")
    else:
        print("\n❌ 请先解决连接问题")
        sys.exit(1)