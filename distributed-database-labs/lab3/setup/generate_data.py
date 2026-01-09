#!/usr/bin/env python3
"""
实验三：测试数据生成脚本（XAMPP版本）
专门适配XAMPP的MariaDB（无密码root）
"""

import pymysql
import random
import time
from datetime import datetime, timedelta
import sys

def generate_test_data(
    host='localhost',        # XAMPP默认
    port=3306,               # XAMPP默认
    user='root',             # XAMPP默认
    password='',             # XAMPP默认无密码
    database='distributed_join_lab',
    # 数据规模参数（可调整）
    n_tenants=30,           # 租户数量（原100，减少为30加快测试）
    users_per_tenant=100,   # 每个租户用户数（原200）
    orders_per_tenant=300,  # 每个租户订单数（原1000）
    gold_ratio=0.2          # 金牌用户比例
):
    """
    生成测试数据并导入数据库
    返回：(是否成功, 数据统计)
    """
    
    print("="*60)
    print("实验三：分布式JOIN测试数据生成")
    print("="*60)
    print(f"目标数据库: {database}")
    print(f"数据规模: {n_tenants}租户 × {users_per_tenant}用户 × {orders_per_tenant}订单")
    print(f"预计数据量: {n_tenants*users_per_tenant:,} 用户 + {n_tenants*orders_per_tenant:,} 订单")
    print("="*60)
    
    # 记录开始时间
    start_time = time.time()
    
    try:
        # 连接到数据库
        print("🔗 连接数据库...")
        conn = pymysql.connect(
            host=host,
            port=port,
            user=user,
            password=password,
            database=database,
            charset='utf8mb4',
            cursorclass=pymysql.cursors.DictCursor
        )
        cursor = conn.cursor()
        print("✅ 数据库连接成功")
        
        # 检查表是否存在（可选）
        cursor.execute("SHOW TABLES LIKE 'users'")
        users_exists = cursor.fetchone()
        
        cursor.execute("SHOW TABLES LIKE 'orders'")
        orders_exists = cursor.fetchone()
        
        if users_exists and orders_exists:
            print("📊 表已存在，确认是否清空数据...")
            confirm = input("是否清空现有数据？ (y/n): ").lower()
            if confirm == 'y':
                cursor.execute("TRUNCATE TABLE users")
                cursor.execute("TRUNCATE TABLE orders")
                conn.commit()
                print("✅ 数据已清空")
            else:
                print("⚠️  保留现有数据，继续添加新数据")
        else:
            print("⚠️  表不存在，请先在DBeaver中执行 database_setup.sql")
            return False, None
        
        # ========== 生成用户数据 ==========
        print(f"\n👥 生成用户数据 ({n_tenants}租户 × {users_per_tenant}用户)...")
        users_data = []
        
        for t in range(n_tenants):
            for u in range(users_per_tenant):
                rand = random.random()
                if rand < gold_ratio:
                    tier = 'gold'
                elif rand < 0.5:
                    tier = 'silver'
                else:
                    tier = 'bronze'
                users_data.append((t, u, tier))
        
        # 批量插入用户数据
        print(f"📥 插入 {len(users_data):,} 条用户记录...")
        user_batch_size = 1000
        for i in range(0, len(users_data), user_batch_size):
            batch = users_data[i:i+user_batch_size]
            cursor.executemany(
                'INSERT INTO users (tenant_id, user_id, tier) VALUES (%s, %s, %s)',
                batch
            )
            conn.commit()
            if (i // user_batch_size) % 10 == 0:
                print(f"  进度: {min(i+user_batch_size, len(users_data)):,}/{len(users_data):,}")
        
        # ========== 生成订单数据 ==========
        print(f"\n🛒 生成订单数据 ({n_tenants}租户 × {orders_per_tenant}订单)...")
        orders_data = []
        base_time = datetime.now() - timedelta(days=60)
        
        for t in range(n_tenants):
            for _ in range(orders_per_tenant):
                u = random.randint(0, users_per_tenant - 1)
                amount = round(random.uniform(10, 500), 2)
                order_time = base_time + timedelta(
                    days=random.randint(0, 59),
                    hours=random.randint(0, 23),
                    minutes=random.randint(0, 59)
                )
                orders_data.append((t, u, amount, order_time))
        
        # 批量插入订单数据
        print(f"📥 插入 {len(orders_data):,} 条订单记录...")
        order_batch_size = 1000
        for i in range(0, len(orders_data), order_batch_size):
            batch = orders_data[i:i+order_batch_size]
            cursor.executemany(
                '''INSERT INTO orders (tenant_id, user_id, amount, order_time) 
                   VALUES (%s, %s, %s, %s)''',
                batch
            )
            conn.commit()
            if (i // order_batch_size) % 10 == 0:
                print(f"  进度: {min(i+order_batch_size, len(orders_data)):,}/{len(orders_data):,}")
        
        # ========== 数据统计 ==========
        print("\n📊 数据统计...")
        
        # 用户统计
        cursor.execute("SELECT COUNT(*) as count FROM users")
        user_count = cursor.fetchone()['count']
        
        cursor.execute("SELECT tier, COUNT(*) as count FROM users GROUP BY tier ORDER BY count DESC")
        tier_stats = cursor.fetchall()
        
        # 订单统计
        cursor.execute("SELECT COUNT(*) as count FROM orders")
        order_count = cursor.fetchone()['count']
        
        cursor.execute("SELECT SUM(amount) as total, AVG(amount) as avg, MIN(amount) as min, MAX(amount) as max FROM orders")
        order_amount_stats = cursor.fetchone()
        
        # 计算执行时间
        elapsed_time = time.time() - start_time
        
        # 整理统计信息
        stats = {
            'users': user_count,
            'orders': order_count,
            'tier_distribution': tier_stats,
            'amount_stats': order_amount_stats,
            'elapsed_time': elapsed_time
        }
        
        # 输出统计结果
        print(f"\n✅ 数据生成完成！用时: {elapsed_time:.1f}秒")
        print(f"📈 生成统计:")
        print(f"   用户总数: {user_count:,}")
        print(f"   订单总数: {order_count:,}")
        print(f"   订单总额: ¥{order_amount_stats['total']:,.2f}")
        print(f"   平均订单金额: ¥{order_amount_stats['avg']:,.2f}")
        
        print("   用户等级分布:")
        for stat in tier_stats:
            percentage = stat['count'] / user_count * 100
            print(f"     {stat['tier']}: {stat['count']:,} ({percentage:.1f}%)")
        
        # 验证JOIN查询
        print(f"\n🔍 验证数据正确性...")
        cursor.execute('''
        SELECT u.tier, COUNT(DISTINCT u.tenant_id) as tenants, 
               COUNT(DISTINCT u.user_id) as users,
               COUNT(o.order_id) as orders,
               SUM(o.amount) as total_amount
        FROM users u
        LEFT JOIN orders o ON u.tenant_id = o.tenant_id AND u.user_id = o.user_id
        GROUP BY u.tier
        ORDER BY total_amount DESC
        ''')
        
        join_stats = cursor.fetchall()
        print("   JOIN查询结果:")
        for stat in join_stats:
            if stat['total_amount']:
                print(f"     {stat['tier']}: {stat['tenants']}租户, {stat['users']}用户, "
                      f"{stat['orders']:,}订单, ¥{stat['total_amount']:,.2f}")
            else:
                print(f"     {stat['tier']}: {stat['tenants']}租户, {stat['users']}用户")
        
        cursor.close()
        conn.close()
        
        print("\n" + "="*60)
        print("🎉 数据准备完成！")
        print("下一步: 运行 src/distributed_join.py 进行实验")
        print("="*60)
        
        return True, stats
        
    except pymysql.Error as e:
        print(f"❌ 数据库错误: {e}")
        return False, None
    except Exception as e:
        print(f"❌ 生成数据时出错: {e}")
        import traceback
        traceback.print_exc()
        return False, None

def main():
    """主函数"""
    print("实验三测试数据生成工具")
    print("="*50)
    
    # 显示配置
    config = {
        'host': 'localhost',
        'port': 3306,
        'user': 'root',
        'password': '',      # XAMPP默认无密码
        'database': 'distributed_join_lab'
    }
    
    print("当前配置:")
    for key, value in config.items():
        if key == 'password':
            print(f"  {key}: {'(空密码)' if value == '' else '***'}")
        else:
            print(f"  {key}: {value}")
    
    print("\n数据规模:")
    print("  租户数: 30 (为加快测试)")
    print("  每租户用户: 100")
    print("  每租户订单: 300")
    print("  预计总数据量: 3,000用户 + 9,000订单")
    
    # 确认执行
    confirm = input("\n是否开始生成数据？ (y/n): ").lower()
    if confirm != 'y':
        print("取消操作")
        return
    
    # 执行数据生成
    success, stats = generate_test_data(**config)
    
    if success:
        print("\n📋 数据文件信息:")
        print("  数据库: distributed_join_lab")
        print("  表: users, orders")
        print("  可在DBeaver中查看数据")
    else:
        print("\n❌ 数据生成失败")
        print("请检查:")
        print("1. XAMPP MySQL是否运行")
        print("2. 数据库 distributed_join_lab 是否存在")
        print("3. 表结构是否正确 (执行 database_setup.sql)")

if __name__ == '__main__':
    main()