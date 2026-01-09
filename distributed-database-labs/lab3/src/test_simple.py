#!/usr/bin/env python3
"""
简化测试脚本 - 验证基本功能
"""

import pymysql

def test_basic_queries():
    """测试基本查询功能"""
    
    config = {
        'host': 'localhost',
        'port': 3306,
        'user': 'root',
        'password': '',
        'database': 'distributed_join_lab',
        'charset': 'utf8mb4'
    }
    
    print("🔍 测试基本查询...")
    
    try:
        conn = pymysql.connect(**config)
        cursor = conn.cursor()
        
        # 1. 测试用户表
        print("1. 测试用户表查询...")
        cursor.execute("SELECT tier, COUNT(*) FROM users GROUP BY tier")
        tiers = cursor.fetchall()
        print("   用户等级分布:")
        for tier, count in tiers:
            print(f"     {tier}: {count}用户")
        
        # 2. 测试订单表
        print("\n2. 测试订单表查询...")
        cursor.execute("SELECT COUNT(*), SUM(amount) FROM orders")
        count, total = cursor.fetchone()
        print(f"   订单总数: {count}")
        print(f"   订单总额: {total:.2f}")
        
        # 3. 测试JOIN查询
        print("\n3. 测试JOIN查询...")
        sql = """
        SELECT u.tier, COUNT(DISTINCT o.order_id) as orders, 
               SUM(o.amount) as total
        FROM users u
        LEFT JOIN orders o ON u.tenant_id = o.tenant_id AND u.user_id = o.user_id
        GROUP BY u.tier
        ORDER BY total DESC
        """
        
        cursor.execute(sql)
        join_results = cursor.fetchall()
        
        print("   JOIN查询结果:")
        for tier, orders, total in join_results:
            if total:
                print(f"     {tier}: {orders}订单, ¥{total:.2f}")
            else:
                print(f"     {tier}: {orders}订单")
        
        # 4. 测试实验查询
        print("\n4. 测试实验查询（金牌用户订单总额）...")
        sql = """
        SELECT o.tenant_id, SUM(o.amount) as total_amount
        FROM orders o 
        JOIN users u ON o.tenant_id = u.tenant_id AND o.user_id = u.user_id
        WHERE u.tier = 'gold'
        GROUP BY o.tenant_id
        ORDER BY total_amount DESC
        LIMIT 5
        """
        
        cursor.execute(sql)
        top_tenants = cursor.fetchall()
        
        print("   金牌用户订单最多的5个租户:")
        for tenant_id, amount in top_tenants:
            print(f"     租户{tenant_id}: ¥{amount:.2f}")
        
        cursor.close()
        conn.close()
        
        print("\n✅ 所有测试通过！")
        
    except Exception as e:
        print(f"❌ 测试失败: {e}")
        import traceback
        traceback.print_exc()

if __name__ == '__main__':
    test_basic_queries()