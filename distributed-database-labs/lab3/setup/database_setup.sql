-- 实验三：分布式JOIN策略对比 - 建表脚本（Db2兼容版）
-- 删除已存在的表
DROP TABLE orders;
DROP TABLE users;

-- 创建用户表（简化版）
CREATE TABLE users (
    tenant_id INT NOT NULL,
    user_id INT NOT NULL,
    tier VARCHAR(20) NOT NULL,
    PRIMARY KEY (tenant_id, user_id)
);

-- 创建订单表（简化版）  
CREATE TABLE orders (
    order_id INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    tenant_id INT NOT NULL,
    user_id INT NOT NULL,
    amount DECIMAL(10,2) NOT NULL,
    order_time TIMESTAMP NOT NULL
);

-- 创建索引
CREATE INDEX idx_users_tenant_tier ON users (tenant_id, tier);
CREATE INDEX idx_orders_tenant_user ON orders (tenant_id, user_id);
CREATE INDEX idx_orders_tenant ON orders (tenant_id);