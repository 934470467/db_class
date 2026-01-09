# 实验三：分布式JOIN策略对比

## 实验目的
理解分布式数据库中的JOIN操作实现策略，通过实现和对比三种不同的分布式JOIN方法（本地化JOIN、广播JOIN和重分区JOIN），掌握各策略的适用场景、性能特点和代价权衡。

## 环境要求
- Python 3.7+
- MySQL 8.0+ 或 TiDB
- pymysql 库

## 实验步骤

### 1. 安装依赖
```bash
pip install -r requirements.txt