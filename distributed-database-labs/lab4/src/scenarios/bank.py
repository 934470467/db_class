#!/usr/bin/env python3
"""
银行转账场景实现
验证分布式事务和一致性
"""

import threading
import time
import uuid
from typing import Dict, List, Tuple, Optional, Set
from dataclasses import dataclass
from collections import defaultdict

@dataclass
class BankConfig:
    """银行系统配置"""
    consistency: str = 'strong'      # 'strong' 或 'weak'
    n_accounts: int = 10            # 账户数量
    initial_balance: int = 1000     # 初始余额
    transfer_timeout_ms: float = 5000  # 转账超时时间

class Account:
    """银行账户"""
    
    def __init__(self, account_id: int, initial_balance: int = 1000):
        self.account_id = account_id
        self.balance = initial_balance
        self.lock = threading.Lock()
        self.transaction_history = []  # 交易历史
    
    def deposit(self, amount: int, transaction_id: str = None) -> bool:
        """存款"""
        if amount <= 0:
            return False
        
        with self.lock:
            self.balance += amount
            if transaction_id:
                self.transaction_history.append({
                    'tx_id': transaction_id,
                    'type': 'deposit',
                    'amount': amount,
                    'balance_after': self.balance,
                    'time': time.time()
                })
            return True
    
    def withdraw(self, amount: int, transaction_id: str = None) -> bool:
        """取款"""
        if amount <= 0:
            return False
        
        with self.lock:
            if self.balance >= amount:
                self.balance -= amount
                if transaction_id:
                    self.transaction_history.append({
                        'tx_id': transaction_id,
                        'type': 'withdraw',
                        'amount': amount,
                        'balance_after': self.balance,
                        'time': time.time()
                    })
                return True
            return False
    
    def get_balance(self) -> int:
        """查询余额"""
        with self.lock:
            return self.balance
    
    def get_history(self) -> List[Dict]:
        """获取交易历史"""
        with self.lock:
            return self.transaction_history.copy()

class StrongConsistencyBank:
    """强一致性银行系统（基于2PC）"""
    
    def __init__(self, node_id: int, config: BankConfig):
        self.node_id = node_id
        self.config = config
        
        # 账户管理
        self.accounts = {
            i: Account(i, config.initial_balance)
            for i in range(config.n_accounts)
        }
        
        # 事务管理器
        self.transactions: Dict[str, Dict] = {}
        self.transaction_lock = threading.Lock()
        
        # 与其他节点的协调
        self.prepare_votes: Dict[str, Dict[int, bool]] = {}
    
    def transfer(self, from_account: int, to_account: int, amount: int) -> Tuple[bool, str]:
        """转账（两阶段提交）"""
        if amount <= 0:
            return False, "转账金额必须大于0"
        
        if from_account == to_account:
            return False, "不能向自己转账"
        
        # 生成事务ID
        transaction_id = f"tx_{uuid.uuid4()}"
        
        # 第一阶段：准备阶段
        prepare_result = self._prepare_transfer(
            transaction_id, from_account, to_account, amount
        )
        
        if not prepare_result:
            # 准备失败，回滚
            self._rollback_transaction(transaction_id)
            return False, "转账准备失败"
        
        # 第二阶段：提交阶段
        commit_result = self._commit_transaction(transaction_id)
        
        if not commit_result:
            # 提交失败，回滚
            self._rollback_transaction(transaction_id)
            return False, "转账提交失败"
        
        return True, transaction_id
    
    def _prepare_transfer(self, tx_id: str, from_acc: int, to_acc: int, amount: int) -> bool:
        """准备阶段"""
        with self.transaction_lock:
            # 检查账户是否存在
            if from_acc not in self.accounts or to_acc not in self.accounts:
                return False
            
            # 检查余额是否足够
            from_balance = self.accounts[from_acc].get_balance()
            if from_balance < amount:
                return False
            
            # 记录事务状态
            self.transactions[tx_id] = {
                'state': 'prepared',
                'from_account': from_acc,
                'to_account': to_acc,
                'amount': amount,
                'timestamp': time.time(),
                'participants': [self.node_id]  # 这里简化，实际会有多个节点
            }
            
            # 在实际分布式系统中，这里会向其他节点发送prepare请求
            # 并等待所有节点的投票
            
            return True
    
    def _commit_transaction(self, tx_id: str) -> bool:
        """提交事务"""
        with self.transaction_lock:
            if tx_id not in self.transactions:
                return False
            
            tx = self.transactions[tx_id]
            
            # 执行转账
            from_acc = self.accounts[tx['from_account']]
            to_acc = self.accounts[tx['to_account']]
            
            # 取款
            if not from_acc.withdraw(tx['amount'], tx_id):
                return False
            
            # 存款
            if not to_acc.deposit(tx['amount'], tx_id):
                # 取款成功但存款失败，需要回滚取款
                from_acc.deposit(tx['amount'])  # 退回
                return False
            
            # 更新事务状态
            tx['state'] = 'committed'
            tx['commit_time'] = time.time()
            
            return True
    
    def _rollback_transaction(self, tx_id: str):
        """回滚事务"""
        with self.transaction_lock:
            if tx_id in self.transactions:
                self.transactions[tx_id]['state'] = 'rolled_back'
    
    def deposit(self, account: int, amount: int) -> bool:
        """存款"""
        if account not in self.accounts:
            return False
        
        return self.accounts[account].deposit(amount)
    
    def withdraw(self, account: int, amount: int) -> bool:
        """取款"""
        if account not in self.accounts:
            return False
        
        return self.accounts[account].withdraw(amount)
    
    def get_balance(self, account: int) -> Optional[int]:
        """查询余额"""
        if account in self.accounts:
            return self.accounts[account].get_balance()
        return None
    
    def get_total_balance(self) -> int:
        """获取总余额"""
        total = 0
        for account in self.accounts.values():
            total += account.get_balance()
        return total
    
    def get_state(self) -> Dict:
        """获取状态"""
        balances = {}
        for acc_id, account in self.accounts.items():
            balances[acc_id] = account.get_balance()
        
        return {
            'balances': balances,
            'total': sum(balances.values()),
            'transactions': len(self.transactions),
            'node_id': self.node_id,
            'consistency': 'strong'
        }

class EventualConsistencyBank:
    """最终一致性银行系统（基于补偿事务）"""
    
    def __init__(self, node_id: int, config: BankConfig):
        self.node_id = node_id
        self.config = config
        
        # 账户管理
        self.accounts = {
            i: Account(i, config.initial_balance)
            for i in range(config.n_accounts)
        }
        
        # 待同步的操作队列
        self.pending_operations = []
        self.operation_lock = threading.Lock()
        
        # 已看到的操作ID（用于去重）
        self.seen_operation_ids: Set[str] = set()
        
        # 与其他节点的连接状态
        self.connections = []
    
    def transfer(self, from_account: int, to_account: int, amount: int) -> Tuple[bool, str]:
        """转账（最终一致性）"""
        if amount <= 0:
            return False, "转账金额必须大于0"
        
        if from_account == to_account:
            return False, "不能向自己转账"
        
        # 生成操作ID
        operation_id = f"op_{uuid.uuid4()}"
        
        # 检查余额（乐观检查）
        if from_account not in self.accounts:
            return False, "转出账户不存在"
        
        if to_account not in self.accounts:
            return False, "转入账户不存在"
        
        from_balance = self.accounts[from_account].get_balance()
        if from_balance < amount:
            return False, "余额不足"
        
        # 执行转账（可能产生临时不一致）
        success = False
        try:
            # 取款
            if self.accounts[from_account].withdraw(amount, operation_id):
                # 存款
                if self.accounts[to_account].deposit(amount, operation_id):
                    success = True
                else:
                    # 存款失败，回滚取款
                    self.accounts[from_account].deposit(amount)
        except Exception as e:
            # 发生异常，尝试恢复
            print(f"转账异常: {e}")
        
        if success:
            # 记录操作以便同步
            with self.operation_lock:
                operation = {
                    'id': operation_id,
                    'type': 'transfer',
                    'from': from_account,
                    'to': to_account,
                    'amount': amount,
                    'timestamp': time.time(),
                    'node_id': self.node_id
                }
                self.pending_operations.append(operation)
                self.seen_operation_ids.add(operation_id)
            
            return True, operation_id
        else:
            return False, "转账失败"
    
    def deposit(self, account: int, amount: int) -> bool:
        """存款"""
        if account not in self.accounts:
            return False
        
        operation_id = f"op_{uuid.uuid4()}"
        success = self.accounts[account].deposit(amount, operation_id)
        
        if success:
            with self.operation_lock:
                operation = {
                    'id': operation_id,
                    'type': 'deposit',
                    'account': account,
                    'amount': amount,
                    'timestamp': time.time(),
                    'node_id': self.node_id
                }
                self.pending_operations.append(operation)
                self.seen_operation_ids.add(operation_id)
        
        return success
    
    def withdraw(self, account: int, amount: int) -> bool:
        """取款"""
        if account not in self.accounts:
            return False
        
        operation_id = f"op_{uuid.uuid4()}"
        success = self.accounts[account].withdraw(amount, operation_id)
        
        if success:
            with self.operation_lock:
                operation = {
                    'id': operation_id,
                    'type': 'withdraw',
                    'account': account,
                    'amount': amount,
                    'timestamp': time.time(),
                    'node_id': self.node_id
                }
                self.pending_operations.append(operation)
                self.seen_operation_ids.add(operation_id)
        
        return success
    
    def get_balance(self, account: int) -> Optional[int]:
        """查询余额"""
        if account in self.accounts:
            return self.accounts[account].get_balance()
        return None
    
    def get_total_balance(self) -> int:
        """获取总余额"""
        total = 0
        for account in self.accounts.values():
            total += account.get_balance()
        return total
    
    def merge_operations(self, operations: List[Dict]):
        """合并其他节点的操作"""
        with self.operation_lock:
            for op in operations:
                if op['id'] in self.seen_operation_ids:
                    continue  # 已经处理过
                
                # 应用操作
                if op['type'] == 'transfer':
                    from_acc = op['from']
                    to_acc = op['to']
                    amount = op['amount']
                    
                    # 检查并执行转账
                    if (from_acc in self.accounts and 
                        to_acc in self.accounts):
                        
                        # 这里简化处理，实际需要更复杂的冲突解决
                        self.accounts[from_acc].withdraw(amount, op['id'])
                        self.accounts[to_acc].deposit(amount, op['id'])
                
                elif op['type'] == 'deposit':
                    account = op['account']
                    amount = op['amount']
                    if account in self.accounts:
                        self.accounts[account].deposit(amount, op['id'])
                
                elif op['type'] == 'withdraw':
                    account = op['account']
                    amount = op['amount']
                    if account in self.accounts:
                        self.accounts[account].withdraw(amount, op['id'])
                
                # 记录已处理
                self.seen_operation_ids.add(op['id'])
    
    def get_pending_operations(self) -> List[Dict]:
        """获取待同步的操作"""
        with self.operation_lock:
            return self.pending_operations.copy()
    
    def clear_pending_operations(self):
        """清空待同步操作（同步完成后调用）"""
        with self.operation_lock:
            self.pending_operations.clear()
    
    def get_state(self) -> Dict:
        """获取状态"""
        balances = {}
        for acc_id, account in self.accounts.items():
            balances[acc_id] = account.get_balance()
        
        with self.operation_lock:
            pending_count = len(self.pending_operations)
            seen_count = len(self.seen_operation_ids)
        
        return {
            'balances': balances,
            'total': sum(balances.values()),
            'pending_operations': pending_count,
            'seen_operations': seen_count,
            'node_id': self.node_id,
            'consistency': 'eventual'
        }

class BankSystem:
    """银行系统（模拟分布式）"""
    
    def __init__(self, n_nodes: int = 3, config: BankConfig = None):
        if config is None:
            config = BankConfig()
        
        self.config = config
        self.n_nodes = n_nodes
        
        # 创建节点
        if config.consistency == 'strong':
            self.nodes = [
                StrongConsistencyBank(i, config) 
                for i in range(n_nodes)
            ]
            self._is_strong = True
        else:
            self.nodes = [
                EventualConsistencyBank(i, config) 
                for i in range(n_nodes)
            ]
            self._is_strong = False
        
        # 网络连接
        self._connections = [[True] * n_nodes for _ in range(n_nodes)]
        for i in range(n_nodes):
            self._connections[i][i] = True
        
        # 同步线程
        self._stop_event = threading.Event()
        self._sync_threads = []
        
        # 启动同步线程
        for i in range(n_nodes):
            thread = threading.Thread(
                target=self._sync_loop,
                args=(i,),
                daemon=True
            )
            self._sync_threads.append(thread)
            thread.start()
    
    def _sync_loop(self, node_id: int):
        """同步循环"""
        sync_interval = 0.1  # 100ms
        
        while not self._stop_event.is_set():
            time.sleep(sync_interval)
            
            # 与所有连接的节点同步
            for other_id in range(self.n_nodes):
                if (other_id != node_id and 
                    self._connections[node_id][other_id]):
                    
                    if self._is_strong:
                        # 强一致性系统需要协调事务
                        # 这里简化处理
                        pass
                    else:
                        # 最终一致性系统：交换操作
                        other_ops = self.nodes[other_id].get_pending_operations()
                        self.nodes[node_id].merge_operations(other_ops)
                        
                        # 清空已同步的操作（简化）
                        self.nodes[other_id].clear_pending_operations()
    
    def transfer(self, node_id: int, from_account: int, to_account: int, amount: int) -> Tuple[bool, str]:
        """在指定节点执行转账"""
        if node_id < 0 or node_id >= self.n_nodes:
            return False, "无效节点ID"
        
        return self.nodes[node_id].transfer(from_account, to_account, amount)
    
    def deposit(self, node_id: int, account: int, amount: int) -> bool:
        """存款"""
        if 0 <= node_id < self.n_nodes:
            return self.nodes[node_id].deposit(account, amount)
        return False
    
    def withdraw(self, node_id: int, account: int, amount: int) -> bool:
        """取款"""
        if 0 <= node_id < self.n_nodes:
            return self.nodes[node_id].withdraw(account, amount)
        return False
    
    def get_balance(self, node_id: int, account: int) -> Optional[int]:
        """查询余额"""
        if 0 <= node_id < self.n_nodes:
            return self.nodes[node_id].get_balance(account)
        return None
    
    def get_total_balance(self, node_id: int) -> int:
        """获取节点总余额"""
        if 0 <= node_id < self.n_nodes:
            return self.nodes[node_id].get_total_balance()
        return 0
    
    def set_partition(self, from_node: int, to_node: int, connected: bool):
        """设置网络分区"""
        if (0 <= from_node < self.n_nodes and 
            0 <= to_node < self.n_nodes):
            self._connections[from_node][to_node] = connected
            self._connections[to_node][from_node] = connected
    
    def get_state(self, node_id: int = None) -> Dict:
        """获取系统状态"""
        if node_id is not None:
            if 0 <= node_id < self.n_nodes:
                return self.nodes[node_id].get_state()
            else:
                raise ValueError(f"无效节点ID: {node_id}")
        
        # 获取所有节点状态
        states = {}
        totals = []
        consistent = True
        
        for i in range(self.n_nodes):
            state = self.nodes[i].get_state()
            states[f'node_{i}'] = state
            totals.append(state['total'])
            
            # 检查总额是否一致
            if i > 0 and totals[i] != totals[0]:
                consistent = False
        
        # 连接信息
        connections = []
        for i in range(self.n_nodes):
            for j in range(i + 1, self.n_nodes):
                if self._connections[i][j]:
                    connections.append(f"{i}-{j}")
        
        return {
            'nodes': states,
            'totals': totals,
            'consistent': consistent,
            'connections': connections,
            'consistency': 'strong' if self._is_strong else 'eventual',
            'n_nodes': self.n_nodes,
            'n_accounts': self.config.n_accounts
        }
    
    def verify_invariants(self) -> Dict[str, bool]:
        """验证系统不变式"""
        invariants = {}
        
        # 1. 总额守恒（所有节点总额应该相同）
        totals = [self.get_total_balance(i) for i in range(self.n_nodes)]
        initial_total = self.config.n_accounts * self.config.initial_balance
        
        invariants['total_conservation'] = all(t == initial_total for t in totals)
        
        # 2. 余额非负
        non_negative = True
        for i in range(self.n_nodes):
            for acc_id in range(self.config.n_accounts):
                balance = self.get_balance(i, acc_id)
                if balance is not None and balance < 0:
                    non_negative = False
                    break
        
        invariants['non_negative_balance'] = non_negative
        
        # 3. 一致性检查（所有节点余额是否一致）
        consistent = True
        for acc_id in range(self.config.n_accounts):
            balances = []
            for i in range(self.n_nodes):
                balance = self.get_balance(i, acc_id)
                if balance is not None:
                    balances.append(balance)
            
            if balances and not all(b == balances[0] for b in balances):
                consistent = False
                break
        
        invariants['balance_consistency'] = consistent
        
        return invariants
    
    def stop(self):
        """停止系统"""
        self._stop_event.set()
        for thread in self._sync_threads:
            thread.join(timeout=1.0)

# 测试代码
if __name__ == '__main__':
    print("测试银行系统...")
    
    # 测试强一致性银行系统
    print("\n1. 测试强一致性银行系统:")
    config = BankConfig(consistency='strong', n_accounts=5, initial_balance=1000)
    bank = BankSystem(n_nodes=3, config=config)
    
    print("   初始状态:")
    state = bank.get_state()
    print(f"   总余额: {state['totals']}")
    print(f"   是否一致: {state['consistent']}")
    
    # 执行转账
    print("\n   执行转账: 节点0 从账户0向账户1转账200")
    success, tx_id = bank.transfer(0, 0, 1, 200)
    print(f"   结果: {'成功' if success else '失败'}, 事务ID: {tx_id}")
    
    print("\n   转账后状态:")
    state = bank.get_state()
    print(f"   总余额: {state['totals']}")
    print(f"   是否一致: {state['consistent']}")
    
    # 验证不变式
    print("\n   验证不变式:")
    invariants = bank.verify_invariants()
    for name, passed in invariants.items():
        status = '✅' if passed else '❌'
        print(f"   {status} {name}")
    
    # 测试弱一致性银行系统
    print("\n2. 测试最终一致性银行系统:")
    config = BankConfig(consistency='eventual', n_accounts=5, initial_balance=1000)
    bank = BankSystem(n_nodes=3, config=config)
    
    # 模拟分区
    print("   模拟网络分区: 节点0与节点1断开")
    bank.set_partition(0, 1, False)
    
    # 在各个节点执行操作
    print("   在分区状态下执行操作:")
    bank.deposit(0, 0, 500)   # 节点0给账户0存款500
    bank.withdraw(1, 1, 300)  # 节点1从账户1取款300
    
    print("   分区状态下各节点状态:")
    for i in range(3):
        state = bank.get_state(i)
        print(f"   节点{i}: 总余额={state['total']}")
    
    # 恢复网络
    print("\n   恢复网络...")
    bank.set_partition(0, 1, True)
    time.sleep(0.5)  # 等待同步
    
    print("   恢复后最终状态:")
    for i in range(3):
        state = bank.get_state(i)
        print(f"   节点{i}: 总余额={state['total']}")
    
    # 验证最终一致性
    print("\n   验证最终一致性:")
    invariants = bank.verify_invariants()
    for name, passed in invariants.items():
        status = '✅' if passed else '❌'
        print(f"   {status} {name}")
    
    bank.stop()
    print("\n✅ 银行系统测试完成")