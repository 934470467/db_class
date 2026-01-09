import uuid
from lamport_clock import LamportClock

class DistributedCounter:
    def __init__(self, node_id, peers):
        self.node_id = node_id
        self.peers = peers  # 其他节点的引用
        self.value = 0  # 本地计数值
        self.clock = LamportClock()
        self.log = []  # 操作日志
        self.applied = set()  # 已应用的操作ID
        self.partitioned = False  # 是否处于分区状态

    def increment(self, k=1):
        """本地增量操作"""
        # 1. 时钟tick()
        ts = self.clock.tick()
        
        # 2. 生成操作记录
        op_id = str(uuid.uuid4())
        operation = {
            'op_id': op_id,
            'node': self.node_id,
            'delta': k,
            'timestamp': ts
        }
        
        # 3. 追加到本地日志
        self.log.append(operation)
        
        # 4. 立即应用到本地计数值
        self.value += k
        
        # 5. 标记为已应用
        self.applied.add(op_id)
        
        # 6. 如果未分区，广播给其他节点
        # 关键修改：只有自己未分区时，才广播给其他节点
        # 但其他节点是否分区，由它们自己决定是否接收
        if not self.partitioned:
            for peer in self.peers:
                peer.receive_operation(operation)
        return operation

    def receive_operation(self, operation):
        """接收其他节点的操作"""
        # 关键修改：如果自己处于分区状态，拒绝接收外部操作
        if self.partitioned:
            return
        
        # 1. 更新本地时钟
        self.clock.update(operation['timestamp'])
        
        # 2. 追加到本地日志
        self.log.append(operation)
        
        # 3. 尝试应用操作
        self.apply_if_ready()

    def apply_if_ready(self):
        """应用就绪的操作"""
        # 1. 按时间戳排序日志
        sorted_log = sorted(self.log, key=lambda x: x['timestamp'])
        
        # 2. 遍历未应用的操作
        for op in sorted_log:
            op_id = op['op_id']
            # 3. 如果操作ID未在applied集合中
            if op_id not in self.applied:
                # 应用增量到value
                self.value += op['delta']
                # 添加到applied集合
                self.applied.add(op_id)

    def sync(self):
        """与其他节点同步日志"""
        if self.partitioned:
            return
        
        # 1. 遍历所有peer节点
        for peer in self.peers:
            # 如果对方分区了，跳过
            if peer.partitioned:
                continue
                
            # 2. 发送本地日志给peer
            for op in self.log:
                peer.receive_operation(op)
        
        # 3. 调用apply_if_ready()应用新操作
        self.apply_if_ready()

    def get_value(self):
        """返回当前计数值"""
        return self.value

    def set_partition(self, is_partitioned):
        """设置分区状态"""
        self.partitioned = is_partitioned