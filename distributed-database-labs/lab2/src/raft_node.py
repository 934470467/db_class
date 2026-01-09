import time
import random
from enum import Enum

class NodeState(Enum):
    FOLLOWER = 1
    CANDIDATE = 2
    LEADER = 3

class RaftNode:
    def __init__(self, node_id, peers, state_machine):
        self.node_id = node_id
        self.peers = peers
        self.state_machine = state_machine
        
        # 持久化状态
        self.current_term = 0
        self.voted_for = None
        self.log = []  # [(term, command), ...]
        
        # 易失性状态
        self.commit_index = 0
        self.last_applied = 0
        self.state = NodeState.FOLLOWER
        
        # Leader状态
        self.next_index = {}
        self.match_index = {}
        
        # 超时设置
        self.election_timeout = random.uniform(1.5, 3.0)
        self.last_heartbeat = time.time()
        self.heartbeat_interval = 0.5
        self.alive = True
        
        # 投票统计
        self.votes_received = 0

    def start_election(self):
        """发起选举"""
        if not self.alive:
            return
        
        # 1. 转为Candidate状态
        self.state = NodeState.CANDIDATE
        # 2. 增加任期号
        self.current_term += 1
        # 3. 投票给自己
        self.voted_for = self.node_id
        self.votes_received = 1
        # 4. 重置选举超时
        self.last_heartbeat = time.time()
        
        print(f"[{self.node_id}] Starting election for term {self.current_term}")
        
        # 5. 向所有peer发送RequestVote RPC
        last_log_index = len(self.log)
        last_log_term = self.log[-1][0] if self.log else 0
        
        for peer in self.peers:
            if peer.alive:
                success, term = peer.request_vote(
                    self.current_term,
                    self.node_id,
                    last_log_index,
                    last_log_term
                )
                if success:
                    self.votes_received += 1
        
        # 6. 统计票数，如果获得多数票则成为Leader
        total_nodes = len([p for p in self.peers if p.alive]) + 1
        if self.votes_received > total_nodes // 2:
            self.become_leader()

    def become_leader(self):
        """成为Leader"""
        self.state = NodeState.LEADER
        print(f"[{self.node_id}] Elected as leader for term {self.current_term}")
        
        # 初始化next_index和match_index
        for peer in self.peers:
            if peer.alive:
                self.next_index[peer.node_id] = len(self.log) + 1
                self.match_index[peer.node_id] = 0
        
        # 立即发送心跳
        self.send_heartbeat()

    def request_vote(self, term, candidate_id, last_log_index, last_log_term):
        """处理投票请求"""
        if not self.alive:
            return False, self.current_term
        
        # 1. 如果term < currentTerm，返回false
        if term < self.current_term:
            return False, self.current_term
        
        # 2. 如果term > currentTerm，更新term并转为Follower
        if term > self.current_term:
            self.current_term = term
            self.state = NodeState.FOLLOWER
            self.voted_for = None
        
        # 3. 检查是否已投票
        voted = (self.voted_for is None or self.voted_for == candidate_id)
        
        # 4. 检查候选人日志是否至少和自己一样新
        my_last_log_term = self.log[-1][0] if self.log else 0
        my_last_log_index = len(self.log)
        
        log_ok = (last_log_term > my_last_log_term or
                  (last_log_term == my_last_log_term and last_log_index >= my_last_log_index))
        
        # 5. 如果满足条件，投票并重置选举超时
        if voted and log_ok:
            self.voted_for = candidate_id
            self.last_heartbeat = time.time()
            return True, self.current_term
        
        return False, self.current_term

    def append_entries(self, term, leader_id, prev_log_index, prev_log_term, 
                       entries, leader_commit):
        """处理日志追加请求（包括心跳）"""
        if not self.alive:
            return False, self.current_term
        
        # 1. 如果term < currentTerm，返回false
        if term < self.current_term:
            return False, self.current_term
        
        # 2. 如果term >= currentTerm，更新term并转为Follower
        if term >= self.current_term:
            self.current_term = term
            self.state = NodeState.FOLLOWER
            self.voted_for = None
        
        # 3. 重置选举超时（收到有效心跳）
        self.last_heartbeat = time.time()
        
        # 4. 检查日志一致性
        if prev_log_index > 0:
            if len(self.log) < prev_log_index:
                return False, self.current_term
            if prev_log_index <= len(self.log) and self.log[prev_log_index-1][0] != prev_log_term:
                return False, self.current_term
        
        # 5. 追加日志
        if entries:
            # 如果存在冲突，删除冲突的条目
            if len(self.log) > prev_log_index:
                self.log = self.log[:prev_log_index]
            # 追加新条目
            for entry in entries:
                self.log.append((term, entry))
        
        # 6. 更新commitIndex
        if leader_commit > self.commit_index:
            self.commit_index = min(leader_commit, len(self.log))
        
        # 7. 应用已提交的日志到状态机
        self.apply_to_state_machine()
        
        return True, self.current_term

    def replicate_log(self, command):
        """Leader接收客户端命令并复制"""
        if self.state != NodeState.LEADER:
            print(f"[{self.node_id}] Not leader, cannot replicate")
            return False
        
        # 1. 追加命令到本地日志
        self.log.append((self.current_term, command))
        
        # 2. 向所有Follower发送AppendEntries
        success_count = 1  # 自己总是成功的
        
        for peer in self.peers:
            if peer.alive:
                prev_log_index = self.next_index[peer.node_id] - 1
                prev_log_term = 0
                if prev_log_index > 0:
                    prev_log_term = self.log[prev_log_index-1][0]
                
                entries = [self.log[i][1] for i in range(prev_log_index, len(self.log))]
                
                success, term = peer.append_entries(
                    self.current_term,
                    self.node_id,
                    prev_log_index,
                    prev_log_term,
                    entries,
                    self.commit_index
                )
                
                if success:
                    success_count += 1
                    self.match_index[peer.node_id] = len(self.log)
                    self.next_index[peer.node_id] = len(self.log) + 1
                else:
                    # 失败则回退next_index
                    self.next_index[peer.node_id] = max(1, self.next_index[peer.node_id] - 1)
        
        # 3. 统计成功复制的节点数
        total_nodes = len([p for p in self.peers if p.alive]) + 1
        
        # 4. 如果多数节点成功，更新commitIndex
        if success_count > total_nodes // 2:
            self.commit_index = len(self.log)
            self.apply_to_state_machine()
            print(f"[{self.node_id}] Command committed: {command}")
            return True
        
        return False

    def send_heartbeat(self):
        """Leader发送心跳"""
        if self.state != NodeState.LEADER:
            return
        
        for peer in self.peers:
            if peer.alive:
                prev_log_index = self.next_index[peer.node_id] - 1
                prev_log_term = 0
                if prev_log_index > 0:
                    prev_log_term = self.log[prev_log_index-1][0]
                
                peer.append_entries(
                    self.current_term,
                    self.node_id,
                    prev_log_index,
                    prev_log_term,
                    [],  # 空entries表示心跳
                    self.commit_index
                )

    def apply_to_state_machine(self):
        """应用已提交的日志到状态机"""
        while self.last_applied < self.commit_index:
            self.last_applied += 1
            command = self.log[self.last_applied - 1][1]
            self.state_machine.apply(command)

    def check_election_timeout(self):
        """检查选举超时"""
        if not self.alive:
            return
        if self.state == NodeState.LEADER:
            self.send_heartbeat()
            return
        
        if time.time() - self.last_heartbeat > self.election_timeout:
            print(f"[{self.node_id}] Election timeout! Starting election...")
            self.start_election()

    def crash(self):
        """模拟节点宕机"""
        self.alive = False
        print(f"[{self.node_id}] Crashed!")

    def recover(self):
        """模拟节点恢复"""
        self.alive = True
        self.state = NodeState.FOLLOWER
        self.last_heartbeat = time.time()
        print(f"[{self.node_id}] Recovered!")