import time
import uuid
from raft_node import RaftNode, NodeState
from state_machine import CounterStateMachine

def test_raft_counter():
    # 创建三个节点
    sm1 = CounterStateMachine()
    sm2 = CounterStateMachine()
    sm3 = CounterStateMachine()
    
    node1 = RaftNode('Node1', [], sm1)
    node2 = RaftNode('Node2', [], sm2)
    node3 = RaftNode('Node3', [], sm3)
    
    # 设置peers
    node1.peers = [node2, node3]
    node2.peers = [node1, node3]
    node3.peers = [node1, node2]
    
    nodes = [node1, node2, node3]
    
    print("=== 阶段1: 选举Leader ===")
    # 手动触发选举
    for node in nodes:
        node.start_election()
        time.sleep(0.2)
    
    time.sleep(2)  # 等待选举完成
    
    # 找到Leader
    leaders = [n for n in nodes if n.state == NodeState.LEADER]
    if leaders:
        leader = leaders[0]
        print(f"\nLeader elected: {leader.node_id}, Term: {leader.current_term}")
    else:
        print("\nNo leader elected")
        return
    
    print("\n=== 阶段2: 正常日志复制 ===")
    commands = [
        f"inc 5 {uuid.uuid4()}",
        f"inc 3 {uuid.uuid4()}",
        f"inc 7 {uuid.uuid4()}"
    ]
    
    for cmd in commands:
        print(f"\nSubmitting: {cmd}")
        leader.replicate_log(cmd)
        time.sleep(0.5)
    
    print("\n=== 阶段3: Leader宕机 ===")
    old_leader = leader
    old_leader.crash()
    
    print("\n=== 阶段4: 重新选举 ===")
    time.sleep(3)
    
    # 存活节点重新选举
    for node in nodes:
        if node.alive:
            node.check_election_timeout()
    
    # 找到新Leader
    new_leaders = [n for n in nodes if n.state == NodeState.LEADER and n.alive]
    if new_leaders:
        new_leader = new_leaders[0]
        print(f"\nNew Leader: {new_leader.node_id}, Term: {new_leader.current_term}")
    else:
        print("\nNo new leader elected")
        return
    
    print("\n=== 阶段5: 继续提交命令 ===")
    cmd = f"inc 10 {uuid.uuid4()}"
    print(f"Submitting: {cmd}")
    new_leader.replicate_log(cmd)
    
    print("\n=== 最终状态 ===")
    for node in nodes:
        if node.alive:
            print(f"{node.node_id}: {node.state_machine.get_state()}")

if __name__ == '__main__':
    test_raft_counter()