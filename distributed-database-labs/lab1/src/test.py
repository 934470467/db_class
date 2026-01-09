from distributed_counter import DistributedCounter

def test_distributed_counter():
    # 创建三个节点
    node1 = DistributedCounter('node1', [])
    node2 = DistributedCounter('node2', [])
    node3 = DistributedCounter('node3', [])

    # 设置peers
    node1.peers = [node2, node3]
    node2.peers = [node1, node3]
    node3.peers = [node1, node2]

    print("=== 阶段1: 正常运行 ===")
    node1.increment(5)
    node2.increment(3)
    node3.increment(2)
    node1.sync()
    node2.sync()
    node3.sync()
    print(f"Node1: {node1.get_value()}, Node2: {node2.get_value()}, Node3: {node3.get_value()}")

    print("\n=== 阶段2: 网络分区 (Node3隔离) ===")
    # 设置分区：Node3与网络隔离
    node3.set_partition(True)
    
    # 关键：Node1和Node2互相能看到对方，但看不到Node3
    # Node3看不到Node1和Node2
    node1.increment(4)
    node2.increment(6)
    node3.increment(8)
    
    # 关键：分区期间，Node1和Node2可以互相同步
    # Node3不能与任何人同步
    node1.sync()
    node2.sync()
    # node3.sync()  # 不应该调用，因为Node3分区了
    
    print(f"Node1: {node1.get_value()}, Node2: {node2.get_value()}, Node3: {node3.get_value()}")

    print("\n=== 阶段3: 分区恢复 ===")
    # 恢复网络
    node3.set_partition(False)
    
    # 所有节点重新同步
    node1.sync()
    node2.sync()
    node3.sync()
    
    print(f"Node1: {node1.get_value()}, Node2: {node2.get_value()}, Node3: {node3.get_value()}")

if __name__ == '__main__':
    test_distributed_counter()