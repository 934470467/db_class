class CounterStateMachine:
    """带幂等性的计数器状态机"""
    def __init__(self):
        self.value = 0
        self.seen_ids = set()  # 已处理的命令ID

    def apply(self, command):
        """应用命令到状态机"""
        # 命令格式: "inc delta uuid"
        parts = command.split()
        if len(parts) != 3 or parts[0] != 'inc':
            print(f"Invalid command: {command}")
            return
        
        cmd_id = parts[2]
        # 幂等性：已处理的命令不再执行
        if cmd_id in self.seen_ids:
            print(f"Duplicate command ignored: {cmd_id}")
            return
        
        delta = int(parts[1])
        self.value += delta
        self.seen_ids.add(cmd_id)

    def get_state(self):
        """返回当前状态"""
        return {'value': self.value, 'processed': len(self.seen_ids)}