class LamportClock:
    def __init__(self):
        self.time = 0

    def tick(self):
        """本地事件发生，时钟加1"""
        self.time += 1
        return self.time

    def update(self, received_time):
        """接收到远程消息，更新时钟"""
        self.time = max(self.time, received_time) + 1
        return self.time