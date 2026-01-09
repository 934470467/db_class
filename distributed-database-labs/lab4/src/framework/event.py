#!/usr/bin/env python3
"""
事件与历史记录器
记录分布式系统中的操作历史
"""

import json
import threading
import time
from dataclasses import dataclass, asdict
from typing import Any, List, Dict, Optional
from enum import Enum

class EventType(Enum):
    """事件类型"""
    INVOKE = 'invoke'    # 调用操作
    OK = 'ok'            # 操作成功
    FAIL = 'fail'        # 操作失败

@dataclass
class Event:
    """操作事件"""
    typ: EventType        # 事件类型
    process: int          # 进程/线程ID
    time: float           # 时间戳
    operation: str        # 操作名（read/write/transfer等）
    value: Any            # 操作参数和返回值
    
    def to_dict(self):
        """转换为字典"""
        return {
            'type': self.typ.value,
            'process': self.process,
            'time': self.time,
            'operation': self.operation,
            'value': self.value
        }

class History:
    """历史记录器"""
    
    def __init__(self, save_path: Optional[str] = None):
        """
        初始化历史记录器
        
        Args:
            save_path: 历史记录保存路径，如果为None则不保存到文件
        """
        self.lock = threading.Lock()
        self.events: List[Event] = []
        self.save_path = save_path
        
        # 如果指定了保存路径，清空文件
        if save_path:
            with open(save_path, 'w', encoding='utf-8') as f:
                f.write('')  # 清空文件
    
    def append(self, event: Event):
        """追加事件到历史记录"""
        with self.lock:
            self.events.append(event)
            
            # 如果指定了保存路径，追加到文件
            if self.save_path:
                with open(self.save_path, 'a', encoding='utf-8') as f:
                    json_str = json.dumps(event.to_dict(), ensure_ascii=False)
                    f.write(json_str + '\n')
    
    def snapshot(self) -> List[Event]:
        """获取历史快照（复制）"""
        with self.lock:
            return list(self.events)
    
    def get_events_by_process(self, process_id: int) -> List[Event]:
        """获取指定进程的事件"""
        with self.lock:
            return [e for e in self.events if e.process == process_id]
    
    def get_events_by_type(self, event_type: EventType) -> List[Event]:
        """获取指定类型的事件"""
        with self.lock:
            return [e for e in self.events if e.typ == event_type]
    
    def filter_events(self, 
                     process_id: Optional[int] = None,
                     event_type: Optional[EventType] = None,
                     operation: Optional[str] = None) -> List[Event]:
        """筛选事件"""
        with self.lock:
            events = self.events
            
            if process_id is not None:
                events = [e for e in events if e.process == process_id]
            
            if event_type is not None:
                events = [e for e in events if e.typ == event_type]
            
            if operation is not None:
                events = [e for e in events if e.operation == operation]
            
            return list(events)
    
    def clear(self):
        """清空历史记录"""
        with self.lock:
            self.events.clear()
    
    def save_to_file(self, path: str):
        """保存历史记录到文件"""
        with self.lock:
            with open(path, 'w', encoding='utf-8') as f:
                for event in self.events:
                    json_str = json.dumps(event.to_dict(), ensure_ascii=False)
                    f.write(json_str + '\n')
    
    def load_from_file(self, path: str):
        """从文件加载历史记录"""
        with self.lock:
            self.events.clear()
            with open(path, 'r', encoding='utf-8') as f:
                for line in f:
                    if line.strip():
                        data = json.loads(line.strip())
                        event = Event(
                            typ=EventType(data['type']),
                            process=data['process'],
                            time=data['time'],
                            operation=data['operation'],
                            value=data['value']
                        )
                        self.events.append(event)
    
    def __len__(self):
        """历史记录中的事件数量"""
        with self.lock:
            return len(self.events)
    
    def __str__(self):
        """字符串表示"""
        with self.lock:
            if not self.events:
                return "History: empty"
            
            lines = []
            for i, event in enumerate(self.events):
                lines.append(f"[{i:3d}] {event.typ.value:6s} p{event.process:2d} "
                           f"t={event.time:.3f} {event.operation:10s} "
                           f"{str(event.value):20s}")
            return "\n".join(lines)

class EventBuilder:
    """事件构建辅助类"""
    
    @staticmethod
    def invoke(process: int, operation: str, value: Any) -> Event:
        """创建invoke事件"""
        return Event(
            typ=EventType.INVOKE,
            process=process,
            time=time.time(),
            operation=operation,
            value=value
        )
    
    @staticmethod
    def ok(process: int, operation: str, value: Any) -> Event:
        """创建ok事件"""
        return Event(
            typ=EventType.OK,
            process=process,
            time=time.time(),
            operation=operation,
            value=value
        )
    
    @staticmethod
    def fail(process: int, operation: str, value: Any) -> Event:
        """创建fail事件"""
        return Event(
            typ=EventType.FAIL,
            process=process,
            time=time.time(),
            operation=operation,
            value=value
        )

# 测试代码
if __name__ == '__main__':
    print("测试事件系统...")
    
    # 创建历史记录器
    history = History()
    
    # 创建事件
    builder = EventBuilder()
    history.append(builder.invoke(1, "read", None))
    history.append(builder.ok(1, "read", 42))
    history.append(builder.invoke(2, "write", 100))
    history.append(builder.ok(2, "write", None))
    
    print(f"历史记录数量: {len(history)}")
    print("\n完整历史:")
    print(history)
    
    print("\n进程1的事件:")
    for event in history.get_events_by_process(1):
        print(f"  {event.operation}: {event.value}")
    
    print("\n所有invoke事件:")
    for event in history.get_events_by_type(EventType.INVOKE):
        print(f"  p{event.process} {event.operation} {event.value}")