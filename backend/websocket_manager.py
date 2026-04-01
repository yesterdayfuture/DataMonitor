"""
WebSocket 连接管理器模块
核心功能：管理所有WebSocket连接，实现基于唯一标识的连接隔离和消息路由
支持同一标识符建立多个连接，实现连接的精准管理和下线操作
"""
from fastapi import WebSocket, WebSocketDisconnect
from typing import Dict, List, Set, Optional
from datetime import datetime
import asyncio
import json
import uuid
from sqlalchemy import select, update, delete
from database import SessionLocal, ConnectionRecord, MonitoredData, get_db_context


class ConnectionManager:
    """
    WebSocket连接管理器
    负责维护所有活跃连接，支持按标识符分组管理，实现消息的精准推送
    支持同一标识符建立多个连接，每个连接有唯一的connection_id
    """

    def __init__(self):
        self.active_connections: Dict[str, WebSocket] = {}
        self.connection_info: Dict[str, dict] = {}
        self.identifier_to_connections: Dict[str, List[str]] = {}

    def _generate_connection_id(self) -> str:
        """生成唯一的连接ID"""
        return f"{datetime.utcnow().strftime('%Y%m%d%H%M%S%f')}_{uuid.uuid4().hex[:8]}"

    async def connect(self, websocket: WebSocket, identifier: str) -> str:
        """
        建立WebSocket连接

        Args:
            websocket: WebSocket连接对象
            identifier: 客户端提供的唯一标识符

        Returns:
            生成的唯一连接ID
        """
        await websocket.accept()
        connection_id = self._generate_connection_id()

        self.active_connections[connection_id] = websocket
        self.connection_info[connection_id] = {
            "connection_id": connection_id,
            "identifier": identifier,
            "websocket": websocket,
            "connected_at": datetime.utcnow(),
            "client_ip": websocket.client.host if websocket.client else None,
            "total_messages_sent": 0,
            "total_messages_received": 0
        }

        if identifier not in self.identifier_to_connections:
            self.identifier_to_connections[identifier] = []
        self.identifier_to_connections[identifier].append(connection_id)

        with get_db_context() as db:
            new_record = ConnectionRecord(
                connection_id=connection_id,
                identifier=identifier,
                client_ip=websocket.client.host if websocket.client else None,
                status="online"
            )
            db.add(new_record)
            db.commit()

        return connection_id

    def disconnect(self, connection_id: str):
        """
        断开指定连接ID的WebSocket连接

        Args:
            connection_id: 要断开的连接的唯一ID
        """
        if connection_id not in self.connection_info:
            return

        identifier = self.connection_info[connection_id].get("identifier")

        if connection_id in self.active_connections:
            del self.active_connections[connection_id]
        if connection_id in self.connection_info:
            del self.connection_info[connection_id]

        if identifier and identifier in self.identifier_to_connections:
            if connection_id in self.identifier_to_connections[identifier]:
                self.identifier_to_connections[identifier].remove(connection_id)
            if not self.identifier_to_connections[identifier]:
                del self.identifier_to_connections[identifier]

        with get_db_context() as db:
            db.query(ConnectionRecord).filter(
                ConnectionRecord.connection_id == connection_id
            ).update({"status": "offline", "disconnected_at": datetime.utcnow()})
            db.commit()

    async def disconnect_by_identifier(self, identifier: str, connection_id: Optional[str] = None):
        """
        根据标识符断开连接

        Args:
            identifier: 要断开的连接的目标标识符
            connection_id: 可选，指定要断开的具体连接ID，不指定则断开该标识符的所有连接
        """
        if connection_id:
            if connection_id in self.active_connections:
                websocket = self.active_connections[connection_id]
                try:
                    await websocket.send_json({
                        "event": "kicked",
                        "message": "您已被管理员强制下线",
                        "timestamp": datetime.utcnow().isoformat()
                    })
                    await websocket.close()
                except Exception as e:
                    print(f"关闭连接时出错: {e}")
                self.disconnect(connection_id)
        else:
            conn_ids = self.identifier_to_connections.get(identifier, []).copy()
            for conn_id in conn_ids:
                websocket = self.active_connections.get(conn_id)
                if websocket:
                    try:
                        await websocket.send_json({
                            "event": "kicked",
                            "message": "您已被管理员强制下线",
                            "timestamp": datetime.utcnow().isoformat()
                        })
                        await websocket.close()
                    except Exception as e:
                        print(f"关闭连接时出错: {e}")
                self.disconnect(conn_id)

    async def disconnect_all(self):
        """断开所有WebSocket连接"""
        connection_ids = list(self.active_connections.keys())
        for conn_id in connection_ids:
            websocket = self.active_connections.get(conn_id)
            if websocket:
                try:
                    await websocket.send_json({
                        "event": "kicked",
                        "message": "系统管理员已断开所有连接",
                        "timestamp": datetime.utcnow().isoformat()
                    })
                    await websocket.close()
                except Exception as e:
                    print(f"关闭连接时出错: {e}")
            self.disconnect(conn_id)

    async def send_personal_message(self, message: dict, connection_id: str):
        """
        向指定连接ID的连接发送个人消息

        Args:
            message: 要发送的消息字典
            connection_id: 目标连接的唯一ID
        """
        if connection_id in self.active_connections:
            websocket = self.active_connections[connection_id]
            try:
                await websocket.send_json(message)
                if connection_id in self.connection_info:
                    self.connection_info[connection_id]["total_messages_sent"] += 1
            except Exception as e:
                print(f"发送消息到 {connection_id} 失败: {e}")

    async def send_to_identifier(self, message: dict, identifier: str):
        """
        向指定标识符的所有连接发送消息

        Args:
            message: 要发送的消息字典
            identifier: 目标标识符
        """
        conn_ids = self.identifier_to_connections.get(identifier, [])
        for conn_id in conn_ids:
            await self.send_personal_message(message, conn_id)

    async def broadcast(self, message: dict, exclude_connection_id: Optional[str] = None):
        """
        广播消息到所有连接

        Args:
            message: 要广播的消息字典
            exclude_connection_id: 可选，要排除的连接ID
        """
        disconnected = []
        for conn_id, websocket in self.active_connections.items():
            if exclude_connection_id and conn_id == exclude_connection_id:
                continue
            try:
                await websocket.send_json(message)
                if conn_id in self.connection_info:
                    self.connection_info[conn_id]["total_messages_sent"] += 1
            except Exception as e:
                print(f"广播消息到 {conn_id} 失败: {e}")
                disconnected.append(conn_id)

        for conn_id in disconnected:
            await self.disconnect_by_identifier(self.connection_info.get(conn_id, {}).get("identifier", ""), conn_id)

    def get_connection_stats(self) -> dict:
        """
        获取连接统计信息

        Returns:
            包含统计信息的字典
        """
        return {
            "total_connections": len(self.active_connections),
            "connection_details": {
                conn_id: {
                    "connection_id": conn_id,
                    "identifier": info.get("identifier"),
                    "connected_at": info["connected_at"].isoformat(),
                    "client_ip": info["client_ip"],
                    "total_messages_sent": info["total_messages_sent"],
                    "total_messages_received": info["total_messages_received"]
                }
                for conn_id, info in self.connection_info.items()
            }
        }

    def get_all_connections(self) -> List[dict]:
        """
        获取所有连接的详细信息列表

        Returns:
            包含所有连接详情的列表
        """
        return [
            {
                "connection_id": conn_id,
                "identifier": info.get("identifier"),
                "connected_at": info["connected_at"].isoformat(),
                "client_ip": info["client_ip"],
                "total_messages_sent": info["total_messages_sent"],
                "total_messages_received": info["total_messages_received"]
            }
            for conn_id, info in self.connection_info.items()
        ]

    def get_connections_by_identifier(self, identifier: str) -> List[dict]:
        """
        获取指定标识符的所有连接

        Args:
            identifier: 要查询的标识符

        Returns:
            该标识符的所有连接详情列表
        """
        conn_ids = self.identifier_to_connections.get(identifier, [])
        return [
            {
                "connection_id": conn_id,
                "identifier": self.connection_info[conn_id].get("identifier"),
                "connected_at": self.connection_info[conn_id]["connected_at"].isoformat(),
                "client_ip": self.connection_info[conn_id]["client_ip"],
                "total_messages_sent": self.connection_info[conn_id]["total_messages_sent"],
                "total_messages_received": self.connection_info[conn_id]["total_messages_received"]
            }
            for conn_id in conn_ids
            if conn_id in self.connection_info
        ]

    def search_connections(self, keyword: str) -> List[dict]:
        """
        根据标识符模糊搜索连接

        Args:
            keyword: 搜索关键字

        Returns:
            匹配的连接列表
        """
        results = []
        for conn_id, info in self.connection_info.items():
            if keyword.lower() in info.get("identifier", "").lower():
                results.append({
                    "connection_id": conn_id,
                    "identifier": info.get("identifier"),
                    "connected_at": info["connected_at"].isoformat(),
                    "client_ip": info["client_ip"],
                    "total_messages_sent": info["total_messages_sent"],
                    "total_messages_received": info["total_messages_received"]
                })
        return results

    def is_online(self, identifier: str) -> bool:
        """
        检查指定标识符是否有任何连接在线

        Args:
            identifier: 要检查的唯一标识符

        Returns:
            布尔值，表示是否有连接在线
        """
        return identifier in self.identifier_to_connections and len(self.identifier_to_connections[identifier]) > 0

    def get_all_identifiers(self) -> List[str]:
        """
        获取所有已连接的标识符列表（去重）

        Returns:
            标识符列表
        """
        return list(self.identifier_to_connections.keys())

    def get_identifier_count(self, identifier: str) -> int:
        """
        获取指定标识符的连接数量

        Args:
            identifier: 要查询的标识符

        Returns:
            连接数量
        """
        return len(self.identifier_to_connections.get(identifier, []))

    async def receive_message(self, connection_id: str, message: dict):
        """
        处理接收到的消息

        Args:
            connection_id: 消息来源的连接ID
            message: 接收到的消息字典
        """
        if connection_id in self.connection_info:
            self.connection_info[connection_id]["total_messages_received"] += 1


manager = ConnectionManager()


class DatabaseMonitor:
    """
    数据库监控器
    定期检查数据库变化并通过WebSocket推送更新到对应标识符的连接
    """

    def __init__(self, manager: ConnectionManager):
        self.manager = manager
        self.last_check_time: Dict[str, datetime] = {}
        self.monitoring_task: Optional[asyncio.Task] = None
        self.is_running = False
        self.polling_interval = 1.0

    async def start_monitoring(self):
        """启动数据库监控任务"""
        if self.is_running:
            return
        self.is_running = True
        self.monitoring_task = asyncio.create_task(self._monitor_loop())

    async def stop_monitoring(self):
        """停止数据库监控任务"""
        self.is_running = False
        if self.monitoring_task:
            self.monitoring_task.cancel()
            try:
                await self.monitoring_task
            except asyncio.CancelledError:
                pass

    async def _monitor_loop(self):
        """
        监控循环
        定期查询数据库，检查是否有新的或更新的数据
        """
        while self.is_running:
            try:
                await self._check_for_updates()
                await asyncio.sleep(self.polling_interval)
            except asyncio.CancelledError:
                break
            except Exception as e:
                print(f"监控循环错误: {e}")
                await asyncio.sleep(self.polling_interval)

    async def _check_for_updates(self):
        """检查数据库更新并推送"""
        with get_db_context() as db:
            all_identifiers_result = db.execute(
                select(MonitoredData.identifier).distinct()
            ).scalars().all()
            all_identifiers = set(all_identifiers_result)

            active_identifiers = set(self.manager.get_all_identifiers())
            identifiers_to_check = all_identifiers | active_identifiers

            for identifier in identifiers_to_check:
                try:
                    last_time = self.last_check_time.get(identifier)

                    if last_time:
                        query = select(MonitoredData).where(
                            MonitoredData.identifier == identifier,
                            MonitoredData.updated_at > last_time
                        )
                    else:
                        query = select(MonitoredData).where(
                            MonitoredData.identifier == identifier
                        )

                    results = db.execute(query).scalars().all()

                    for record in results:
                        data_update = {
                            "event": "data_update",
                            "identifier": record.identifier,
                            "data": {
                                "id": record.id,
                                "data_type": record.data_type,
                                "data_value": record.data_value,
                                "unit": record.unit,
                                "location": record.location,
                                "status": record.status,
                                "description": record.description,
                                "created_at": record.created_at.isoformat() if record.created_at else None,
                                "updated_at": record.updated_at.isoformat() if record.updated_at else None
                            }
                        }
                        await self.manager.send_to_identifier(data_update, identifier)

                    if results:
                        valid_results = [r for r in results if r.updated_at is not None]
                        if valid_results:
                            latest_record = max(valid_results, key=lambda x: x.updated_at)
                            self.last_check_time[identifier] = latest_record.updated_at
                        elif not last_time:
                            self.last_check_time[identifier] = datetime.utcnow()
                    elif not last_time:
                        latest_record_query = db.execute(
                            select(MonitoredData).where(
                                MonitoredData.identifier == identifier
                            ).order_by(MonitoredData.updated_at.desc()).limit(1)
                        ).scalars().first()
                        if latest_record_query and latest_record_query.updated_at:
                            self.last_check_time[identifier] = latest_record_query.updated_at
                        else:
                            self.last_check_time[identifier] = datetime.utcnow()

                except Exception as e:
                    print(f"检查 {identifier} 的更新时出错: {e}")

    async def notify_data_change(self, identifier: str, operation: str, data_id: int, data_details: dict):
        """
        主动通知数据变更

        Args:
            identifier: 目标标识符
            operation: 操作类型 ('create', 'update', 'delete')
            data_id: 数据ID
            data_details: 数据详情
        """
        message = {
            "event": "data_change",
            "operation": operation,
            "identifier": identifier,
            "data_id": data_id,
            "data": data_details,
            "timestamp": datetime.utcnow().isoformat()
        }
        await self.manager.send_to_identifier(message, identifier)

    async def notify_new_data(self, identifier: str, data_record: MonitoredData):
        """
        通知新数据创建

        Args:
            identifier: 目标标识符
            data_record: 新创建的数据记录
        """
        await self.notify_data_change(identifier, "create", data_record.id, {
            "identifier": data_record.identifier,
            "data_type": data_record.data_type,
            "data_value": data_record.data_value,
            "unit": data_record.unit,
            "location": data_record.location,
            "status": data_record.status,
            "description": data_record.description
        })

    async def notify_data_update(self, identifier: str, data_record: MonitoredData):
        """
        通知数据更新

        Args:
            identifier: 目标标识符
            data_record: 更新的数据记录
        """
        await self.notify_data_change(identifier, "update", data_record.id, {
            "identifier": data_record.identifier,
            "data_type": data_record.data_type,
            "data_value": data_record.data_value,
            "unit": data_record.unit,
            "location": data_record.location,
            "status": data_record.status,
            "description": data_record.description
        })

    async def notify_data_deleted(self, identifier: str, data_id: int):
        """
        通知数据删除

        Args:
            identifier: 目标标识符
            data_id: 被删除的数据ID
        """
        await self.notify_data_change(identifier, "delete", data_id, {})


db_monitor = DatabaseMonitor(manager)
