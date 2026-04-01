"""
数据库模型模块
定义SQLAlchemy ORM模型和Pydantic schemas，用于数据表结构和数据验证
"""
from sqlalchemy import create_engine, Column, Integer, String, Float, DateTime, Text, select, update, delete
from sqlalchemy.ext.declarative import declarative_base
from sqlalchemy.orm import sessionmaker, Session
from pydantic import BaseModel, Field
from datetime import datetime
from typing import Optional, List, Dict, Any
from contextlib import contextmanager


DATABASE_URL = "sqlite:///./stream_to_front.db"
Base = declarative_base()


class MonitoredData(Base):
    """
    监控数据表模型
    用于存储需要被监控的数据记录，支持WebSocket实时推送
    """
    __tablename__ = "monitored_data"

    id = Column(Integer, primary_key=True, index=True, autoincrement=True)
    identifier = Column(String(100), index=True, nullable=False, comment="唯一标识符，用于关联WebSocket连接")
    data_type = Column(String(50), nullable=False, comment="数据类型，如'temperature', 'pressure'等")
    data_value = Column(String(500), nullable=False, comment="数据值，存储为字符串格式")
    unit = Column(String(20), nullable=True, comment="数据单位")
    location = Column(String(100), nullable=True, comment="位置信息")
    status = Column(String(20), default="active", comment="数据状态：active, inactive, alert")
    description = Column(Text, nullable=True, comment="数据描述")
    created_at = Column(DateTime, default=datetime.utcnow, comment="创建时间")
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow, comment="更新时间")


class ConnectionRecord(Base):
    """
    连接记录表模型
    用于存储WebSocket连接的历史记录和统计信息
    """
    __tablename__ = "connection_records"

    id = Column(Integer, primary_key=True, index=True, autoincrement=True)
    connection_id = Column(String(100), index=True, nullable=False, unique=True, comment="WebSocket连接ID")
    identifier = Column(String(100), index=True, nullable=False, comment="唯一标识符")
    client_ip = Column(String(50), nullable=True, comment="客户端IP地址")
    connected_at = Column(DateTime, default=datetime.utcnow, comment="连接建立时间")
    disconnected_at = Column(DateTime, nullable=True, comment="连接断开时间")
    total_messages_sent = Column(Integer, default=0, comment="发送的消息总数")
    total_messages_received = Column(Integer, default=0, comment="接收的消息总数")
    status = Column(String(20), default="online", comment="连接状态：online, offline")


engine = create_engine(DATABASE_URL, connect_args={"check_same_thread": False})
SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)


def init_db():
    """初始化数据库，创建所有表"""
    Base.metadata.create_all(bind=engine)


def get_db():
    """获取数据库会话的依赖函数"""
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()


@contextmanager
def get_db_context():
    """上下文管理器方式的数据库会话获取"""
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()


class MonitoredDataCreate(BaseModel):
    """创建监控数据的Pydantic模型"""
    identifier: str = Field(..., description="唯一标识符")
    data_type: str = Field(..., description="数据类型")
    data_value: str = Field(..., description="数据值")
    unit: Optional[str] = Field(None, description="数据单位")
    location: Optional[str] = Field(None, description="位置信息")
    status: str = Field("active", description="数据状态")
    description: Optional[str] = Field(None, description="数据描述")


class MonitoredDataUpdate(BaseModel):
    """更新监控数据的Pydantic模型"""
    identifier: Optional[str] = Field(None, description="唯一标识符")
    data_type: Optional[str] = Field(None, description="数据类型")
    data_value: Optional[str] = Field(None, description="数据值")
    unit: Optional[str] = Field(None, description="数据单位")
    location: Optional[str] = Field(None, description="位置信息")
    status: Optional[str] = Field(None, description="数据状态")
    description: Optional[str] = Field(None, description="数据描述")


class MonitoredDataResponse(BaseModel):
    """监控数据的响应模型"""
    id: int
    identifier: str
    data_type: str
    data_value: str
    unit: Optional[str]
    location: Optional[str]
    status: str
    description: Optional[str]
    created_at: datetime
    updated_at: datetime

    class Config:
        from_attributes = True


class ConnectionRecordResponse(BaseModel):
    """连接记录的响应模型"""
    id: int
    connection_id: str
    identifier: str
    client_ip: Optional[str]
    connected_at: datetime
    disconnected_at: Optional[datetime]
    total_messages_sent: int
    total_messages_received: int
    status: str
    is_online: bool = False

    class Config:
        from_attributes = True


class StatisticsResponse(BaseModel):
    """统计信息的响应模型"""
    total_connections: int
    online_connections: int
    offline_connections: int
    total_data_records: int
    active_data_records: int
    alert_data_records: int
