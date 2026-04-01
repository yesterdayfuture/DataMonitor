"""
FastAPI 主应用模块
提供RESTful API和WebSocket接口，实现数据管理和实时推送功能
"""
from fastapi import FastAPI, Depends, HTTPException, WebSocket, WebSocketDisconnect, Query
from fastapi.middleware.cors import CORSMiddleware
from sqlalchemy.orm import Session
from sqlalchemy import select, func
from typing import List, Optional, Dict
from datetime import datetime
import asyncio
import json

from database import (
    init_db, get_db, SessionLocal,
    MonitoredData, MonitoredDataCreate, MonitoredDataUpdate, MonitoredDataResponse,
    ConnectionRecord, ConnectionRecordResponse, StatisticsResponse,
    Base, engine
)
from websocket_manager import manager, db_monitor


app = FastAPI(
    title="实时数据监控系统",
    description="基于FastAPI和WebSocket的实时数据监控和推送系统",
    version="1.0.0"
)


app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.on_event("startup")
async def startup_event():
    """应用启动时初始化数据库和启动监控"""
    init_db()
    await db_monitor.start_monitoring()
    print("数据库初始化完成，监控服务已启动")


@app.on_event("shutdown")
async def shutdown_event():
    """应用关闭时停止监控"""
    await db_monitor.stop_monitoring()
    print("监控服务已停止")


@app.get("/")
async def root():
    """根路径，返回服务信息"""
    return {
        "message": "实时数据监控系统 API",
        "version": "1.0.0",
        "docs": "/docs",
        "websocket_endpoint": "/ws/{identifier}"
    }


@app.get("/api/health")
async def health_check():
    """健康检查接口"""
    return {
        "status": "healthy",
        "timestamp": datetime.utcnow().isoformat(),
        "database": "connected",
        "websocket_connections": len(manager.active_connections)
    }


@app.post("/api/monitored-data", response_model=MonitoredDataResponse, tags=["数据管理"])
async def create_monitored_data(
    data: MonitoredDataCreate,
    db: Session = Depends(get_db)
):
    """
    创建新的监控数据记录

    Args:
        data: 监控数据创建模型
        db: 数据库会话

    Returns:
        创建的数据记录
    """
    db_data = MonitoredData(**data.model_dump())
    db.add(db_data)
    db.commit()
    db.refresh(db_data)

    if manager.is_online(data.identifier):
        await db_monitor.notify_new_data(data.identifier, db_data)

    return db_data


@app.get("/api/monitored-data", tags=["数据管理"])
async def get_all_monitored_data(
    skip: int = Query(0, ge=0, description="跳过记录数"),
    limit: int = Query(100, ge=1, le=1000, description="返回记录数限制"),
    identifier: Optional[str] = Query(None, description="精准查询标识符"),
    keyword: Optional[str] = Query(None, description="模糊查询标识符关键字"),
    data_type: Optional[str] = Query(None, description="按数据类型过滤"),
    status: Optional[str] = Query(None, description="按状态过滤"),
    db: Session = Depends(get_db)
):
    """
    获取所有监控数据记录

    Args:
        skip: 跳过的记录数（分页）
        limit: 返回的最大记录数
        identifier: 精准查询标识符
        keyword: 模糊查询标识符关键字
        data_type: 可选的数据类型过滤器
        status: 可选的状态过滤器
        db: 数据库会话

    Returns:
        监控数据记录列表
    """
    query = select(MonitoredData)

    if identifier:
        query = query.where(MonitoredData.identifier == identifier)
    elif keyword:
        query = query.where(MonitoredData.identifier.ilike(f"%{keyword}%"))

    if data_type:
        query = query.where(MonitoredData.data_type == data_type)
    if status:
        query = query.where(MonitoredData.status == status)

    count_query = select(func.count()).select_from(query.subquery())
    total = db.execute(count_query).scalar() or 0

    query = query.offset(skip).limit(limit).order_by(MonitoredData.updated_at.desc())
    results = db.execute(query).scalars().all()

    return {"total": total, "data": results}


@app.get("/api/monitored-data/{data_id}", response_model=MonitoredDataResponse, tags=["数据管理"])
async def get_monitored_data(
    data_id: int,
    db: Session = Depends(get_db)
):
    """
    获取指定ID的监控数据记录

    Args:
        data_id: 数据记录ID
        db: 数据库会话

    Returns:
        监控数据记录

    Raises:
        HTTPException: 记录不存在时抛出404错误
    """
    result = db.query(MonitoredData).filter(MonitoredData.id == data_id).first()
    if not result:
        raise HTTPException(status_code=404, detail="数据记录不存在")
    return result


@app.put("/api/monitored-data/{data_id}", response_model=MonitoredDataResponse, tags=["数据管理"])
async def update_monitored_data(
    data_id: int,
    data: MonitoredDataUpdate,
    db: Session = Depends(get_db)
):
    """
    更新指定ID的监控数据记录

    Args:
        data_id: 数据记录ID
        data: 监控数据更新模型
        db: 数据库会话

    Returns:
        更新后的数据记录

    Raises:
        HTTPException: 记录不存在时抛出404错误
    """
    db_data = db.query(MonitoredData).filter(MonitoredData.id == data_id).first()
    if not db_data:
        raise HTTPException(status_code=404, detail="数据记录不存在")

    update_data = data.model_dump(exclude_unset=True)
    for key, value in update_data.items():
        setattr(db_data, key, value)

    db_data.updated_at = datetime.utcnow()
    db.commit()
    db.refresh(db_data)

    if manager.is_online(db_data.identifier):
        await db_monitor.notify_data_update(db_data.identifier, db_data)

    return db_data


@app.delete("/api/monitored-data/{data_id}", tags=["数据管理"])
async def delete_monitored_data(
    data_id: int,
    db: Session = Depends(get_db)
):
    """
    删除指定ID的监控数据记录

    Args:
        data_id: 数据记录ID
        db: 数据库会话

    Returns:
        删除成功消息

    Raises:
        HTTPException: 记录不存在时抛出404错误
    """
    db_data = db.query(MonitoredData).filter(MonitoredData.id == data_id).first()
    if not db_data:
        raise HTTPException(status_code=404, detail="数据记录不存在")

    identifier = db_data.identifier
    db.delete(db_data)
    db.commit()

    if manager.is_online(identifier):
        await db_monitor.notify_data_deleted(identifier, data_id)

    return {"message": "数据记录已删除", "id": data_id}


@app.get("/api/connections/online", tags=["连接管理"])
async def get_online_connections(
    skip: int = Query(0, ge=0, description="跳过记录数"),
    limit: int = Query(50, ge=1, le=500, description="返回记录数限制"),
    keyword: Optional[str] = Query(None, description="模糊搜索关键字")
):
    """
    获取当前在线的WebSocket连接列表（支持分页和模糊搜索）

    Args:
        skip: 跳过的记录数
        limit: 返回的最大记录数
        keyword: 模糊搜索关键字（匹配identifier）

    Returns:
        在线连接详情列表（带分页信息）
    """
    if keyword:
        all_connections = manager.search_connections(keyword)
    else:
        all_connections = manager.get_all_connections()

    total = len(all_connections)
    paginated = all_connections[skip:skip + limit]

    return {
        "total": total,
        "skip": skip,
        "limit": limit,
        "data": paginated
    }


@app.get("/api/connections/grouped", tags=["连接管理"])
async def get_grouped_connections(
    skip: int = Query(0, ge=0, description="跳过分组数"),
    limit: int = Query(50, ge=1, le=500, description="返回分组数限制"),
    keyword: Optional[str] = Query(None, description="模糊搜索关键字"),
    status: Optional[str] = Query(None, description="状态筛选: online, offline, all")
):
    """
    获取按标识符分组的连接列表（包含在线和离线记录）

    Args:
        skip: 跳过的分组数
        limit: 返回的最大分组数
        keyword: 模糊搜索关键字
        status: 状态筛选

    Returns:
        按标识符分组的连接列表
    """
    db = SessionLocal()
    try:
        query = select(ConnectionRecord)

        if keyword:
            query = query.where(ConnectionRecord.identifier.ilike(f"%{keyword}%"))

        if status == "online":
            query = query.where(ConnectionRecord.status == "online")
        elif status == "offline":
            query = query.where(ConnectionRecord.status == "offline")

        records = db.execute(query.order_by(ConnectionRecord.connected_at.desc())).scalars().all()

        identifier_groups: Dict[str, Dict] = {}
        for record in records:
            if record.identifier not in identifier_groups:
                identifier_groups[record.identifier] = {
                    "identifier": record.identifier,
                    "online_count": 0,
                    "offline_count": 0,
                    "connections": []
                }

            conn_data = {
                "id": record.id,
                "connection_id": record.connection_id,
                "identifier": record.identifier,
                "client_ip": record.client_ip,
                "connected_at": record.connected_at.isoformat() if record.connected_at else None,
                "disconnected_at": record.disconnected_at.isoformat() if record.disconnected_at else None,
                "total_messages_sent": record.total_messages_sent,
                "total_messages_received": record.total_messages_received,
                "status": record.status,
                "is_online": record.status == "online"
            }
            identifier_groups[record.identifier]["connections"].append(conn_data)

            if record.status == "online":
                identifier_groups[record.identifier]["online_count"] += 1
            else:
                identifier_groups[record.identifier]["offline_count"] += 1

        all_groups = list(identifier_groups.values())
        total = len(all_groups)
        paginated_groups = all_groups[skip:skip + limit]

        return {
            "total": total,
            "skip": skip,
            "limit": limit,
            "data": paginated_groups
        }
    finally:
        db.close()


@app.get("/api/connections/records", tags=["连接管理"])
async def get_all_connection_records(
    skip: int = Query(0, ge=0, description="跳过记录数"),
    limit: int = Query(50, ge=1, le=500, description="返回记录数限制"),
    keyword: Optional[str] = Query(None, description="模糊搜索关键字"),
    status: Optional[str] = Query(None, description="状态筛选: online, offline, all")
):
    """
    获取所有连接记录（包含在线和离线的，支持分页和筛选）

    Args:
        skip: 跳过的记录数
        limit: 返回的最大记录数
        keyword: 模糊搜索关键字（匹配identifier）
        status: 状态筛选

    Returns:
        所有连接记录列表（带分页信息）
    """
    db = SessionLocal()
    try:
        base_query = select(ConnectionRecord)

        if keyword:
            base_query = base_query.where(ConnectionRecord.identifier.ilike(f"%{keyword}%"))

        if status == "online":
            base_query = base_query.where(ConnectionRecord.status == "online")
        elif status == "offline":
            base_query = base_query.where(ConnectionRecord.status == "offline")

        total_result = db.execute(select(func.count()).select_from(base_query.subquery()))
        total = total_result.scalar() or 0

        online_count_query = select(ConnectionRecord)
        if keyword:
            online_count_query = online_count_query.where(ConnectionRecord.identifier.ilike(f"%{keyword}%"))
        online_count_result = db.execute(
            select(func.count()).select_from(online_count_query.subquery()).where(ConnectionRecord.status == "online")
        )
        online_count = online_count_result.scalar() or 0

        query = base_query.order_by(ConnectionRecord.connected_at.desc()).offset(skip).limit(limit)
        records = db.execute(query).scalars().all()

        result = []
        for record in records:
            record_dict = {
                "id": record.id,
                "connection_id": record.connection_id,
                "identifier": record.identifier,
                "client_ip": record.client_ip,
                "connected_at": record.connected_at.isoformat() if record.connected_at else None,
                "disconnected_at": record.disconnected_at.isoformat() if record.disconnected_at else None,
                "total_messages_sent": record.total_messages_sent,
                "total_messages_received": record.total_messages_received,
                "status": record.status,
                "is_online": record.status == "online"
            }
            result.append(record_dict)

        return {
            "total": total,
            "online_count": online_count,
            "skip": skip,
            "limit": limit,
            "data": result
        }
    finally:
        db.close()


@app.post("/api/connections/kick", tags=["连接管理"])
async def kick_connection(
    connection_id: str = Query(..., description="要踢出的连接ID")
):
    """
    踢出指定的单个连接

    Args:
        connection_id: 要踢出的连接ID

    Returns:
        操作结果
    """
    if connection_id not in manager.active_connections:
        raise HTTPException(status_code=404, detail="连接不存在或已离线")

    identifier = manager.connection_info[connection_id]["identifier"]
    await manager.disconnect_by_identifier(identifier, connection_id)

    return {
        "message": "连接已被踢出",
        "connection_id": connection_id,
        "identifier": identifier
    }


@app.post("/api/connections/kick-by-identifier", tags=["连接管理"])
async def kick_by_identifier(
    identifier: str = Query(..., description="标识符"),
    connection_id: Optional[str] = Query(None, description="可选，指定连接ID")
):
    """
    根据标识符踢出连接

    Args:
        identifier: 标识符
        connection_id: 可选，指定要踢出的连接ID

    Returns:
        操作结果
    """
    if not manager.is_online(identifier):
        raise HTTPException(status_code=404, detail="该标识符没有在线连接")

    count = manager.get_identifier_count(identifier)
    await manager.disconnect_by_identifier(identifier, connection_id)

    return {
        "message": f"已踢出 {identifier} 的连接",
        "identifier": identifier,
        "kicked_count": 1 if connection_id else count
    }


@app.post("/api/connections/kick-all", tags=["连接管理"])
async def kick_all_connections():
    """
    踢出所有在线连接

    Returns:
        操作结果
    """
    total = len(manager.active_connections)
    await manager.disconnect_all()

    return {
        "message": "已踢出所有连接",
        "kicked_count": total
    }


@app.get("/api/connections", response_model=List[ConnectionRecordResponse], tags=["连接管理"])
async def get_connection_records(
    skip: int = Query(0, ge=0, description="跳过记录数"),
    limit: int = Query(100, ge=1, le=1000, description="返回记录数限制"),
    status: Optional[str] = Query(None, description="按状态过滤"),
    db: Session = Depends(get_db)
):
    """
    获取WebSocket连接记录

    Args:
        skip: 跳过的记录数（分页）
        limit: 返回的最大记录数
        status: 可选的状态过滤器（online/offline）
        db: 数据库会话

    Returns:
        连接记录列表
    """
    query = select(ConnectionRecord)

    if status:
        query = query.where(ConnectionRecord.status == status)

    query = query.offset(skip).limit(limit).order_by(ConnectionRecord.connected_at.desc())
    results = db.execute(query).scalars().all()
    return results


@app.get("/api/connections/history/{identifier}", tags=["连接管理"])
async def get_connection_history(
    identifier: str,
    db: Session = Depends(get_db)
):
    """
    获取指定标识符的连接历史记录

    Args:
        identifier: 连接的唯一标识符
        db: 数据库会话

    Returns:
        连接记录详情
    """
    records = db.query(ConnectionRecord).filter(
        ConnectionRecord.identifier == identifier
    ).order_by(ConnectionRecord.connected_at.desc()).all()

    if not records:
        raise HTTPException(status_code=404, detail="没有该标识符的连接记录")

    is_online = manager.is_online(identifier)
    current_connections = manager.get_connections_by_identifier(identifier) if is_online else []

    return {
        "identifier": identifier,
        "is_online": is_online,
        "current_connection_count": len(current_connections),
        "current_connections": current_connections,
        "history": [
            {
                "id": r.id,
                "client_ip": r.client_ip,
                "connected_at": r.connected_at.isoformat() if r.connected_at else None,
                "disconnected_at": r.disconnected_at.isoformat() if r.disconnected_at else None,
                "total_messages_sent": r.total_messages_sent,
                "total_messages_received": r.total_messages_received,
                "status": r.status
            }
            for r in records
        ]
    }


@app.delete("/api/connections/{identifier}", tags=["连接管理"])
async def delete_connection_record(
    identifier: str,
    db: Session = Depends(get_db)
):
    """
    删除指定标识符的连接记录

    Args:
        identifier: 连接的唯一标识符
        db: 数据库会话

    Returns:
        删除成功消息
    """
    record = db.query(ConnectionRecord).filter(
        ConnectionRecord.identifier == identifier
    ).first()

    if not record:
        raise HTTPException(status_code=404, detail="连接记录不存在")

    db.delete(record)
    db.commit()

    return {"message": "连接记录已删除", "identifier": identifier}


@app.get("/api/statistics", response_model=StatisticsResponse, tags=["统计"])
async def get_statistics(db: Session = Depends(get_db)):
    """
    获取系统统计信息

    Returns:
        系统统计信息
    """
    total_connections = db.query(ConnectionRecord).count()
    online_connections = len(manager.active_connections)
    offline_connections = db.query(ConnectionRecord).filter(
        ConnectionRecord.status == "offline"
    ).count()

    total_data_records = db.query(MonitoredData).count()
    active_data_records = db.query(MonitoredData).filter(
        MonitoredData.status == "active"
    ).count()
    alert_data_records = db.query(MonitoredData).filter(
        MonitoredData.status == "alert"
    ).count()

    return StatisticsResponse(
        total_connections=total_connections,
        online_connections=online_connections,
        offline_connections=offline_connections,
        total_data_records=total_data_records,
        active_data_records=active_data_records,
        alert_data_records=alert_data_records
    )


@app.websocket("/ws/{identifier}")
async def websocket_endpoint(
    websocket: WebSocket,
    identifier: str
):
    """
    WebSocket连接端点

    Args:
        websocket: WebSocket连接对象
        identifier: 客户端提供的唯一标识符，用于标识和路由消息
    """
    connection_id = await manager.connect(websocket, identifier)

    try:
        await websocket.send_json({
            "event": "connected",
            "message": "连接已建立",
            "identifier": identifier,
            "connection_id": connection_id,
            "timestamp": datetime.utcnow().isoformat()
        })

        while True:
            data = await websocket.receive_text()

            try:
                message = json.loads(data)
                await manager.receive_message(connection_id, message)

                if message.get("type") == "ping":
                    await manager.send_personal_message({
                        "event": "pong",
                        "timestamp": datetime.utcnow().isoformat()
                    }, connection_id)

                elif message.get("type") == "get_data":
                    with SessionLocal() as db:
                        records = db.query(MonitoredData).filter(
                            MonitoredData.identifier == identifier
                        ).all()
                        await manager.send_personal_message({
                            "event": "data_snapshot",
                            "identifier": identifier,
                            "data": [
                                {
                                    "id": r.id,
                                    "data_type": r.data_type,
                                    "data_value": r.data_value,
                                    "unit": r.unit,
                                    "location": r.location,
                                    "status": r.status,
                                    "description": r.description,
                                    "created_at": r.created_at.isoformat(),
                                    "updated_at": r.updated_at.isoformat()
                                }
                                for r in records
                            ],
                            "timestamp": datetime.utcnow().isoformat()
                        }, connection_id)

                elif message.get("type") == "subscribe":
                    data_type = message.get("data_type")
                    if data_type:
                        with SessionLocal() as db:
                            records = db.query(MonitoredData).filter(
                                MonitoredData.identifier == identifier,
                                MonitoredData.data_type == data_type
                            ).all()
                            await manager.send_personal_message({
                                "event": "subscription_data",
                                "data_type": data_type,
                                "data": [
                                    {
                                        "id": r.id,
                                        "data_value": r.data_value,
                                        "unit": r.unit,
                                        "location": r.location,
                                        "status": r.status,
                                        "updated_at": r.updated_at.isoformat()
                                    }
                                    for r in records
                                ],
                                "timestamp": datetime.utcnow().isoformat()
                            }, connection_id)

            except json.JSONDecodeError:
                await manager.send_personal_message({
                    "event": "error",
                    "message": "无效的JSON格式",
                    "timestamp": datetime.utcnow().isoformat()
                }, connection_id)

    except WebSocketDisconnect:
        manager.disconnect(connection_id)
        print(f"客户端 {identifier} (连接ID: {connection_id}) 已断开连接")
    except Exception as e:
        print(f"WebSocket错误 ({identifier}, 连接ID: {connection_id}): {e}")
        manager.disconnect(connection_id)


@app.get("/api/identifiers", tags=["连接管理"])
async def get_all_identifiers():
    """
    获取所有已注册的标识符列表

    Returns:
        标识符列表及其在线状态
    """
    with SessionLocal() as db:
        records = db.query(ConnectionRecord.identifier).distinct().all()
        all_identifiers = [r[0] for r in records]

    return {
        "all_identifiers": all_identifiers,
        "online_identifiers": manager.get_all_identifiers(),
        "total_count": len(all_identifiers),
        "online_count": len(manager.active_connections)
    }


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
