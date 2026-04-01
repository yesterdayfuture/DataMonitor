# 实时数据监控系统

基于 FastAPI + WebSocket + Vue.js 的实时数据监控和推送系统

## 功能特性

- 🔗 **WebSocket 实时连接**: 支持基于唯一标识符的 WebSocket 连接
- 📊 **数据库监控**: 实时监控 SQLite 数据库变化并推送给前端
- 🔄 **连接隔离**: 不同标识符的连接相互独立，只有连接在线时才监控对应数据
- ⚡ **实时推送**: 数据变更即时推送到对应的客户端
- 📈 **连接管理**: 提供连接管理接口，支持查看在线/离线状态和统计信息
- 🛠️ **CRUD API**: 完整的数据增删改查接口

## 项目结构

```
stream_to_front/
├── backend/
│   ├── main.py              # FastAPI 主应用
│   ├── database.py          # 数据库模型和schemas
│   ├── websocket_manager.py # WebSocket连接管理器和数据库监控器
│   └── requirements.txt     # Python依赖
└── frontend/
    ├── index.html           # Vue.js前端应用
    ├── vite.config.js       # Vite配置
    └── package.json         # Node.js依赖
```

## 快速开始

### 后端启动

```bash
cd backend
pip install -r requirements.txt
python main.py
```

后端服务将在 http://localhost:8000 启动

### 前端启动

```bash
cd frontend
npm install
npm run dev
```

前端应用将在 http://localhost:3000 启动

## API 接口

### 数据管理

- `POST /api/monitored-data` - 创建监控数据
- `GET /api/monitored-data` - 获取所有数据
- `GET /api/monitored-data/{id}` - 获取单条数据
- `PUT /api/monitored-data/{id}` - 更新数据
- `DELETE /api/monitored-data/{id}` - 删除数据

### 连接管理

- `GET /api/connections` - 获取所有连接记录
- `GET /api/connections/online` - 获取在线连接
- `GET /api/connections/{identifier}` - 按标识符查询连接
- `DELETE /api/connections/{identifier}` - 删除连接记录
- `GET /api/identifiers` - 获取所有标识符

### 统计信息

- `GET /api/statistics` - 获取系统统计

### WebSocket

- `WS /ws/{identifier}` - 建立WebSocket连接

## WebSocket 消息协议

### 客户端发送消息

```javascript
// 心跳检测
{ "type": "ping" }

// 获取数据快照
{ "type": "get_data" }

// 订阅特定数据类型
{ "type": "subscribe", "data_type": "temperature" }
```

### 服务器推送消息

```javascript
// 连接成功
{ "event": "connected", "message": "连接已建立", "identifier": "xxx" }

// 数据更新
{ "event": "data_update", "identifier": "xxx", "data": {...} }

// 数据变更通知
{ "event": "data_change", "operation": "create|update|delete", "data": {...} }

// 数据快照
{ "event": "data_snapshot", "data": [...] }

// 心跳响应
{ "event": "pong" }
```

## 数据库表结构

### monitored_data (监控数据表)

| 字段 | 类型 | 说明 |
|------|------|------|
| id | INTEGER | 主键，自增 |
| identifier | VARCHAR(100) | 唯一标识符 |
| data_type | VARCHAR(50) | 数据类型 |
| data_value | VARCHAR(500) | 数据值 |
| unit | VARCHAR(20) | 单位 |
| location | VARCHAR(100) | 位置 |
| status | VARCHAR(20) | 状态 (active/inactive/alert) |
| description | TEXT | 描述 |
| created_at | DATETIME | 创建时间 |
| updated_at | DATETIME | 更新时间 |

### connection_records (连接记录表)

| 字段 | 类型 | 说明 |
|------|------|------|
| id | INTEGER | 主键，自增 |
| identifier | VARCHAR(100) | 唯一标识符 |
| client_ip | VARCHAR(50) | 客户端IP |
| connected_at | DATETIME | 连接时间 |
| disconnected_at | DATETIME | 断开时间 |
| total_messages_sent | INTEGER | 发送消息数 |
| total_messages_received | INTEGER | 接收消息数 |
| status | VARCHAR(20) | 状态 (online/offline) |
