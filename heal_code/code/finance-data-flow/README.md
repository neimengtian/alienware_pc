# 金融数据清洗框架

## 项目简介
这是一个基于事件驱动的金融数据清洗框架，支持多客户、多项目的数据清洗流程。框架采用微服务架构，支持实时和批处理两种模式。

## 系统架构

### 核心组件
- 事件驱动引擎
- 数据清洗管道
- 客户项目管理
- 数据质量监控
- 错误处理机制

### 运行模式
1. 实时模式（Real-time）
   - 低延迟处理
   - 单条数据处理
   - 适合实时数据清洗

2. 批处理模式（Batch）
   - 高吞吐量
   - 批量数据处理
   - 适合历史数据清洗

## 目录结构
```
finance-data-flow/
├── ms/                    # 核心服务模块
│   ├── clients/          # 客户特定模块
│   ├── common/           # 公共组件
│   ├── models/           # 数据模型
│   └── processors/       # 数据处理器
├── tests/                # 测试用例
├── docs/                 # 文档
├── configs/              # 配置文件
├── scripts/              # 脚本工具
└── docker/               # Docker 相关文件
```

## 开发指南

### 环境要求
- Python 3.8+
- Docker & Docker Compose
- MySQL 8.0+
- Kafka 2.8+

### 本地开发
1. 克隆项目
```bash
git clone [项目地址]
cd finance-data-flow
```

2. 安装依赖
```bash
pip install -r requirements.txt
```

3. 配置环境变量
```bash
cp .env.example .env
# 编辑 .env 文件配置必要的环境变量
```

4. 启动开发环境
```bash
docker-compose -f docker-compose.dev.yml up -d
```

### 测试
```bash
# 运行单元测试
make test

# 运行数据质量测试
make quality-test

# 运行性能测试
make performance-test
```

## 部署指南

### 生产环境部署
1. 构建镜像
```bash
make build
```

2. 部署服务
```bash
docker-compose -f docker-compose.prod.yml up -d
```

### 监控和维护
- 日志查看：`docker-compose logs -f [服务名]`
- 服务状态：`docker-compose ps`
- 资源监控：通过 Prometheus + Grafana 监控系统

## 客户项目管理

### 添加新客户
1. 在 `ms/clients/` 下创建客户目录
2. 实现客户特定的数据处理器
3. 配置客户特定的数据清洗规则
4. 更新配置文件

### 数据清洗流程
1. 数据接收
2. 数据验证
3. 数据转换
4. 数据清洗
5. 数据输出
6. 质量检查

## 错误处理
- 死信队列处理
- 重试机制
- 错误通知
- 数据回滚

## 监控指标
- 处理延迟
- 数据质量
- 系统资源使用
- 错误率统计

## 维护指南
- 日常维护
- 故障处理
- 性能优化
- 数据备份 