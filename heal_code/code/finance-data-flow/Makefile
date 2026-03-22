.PHONY: build test clean run-dev run-prod

# 变量定义
PYTHON = python3
DOCKER = docker
DOCKER_COMPOSE = docker-compose
IMAGE_NAME = finance-dataflow
IMAGE_TAG = latest

# 构建镜像
build:
	$(DOCKER) build -t $(IMAGE_NAME):$(IMAGE_TAG) -f docker/Dockerfile .

# 运行单元测试
test:
	$(PYTHON) -m pytest tests/ -v

# 运行数据质量测试
quality-test:
	$(PYTHON) -m pytest tests/quality/ -v

# 运行性能测试
performance-test:
	$(PYTHON) -m pytest tests/performance/ -v

# 清理构建文件
clean:
	find . -type d -name "__pycache__" -exec rm -r {} +
	find . -type f -name "*.pyc" -delete
	find . -type f -name "*.pyo" -delete
	find . -type f -name "*.pyd" -delete
	find . -type f -name ".coverage" -delete
	find . -type d -name "*.egg-info" -exec rm -r {} +
	find . -type d -name "*.egg" -exec rm -r {} +
	find . -type d -name ".pytest_cache" -exec rm -r {} +
	find . -type d -name ".coverage" -exec rm -r {} +
	find . -type d -name "htmlcov" -exec rm -r {} +

# 开发环境运行
run-dev:
	$(DOCKER_COMPOSE) -f docker/docker-compose.yml up -d

# 生产环境运行
run-prod:
	$(DOCKER_COMPOSE) -f docker/docker-compose.prod.yml up -d

# 停止服务
stop:
	$(DOCKER_COMPOSE) -f docker/docker-compose.yml down

# 查看日志
logs:
	$(DOCKER_COMPOSE) -f docker/docker-compose.yml logs -f

# 代码格式化
format:
	black ms/ tests/
	isort ms/ tests/

# 代码检查
lint:
	flake8 ms/ tests/
	mypy ms/ tests/

# 生成文档
docs:
	sphinx-build -b html docs/source docs/build

# 安装开发依赖
dev-install:
	pip install -r requirements-dev.txt

# 安装生产依赖
prod-install:
	pip install -r requirements.txt 