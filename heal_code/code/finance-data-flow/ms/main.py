import asyncio
import logging
from typing import Dict, List
import click
from common.config import Config
from common.event_loop import EventLoop
from common.monitoring import setup_monitoring
from processors.base import BaseProcessor

# 配置日志
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

class DataFlow:
    def __init__(self, config: Config):
        self.config = config
        self.event_loop = EventLoop(config)
        self.processors: Dict[str, BaseProcessor] = {}
        self.setup_processors()

    def setup_processors(self):
        """初始化所有数据处理器"""
        for client_id, client_config in self.config.clients.items():
            processor = self._create_processor(client_id, client_config)
            if processor:
                self.processors[client_id] = processor

    def _create_processor(self, client_id: str, client_config: dict) -> BaseProcessor:
        """根据配置创建对应的数据处理器"""
        try:
            processor_type = client_config.get('processor_type', 'default')
            processor_class = self._get_processor_class(processor_type)
            return processor_class(client_id, client_config)
        except Exception as e:
            logger.error(f"Failed to create processor for client {client_id}: {str(e)}")
            return None

    def _get_processor_class(self, processor_type: str) -> type:
        """获取处理器类"""
        # 这里可以根据 processor_type 返回不同的处理器类
        from processors.default import DefaultProcessor
        return DefaultProcessor

    async def run(self):
        """运行数据流处理"""
        try:
            # 设置监控
            setup_monitoring()
            
            # 启动所有处理器
            tasks = []
            for processor in self.processors.values():
                tasks.append(processor.start())
            
            # 等待所有处理器完成
            await asyncio.gather(*tasks)
            
        except Exception as e:
            logger.error(f"Error in data flow: {str(e)}")
            raise

@click.group()
def cli():
    """金融数据清洗框架命令行工具"""
    pass

@cli.command()
@click.option('--mode', type=click.Choice(['realtime', 'batch']), default='realtime',
              help='运行模式：实时或批处理')
@click.option('--config', type=click.Path(exists=True), required=True,
              help='配置文件路径')
def run(mode: str, config: str):
    """运行数据清洗服务"""
    try:
        # 加载配置
        app_config = Config(config)
        app_config.mode = mode
        
        # 创建数据流实例
        data_flow = DataFlow(app_config)
        
        # 运行事件循环
        asyncio.run(data_flow.run())
        
    except Exception as e:
        logger.error(f"Failed to run data flow: {str(e)}")
        raise click.Abort()

@cli.command()
@click.option('--config', type=click.Path(exists=True), required=True,
              help='配置文件路径')
def test(config: str):
    """运行测试"""
    try:
        # 加载配置
        app_config = Config(config)
        
        # 运行测试
        import pytest
        pytest.main(['tests'])
        
    except Exception as e:
        logger.error(f"Failed to run tests: {str(e)}")
        raise click.Abort()

if __name__ == '__main__':
    cli() 