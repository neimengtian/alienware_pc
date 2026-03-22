import asyncio
import logging
from abc import ABC, abstractmethod
from typing import Dict, Any, Optional
from common.config import Config
from common.kafka_client import KafkaClient
from common.db_client import DBClient
from common.monitoring import Metrics

logger = logging.getLogger(__name__)

class BaseProcessor(ABC):
    def __init__(self, client_id: str, config: Dict[str, Any]):
        self.client_id = client_id
        self.config = config
        self.kafka_client = KafkaClient(config)
        self.db_client = DBClient(config)
        self.metrics = Metrics(client_id)
        self._running = False

    @abstractmethod
    async def process_message(self, message: Dict[str, Any]) -> bool:
        """处理单条消息"""
        pass

    @abstractmethod
    async def validate_data(self, data: Dict[str, Any]) -> bool:
        """验证数据"""
        pass

    @abstractmethod
    async def transform_data(self, data: Dict[str, Any]) -> Dict[str, Any]:
        """转换数据"""
        pass

    @abstractmethod
    async def clean_data(self, data: Dict[str, Any]) -> Dict[str, Any]:
        """清洗数据"""
        pass

    async def handle_error(self, error: Exception, message: Optional[Dict[str, Any]] = None):
        """处理错误"""
        logger.error(f"Error processing message for client {self.client_id}: {str(error)}")
        self.metrics.record_error()
        
        if message:
            # 发送到死信队列
            await self.kafka_client.send_to_dlq(message)
        
        # 记录错误日志
        logger.error(f"Error details: {str(error)}", exc_info=True)

    async def start(self):
        """启动处理器"""
        self._running = True
        try:
            while self._running:
                try:
                    # 从Kafka获取消息
                    message = await self.kafka_client.get_message()
                    if not message:
                        await asyncio.sleep(0.1)  # 避免空转
                        continue

                    # 记录开始处理时间
                    start_time = asyncio.get_event_loop().time()

                    # 处理消息
                    success = await self.process_message(message)
                    
                    # 记录处理时间
                    process_time = asyncio.get_event_loop().time() - start_time
                    self.metrics.record_processing_time(process_time)

                    if success:
                        self.metrics.record_success()
                    else:
                        self.metrics.record_failure()

                except Exception as e:
                    await self.handle_error(e, message)
                    continue

        except Exception as e:
            logger.error(f"Fatal error in processor for client {self.client_id}: {str(e)}")
            raise
        finally:
            await self.cleanup()

    async def cleanup(self):
        """清理资源"""
        self._running = False
        await self.kafka_client.close()
        await self.db_client.close()

    def stop(self):
        """停止处理器"""
        self._running = False 