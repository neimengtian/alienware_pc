import logging
from typing import Dict, Any
from .base import BaseProcessor

logger = logging.getLogger(__name__)

class DefaultProcessor(BaseProcessor):
    async def process_message(self, message: Dict[str, Any]) -> bool:
        """处理单条消息"""
        try:
            # 1. 验证数据
            if not await self.validate_data(message):
                logger.warning(f"Invalid data for client {self.client_id}")
                return False

            # 2. 转换数据
            transformed_data = await self.transform_data(message)
            
            # 3. 清洗数据
            cleaned_data = await self.clean_data(transformed_data)
            
            # 4. 保存数据
            await self.db_client.save_data(cleaned_data)
            
            # 5. 发送处理结果
            await self.kafka_client.send_message({
                'client_id': self.client_id,
                'status': 'success',
                'data': cleaned_data
            })
            
            return True
            
        except Exception as e:
            logger.error(f"Error processing message for client {self.client_id}: {str(e)}")
            return False

    async def validate_data(self, data: Dict[str, Any]) -> bool:
        """验证数据"""
        try:
            # 实现数据验证逻辑
            required_fields = self.config.get('required_fields', [])
            for field in required_fields:
                if field not in data:
                    logger.warning(f"Missing required field: {field}")
                    return False
            return True
        except Exception as e:
            logger.error(f"Error validating data: {str(e)}")
            return False

    async def transform_data(self, data: Dict[str, Any]) -> Dict[str, Any]:
        """转换数据"""
        try:
            # 实现数据转换逻辑
            transformed = data.copy()
            
            # 添加处理时间戳
            transformed['processed_at'] = self.db_client.get_current_time()
            
            # 添加客户ID
            transformed['client_id'] = self.client_id
            
            return transformed
        except Exception as e:
            logger.error(f"Error transforming data: {str(e)}")
            raise

    async def clean_data(self, data: Dict[str, Any]) -> Dict[str, Any]:
        """清洗数据"""
        try:
            # 实现数据清洗逻辑
            cleaned = data.copy()
            
            # 移除空值
            cleaned = {k: v for k, v in cleaned.items() if v is not None}
            
            # 标准化字段名
            cleaned = {k.lower(): v for k, v in cleaned.items()}
            
            return cleaned
        except Exception as e:
            logger.error(f"Error cleaning data: {str(e)}")
            raise 