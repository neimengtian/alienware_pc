import os
import yaml
from typing import Dict, Any
from dataclasses import dataclass

@dataclass
class Config:
    """配置类"""
    mode: str = 'realtime'  # 运行模式：realtime 或 batch
    kafka_brokers: str = ''
    kafka_topic: str = ''
    kafka_group_id: str = ''
    mysql_host: str = ''
    mysql_port: int = 3306
    mysql_user: str = ''
    mysql_password: str = ''
    mysql_database: str = ''
    clients: Dict[str, Any] = None

    @classmethod
    def from_yaml(cls, config_path: str) -> 'Config':
        """从YAML文件加载配置"""
        with open(config_path, 'r', encoding='utf-8') as f:
            config_data = yaml.safe_load(f)
        
        # 从环境变量覆盖配置
        config_data.update({
            'kafka_brokers': os.getenv('KAFKA_BROKERS', config_data.get('kafka_brokers', '')),
            'mysql_host': os.getenv('MYSQL_HOST', config_data.get('mysql_host', '')),
            'mysql_port': int(os.getenv('MYSQL_PORT', config_data.get('mysql_port', 3306))),
            'mysql_user': os.getenv('MYSQL_USER', config_data.get('mysql_user', '')),
            'mysql_password': os.getenv('MYSQL_PASSWORD', config_data.get('mysql_password', '')),
            'mysql_database': os.getenv('MYSQL_DATABASE', config_data.get('mysql_database', '')),
        })
        
        return cls(**config_data)

    def get_client_config(self, client_id: str) -> Dict[str, Any]:
        """获取客户特定配置"""
        if not self.clients or client_id not in self.clients:
            raise ValueError(f"Client {client_id} not found in configuration")
        return self.clients[client_id]

    def validate(self) -> bool:
        """验证配置是否有效"""
        required_fields = [
            'kafka_brokers',
            'kafka_topic',
            'kafka_group_id',
            'mysql_host',
            'mysql_user',
            'mysql_password',
            'mysql_database'
        ]
        
        for field in required_fields:
            if not getattr(self, field):
                raise ValueError(f"Missing required configuration: {field}")
        
        return True 