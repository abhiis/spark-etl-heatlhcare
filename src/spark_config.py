"""
Spark Configuration and Session Management
"""
import os
import findspark
from pyspark.sql import SparkSession
from pyspark.conf import SparkConf
import yaml
import logging

logger = logging.getLogger(__name__)

class SparkManager:
    """Manages Spark session and configuration"""
    
    def __init__(self, config_path: str = "config/spark_config.yaml"):
        self.config_path = config_path
        self.spark = None
        self.config = self._load_config()
        
    def _load_config(self) -> dict:
        """Load Spark configuration from YAML file"""
        try:
            with open(self.config_path, 'r') as file:
                config = yaml.safe_load(file)
            logger.info(f"Loaded Spark configuration from {self.config_path}")
            return config
        except FileNotFoundError:
            logger.warning(f"Config file {self.config_path} not found, using defaults")
            return self._get_default_config()
    
    def _get_default_config(self) -> dict:
        """Get default Spark configuration"""
        return {
            'app_name': 'HealthcareETLPipeline',
            'master': 'local[*]',
            'config': {
                'spark.sql.adaptive.enabled': 'true',
                'spark.sql.adaptive.coalescePartitions.enabled': 'true',
                'spark.serializer': 'org.apache.spark.serializer.KryoSerializer',
                'spark.sql.execution.arrow.pyspark.enabled': 'true',
                'spark.sql.adaptive.skewJoin.enabled': 'true',
                'spark.sql.adaptive.localShuffleReader.enabled': 'true',
                'spark.sql.adaptive.optimizer.excludedRules': '',
                'spark.sql.adaptive.advisoryPartitionSizeInBytes': '128MB',
                'spark.sql.adaptive.skewJoin.skewedPartitionFactor': '5',
                'spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes': '256MB'
            }
        }
    
    def create_session(self) -> SparkSession:
        """Create and configure Spark session"""
        try:
            # Initialize findspark
            findspark.init()
            
            # Create Spark configuration
            conf = SparkConf()
            conf.setAppName(self.config['app_name'])
            conf.setMaster(self.config['master'])
            
            # Set additional configurations
            for key, value in self.config['config'].items():
                conf.set(key, value)
            
            # Create Spark session
            self.spark = SparkSession.builder \
                .config(conf=conf) \
                .enableHiveSupport() \
                .getOrCreate()
            
            # Set log level
            self.spark.sparkContext.setLogLevel("WARN")
            
            logger.info(f"✅ Spark session created successfully")
            logger.info(f"App Name: {self.config['app_name']}")
            logger.info(f"Master: {self.config['master']}")
            logger.info(f"Spark Version: {self.spark.version}")
            
            return self.spark
            
        except Exception as e:
            logger.error(f"❌ Failed to create Spark session: {e}")
            raise
    
    def get_session(self) -> SparkSession:
        """Get existing Spark session or create new one"""
        if self.spark is None:
            return self.create_session()
        return self.spark
    
    def stop_session(self):
        """Stop Spark session"""
        if self.spark:
            self.spark.stop()
            self.spark = None
            logger.info("🛑 Spark session stopped")
    
    def get_spark_info(self) -> dict:
        """Get Spark session information"""
        if not self.spark:
            return {"error": "No active Spark session"}
        
        return {
            "app_name": self.spark.conf.get("spark.app.name"),
            "master": self.spark.conf.get("spark.master"),
            "version": self.spark.version,
            "default_parallelism": self.spark.sparkContext.defaultParallelism,
            "total_cores": self.spark.sparkContext._conf.get("spark.executor.cores", "N/A"),
            "driver_memory": self.spark.conf.get("spark.driver.memory", "N/A"),
            "executor_memory": self.spark.conf.get("spark.executor.memory", "N/A")
        }

