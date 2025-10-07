"""
数据库操作模块
负责MySQL数据库的连接、表创建、数据插入、查询和更新操作
执行流程: 2.0 - 数据持久化层
"""

import pymysql
from pymysql.cursors import DictCursor
from typing import List, Dict, Any, Optional
import logging
from contextlib import contextmanager
from config import db_config

# 配置日志
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class DatabaseManager:
    """
    数据库管理器类
    负责所有数据库操作，包括连接管理、表创建、数据CRUD操作
    """
    
    def __init__(self):
        """
        初始化数据库管理器
        执行流程: 2.1 - 数据库连接初始化
        """
        self.config = db_config
        self._ensure_database_exists()
        self._create_tables()
    
    def _ensure_database_exists(self):
        """
        确保数据库存在，如果不存在则创建
        执行流程: 2.1.1 - 数据库创建检查
        """
        try:
            # 连接到MySQL服务器（不指定数据库）
            connection = pymysql.connect(
                host=self.config.host,
                port=self.config.port,
                user=self.config.user,
                password=self.config.password,
                charset=self.config.charset
            )
            
            with connection.cursor() as cursor:
                # 创建数据库（如果不存在）
                cursor.execute(
                    f"CREATE DATABASE IF NOT EXISTS {self.config.database} "
                    f"CHARACTER SET {self.config.charset} COLLATE utf8mb4_unicode_ci"
                )
                logger.info(f"数据库 {self.config.database} 已确保存在")
            
            connection.commit()
            connection.close()
            
        except Exception as e:
            logger.error(f"创建数据库时出错: {e}")
            raise
    
    @contextmanager
    def get_connection(self):
        """
        获取数据库连接的上下文管理器
        执行流程: 2.1.2 - 获取数据库连接
        
        Yields:
            数据库连接对象
        """
        connection = None
        try:
            # 创建数据库连接
            connection = pymysql.connect(
                host=self.config.host,
                port=self.config.port,
                user=self.config.user,
                password=self.config.password,
                database=self.config.database,
                charset=self.config.charset,
                cursorclass=DictCursor  # 使用字典游标，返回字典格式的结果
            )
            yield connection
        except Exception as e:
            logger.error(f"数据库连接错误: {e}")
            raise
        finally:
            if connection:
                connection.close()
    
    def _create_tables(self):
        """
        创建必要的数据库表
        执行流程: 2.2 - 创建数据表结构
        """
        with self.get_connection() as conn:
            with conn.cursor() as cursor:
                # 创建原始句子表
                cursor.execute("""
                    CREATE TABLE IF NOT EXISTS sentences (
                        id VARCHAR(100) PRIMARY KEY COMMENT '句子ID',
                        sentence TEXT NOT NULL COMMENT '句子内容',
                        status ENUM('pending', 'processing', 'completed', 'failed') 
                            DEFAULT 'pending' COMMENT '处理状态',
                        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
                        updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP 
                            ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间',
                        INDEX idx_status (status),
                        INDEX idx_created_at (created_at)
                    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='原始句子表'
                """)
                
                # 创建分析结果表
                cursor.execute("""
                    CREATE TABLE IF NOT EXISTS analysis_results (
                        id INT AUTO_INCREMENT PRIMARY KEY COMMENT '自增ID',
                        sentence_id VARCHAR(100) NOT NULL COMMENT '句子ID（外键）',
                        sentence TEXT NOT NULL COMMENT '原句子内容',
                        score DECIMAL(3,2) NOT NULL COMMENT '相关度分数（0-1）',
                        type VARCHAR(50) NOT NULL COMMENT '类型（药名/症状/病名等）',
                        keywords JSON NOT NULL COMMENT '关键词列表（JSON格式）',
                        description TEXT COMMENT '判断依据',
                        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
                        FOREIGN KEY (sentence_id) REFERENCES sentences(id) 
                            ON DELETE CASCADE,
                        INDEX idx_sentence_id (sentence_id),
                        INDEX idx_score (score),
                        INDEX idx_type (type)
                    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='分析结果表'
                """)
                
                # 创建处理日志表
                cursor.execute("""
                    CREATE TABLE IF NOT EXISTS process_logs (
                        id INT AUTO_INCREMENT PRIMARY KEY COMMENT '自增ID',
                        batch_id VARCHAR(100) NOT NULL COMMENT '批次ID',
                        sentence_ids JSON NOT NULL COMMENT '本批次的句子ID列表',
                        status ENUM('success', 'failed') NOT NULL COMMENT '处理状态',
                        error_message TEXT COMMENT '错误信息',
                        api_response TEXT COMMENT 'API原始响应',
                        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
                        INDEX idx_batch_id (batch_id),
                        INDEX idx_status (status),
                        INDEX idx_created_at (created_at)
                    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='处理日志表'
                """)
                
            conn.commit()
            logger.info("数据表创建完成")
    
    def insert_sentences(self, sentences: List[Dict[str, str]]) -> int:
        """
        批量插入句子到数据库
        执行流程: 3.1 - 导入原始数据
        
        Args:
            sentences: 句子列表，每个元素是 {'id': ..., 'sentence': ...}
        
        Returns:
            成功插入的记录数
        """
        with self.get_connection() as conn:
            with conn.cursor() as cursor:
                # 使用INSERT IGNORE避免重复插入
                sql = """
                    INSERT IGNORE INTO sentences (id, sentence, status)
                    VALUES (%s, %s, 'pending')
                """
                
                # 准备批量插入的数据
                values = [(s['id'], s['sentence']) for s in sentences]
                
                # 执行批量插入
                affected_rows = cursor.executemany(sql, values)
                
            conn.commit()
            logger.info(f"成功插入 {affected_rows} 条句子记录")
            return affected_rows
    
    def get_pending_sentences(self, limit: int = 10) -> List[Dict[str, str]]:
        """
        获取待处理的句子
        执行流程: 4.1 - 获取待处理批次
        
        Args:
            limit: 获取的数量
        
        Returns:
            句子列表
        """
        with self.get_connection() as conn:
            with conn.cursor() as cursor:
                sql = """
                    SELECT id, sentence 
                    FROM sentences 
                    WHERE status = 'pending'
                    LIMIT %s
                """
                cursor.execute(sql, (limit,))
                results = cursor.fetchall()
                
            return results
    
    def update_sentence_status(
        self, 
        sentence_ids: List[str], 
        status: str
    ) -> int:
        """
        更新句子的处理状态
        执行流程: 4.2 - 更新处理状态
        
        Args:
            sentence_ids: 句子ID列表
            status: 新状态（pending/processing/completed/failed）
        
        Returns:
            更新的记录数
        """
        if not sentence_ids:
            return 0
        
        with self.get_connection() as conn:
            with conn.cursor() as cursor:
                # 构建IN子句的占位符
                placeholders = ','.join(['%s'] * len(sentence_ids))
                sql = f"""
                    UPDATE sentences 
                    SET status = %s, updated_at = CURRENT_TIMESTAMP
                    WHERE id IN ({placeholders})
                """
                
                # 执行更新
                affected_rows = cursor.execute(sql, [status] + sentence_ids)
                
            conn.commit()
            return affected_rows
    
    def insert_analysis_results(
        self, 
        results: List[Dict[str, Any]]
    ) -> int:
        """
        批量插入分析结果
        执行流程: 5.2 - 保存分析结果
        
        Args:
            results: 分析结果列表
        
        Returns:
            插入的记录数
        """
        if not results:
            return 0
        
        with self.get_connection() as conn:
            with conn.cursor() as cursor:
                sql = """
                    INSERT INTO analysis_results 
                    (sentence_id, sentence, score, type, keywords, description)
                    VALUES (%s, %s, %s, %s, %s, %s)
                """
                
                # 准备数据
                import json
                values = [
                    (
                        r['id'],
                        r['sentence'],
                        r['score'],
                        r['type'],
                        json.dumps(r['keywords'], ensure_ascii=False),
                        r.get('description', '')
                    )
                    for r in results
                ]
                
                # 批量插入
                affected_rows = cursor.executemany(sql, values)
                
            conn.commit()
            logger.info(f"成功插入 {affected_rows} 条分析结果")
            return affected_rows
    
    def log_batch_process(
        self, 
        batch_id: str, 
        sentence_ids: List[str],
        status: str,
        error_message: Optional[str] = None,
        api_response: Optional[str] = None
    ):
        """
        记录批次处理日志
        执行流程: 5.3 - 记录处理日志
        
        Args:
            batch_id: 批次ID
            sentence_ids: 句子ID列表
            status: 处理状态（success/failed）
            error_message: 错误信息（如果失败）
            api_response: API原始响应
        """
        with self.get_connection() as conn:
            with conn.cursor() as cursor:
                import json
                sql = """
                    INSERT INTO process_logs 
                    (batch_id, sentence_ids, status, error_message, api_response)
                    VALUES (%s, %s, %s, %s, %s)
                """
                
                cursor.execute(
                    sql,
                    (
                        batch_id,
                        json.dumps(sentence_ids, ensure_ascii=False),
                        status,
                        error_message,
                        api_response
                    )
                )
                
            conn.commit()
    
    def get_all_results(self) -> List[Dict[str, Any]]:
        """
        获取所有分析结果
        执行流程: 6.1 - 获取完整结果集
        
        Returns:
            所有分析结果的列表
        """
        with self.get_connection() as conn:
            with conn.cursor() as cursor:
                sql = """
                    SELECT 
                        sentence_id as id,
                        sentence,
                        score,
                        type,
                        keywords,
                        description,
                        created_at
                    FROM analysis_results
                    ORDER BY id
                """
                cursor.execute(sql)
                results = cursor.fetchall()
                
                # 解析JSON字段
                import json
                for r in results:
                    if isinstance(r['keywords'], str):
                        r['keywords'] = json.loads(r['keywords'])
                
                return results
    
    def get_processing_statistics(self) -> Dict[str, int]:
        """
        获取处理统计信息
        执行流程: 6.2 - 统计处理进度
        
        Returns:
            统计信息字典
        """
        with self.get_connection() as conn:
            with conn.cursor() as cursor:
                sql = """
                    SELECT 
                        status,
                        COUNT(*) as count
                    FROM sentences
                    GROUP BY status
                """
                cursor.execute(sql)
                results = cursor.fetchall()
                
                # 转换为字典格式
                stats = {r['status']: r['count'] for r in results}
                
                # 添加总数
                stats['total'] = sum(stats.values())
                
                return stats

    def get_and_update_pending_sentences(self, limit: int = 10) -> List[Dict[str, str]]:
        """
        原子性地获取待处理的句子并立即更新状态为processing
        执行流程: 4.1 - 原子性获取待处理批次
        
        Args:
            limit: 获取的数量
        
        Returns:
            句子列表
        """
        with self.get_connection() as conn:
            with conn.cursor() as cursor:
                # 使用事务确保原子性
                cursor.execute("START TRANSACTION")
                
                try:
                    # 获取待处理的句子
                    sql = """
                        SELECT id, sentence 
                        FROM sentences 
                        WHERE status = 'pending'
                        LIMIT %s
                        FOR UPDATE
                    """
                    cursor.execute(sql, (limit,))
                    results = cursor.fetchall()
                    
                    if results:
                        # 立即更新状态为processing
                        sentence_ids = [r['id'] for r in results]
                        placeholders = ','.join(['%s'] * len(sentence_ids))
                        update_sql = f"""
                            UPDATE sentences 
                            SET status = 'processing', updated_at = CURRENT_TIMESTAMP
                            WHERE id IN ({placeholders})
                        """
                        cursor.execute(update_sql, sentence_ids)
                    
                    conn.commit()
                    return results
                    
                except Exception as e:
                    conn.rollback()
                    raise e


if __name__ == "__main__":
    # 测试数据库连接
    try:
        db = DatabaseManager()
        stats = db.get_processing_statistics()
        print(f"数据库连接成功，当前统计: {stats}")
    except Exception as e:
        print(f"数据库连接失败: {e}")

