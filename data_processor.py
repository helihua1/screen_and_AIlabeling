"""
数据处理模块
负责数据的读取、批量处理、并发控制和结果导出
执行流程: 3.0 - 数据处理协调层
"""

import asyncio
import logging
import pandas as pd
from typing import List, Dict, Any, Optional
from datetime import datetime
from concurrent.futures import ThreadPoolExecutor
import uuid

from database import DatabaseManager
from api_client import DeepSeekAPIClient
from config import process_config

# 配置日志
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class DataProcessor:
    """
    数据处理器类
    协调整个数据处理流程，包括数据加载、批量处理、并发控制
    """
    
    def __init__(self):
        """
        初始化数据处理器
        执行流程: 3.0.1 - 初始化处理器组件
        """
        self.db = DatabaseManager()
        self.api_client = DeepSeekAPIClient()
        self.config = process_config
        # 创建信号量控制并发数量
        self.semaphore = asyncio.Semaphore(self.config.max_concurrent_batches)
    
    def load_data_from_dataframe(self, df: pd.DataFrame) -> int:
        """
        从DataFrame加载数据到数据库
        执行流程: 3.1 - 导入原始数据
        
        Args:
            df: 包含id和sentence列的DataFrame
        
        Returns:
            导入的记录数
        """
        logger.info(f"开始加载数据，总行数: {len(df)}")
        
        # 验证DataFrame格式
        if 'id' not in df.columns:
            # 如果没有id列，使用索引作为id
            df['id'] = df.index.astype(str)
            logger.warning("DataFrame缺少id列，使用索引作为ID")
        
        # 假设第二列是句子（如果不是，需要调整）
        sentence_column = None
        for col in df.columns:
            if col != 'id':
                sentence_column = col
                break
        
        if sentence_column is None:
            raise ValueError("DataFrame中找不到句子列")
        
        # 重命名列以标准化
        df_processed = df[['id', sentence_column]].copy()
        df_processed.columns = ['id', 'sentence']
        
        # 转换为字典列表
        sentences = df_processed.to_dict('records')
        
        # 批量插入数据库
        batch_size = 1000  # 每批插入1000条
        total_inserted = 0
        
        for i in range(0, len(sentences), batch_size):
            batch = sentences[i:i + batch_size]
            inserted = self.db.insert_sentences(batch)
            total_inserted += inserted
            logger.info(f"已插入 {total_inserted}/{len(sentences)} 条记录")
        
        logger.info(f"数据加载完成，总计插入 {total_inserted} 条记录")
        return total_inserted
    
    def load_data_from_csv(self, csv_path: str) -> int:
        """
        从CSV文件加载数据
        执行流程: 3.1 - 导入原始数据（CSV方式）
        
        Args:
            csv_path: CSV文件路径
        
        Returns:
            导入的记录数
        """
        logger.info(f"从CSV加载数据: {csv_path}")
        
        try:
            # 读取CSV文件
            df = pd.read_csv(csv_path, encoding=self.config.input_encoding)
            logger.info(f"成功读取CSV文件，行数: {len(df)}")
            
            # 调用DataFrame加载方法
            return self.load_data_from_dataframe(df)
            
        except Exception as e:
            logger.error(f"加载CSV文件失败: {e}")
            raise
    
    async def process_single_batch(
        self, 
        batch_id: str, 
        sentences: List[Dict[str, str]]
    ) -> bool:
        """
        处理单个批次（带并发控制）
        执行流程: 4.0 - API交互层（单批次）
        
        Args:
            batch_id: 批次ID
            sentences: 句子列表
        
        Returns:
            是否处理成功
        """
        # 使用信号量控制并发
        async with self.semaphore:
            try:
                # 提取句子ID列表
                sentence_ids = [s['id'] for s in sentences]
                
                # 更新状态为处理中
                self.db.update_sentence_status(sentence_ids, 'processing')
                
                logger.info(
                    f"批次 {batch_id} 开始处理，句子数量: {len(sentences)}"
                )
                
                # 调用API分析
                results = await self.api_client.analyze_sentences(sentences)
                
                if results:
                    # 保存分析结果
                    self.db.insert_analysis_results(results)
                    
                    # 更新状态为完成
                    self.db.update_sentence_status(sentence_ids, 'completed')
                    
                    # 记录成功日志
                    self.db.log_batch_process(
                        batch_id=batch_id,
                        sentence_ids=sentence_ids,
                        status='success',
                        api_response=str(results)
                    )
                    
                    logger.info(f"批次 {batch_id} 处理成功")
                    return True
                else:
                    # 更新状态为失败
                    self.db.update_sentence_status(sentence_ids, 'failed')
                    
                    # 记录失败日志
                    self.db.log_batch_process(
                        batch_id=batch_id,
                        sentence_ids=sentence_ids,
                        status='failed',
                        error_message='API返回结果为空或解析失败'
                    )
                    
                    logger.error(f"批次 {batch_id} 处理失败")
                    return False
                    
            except Exception as e:
                logger.error(f"批次 {batch_id} 处理异常: {e}")
                
                # 更新状态为失败
                sentence_ids = [s['id'] for s in sentences]
                self.db.update_sentence_status(sentence_ids, 'failed')
                
                # 记录异常日志
                self.db.log_batch_process(
                    batch_id=batch_id,
                    sentence_ids=sentence_ids,
                    status='failed',
                    error_message=str(e)
                )
                
                return False
    
    async def process_all_pending(self) -> Dict[str, int]:
        """
        处理所有待处理的句子
        执行流程: 4.0 - API交互层（全部批次协调）
        
        Returns:
            处理统计信息
        """
        logger.info("开始处理所有待处理的句子")
        
        total_processed = 0
        total_success = 0
        total_failed = 0
        
        while True:
            # 获取待处理的句子
            pending_sentences = self.db.get_pending_sentences(
                limit=self.config.batch_size
            )
            
            if not pending_sentences:
                logger.info("没有更多待处理的句子")
                break
            
            # 生成批次ID
            batch_id = f"batch_{datetime.now().strftime('%Y%m%d_%H%M%S')}_{uuid.uuid4().hex[:8]}"
            
            # 处理批次
            success = await self.process_single_batch(batch_id, pending_sentences)
            
            total_processed += len(pending_sentences)
            if success:
                total_success += len(pending_sentences)
            else:
                total_failed += len(pending_sentences)
            
            # 打印进度
            stats = self.db.get_processing_statistics()
            logger.info(
                f"处理进度: 已完成 {stats.get('completed', 0)}/{stats['total']}, "
                f"失败 {stats.get('failed', 0)}, "
                f"待处理 {stats.get('pending', 0)}"
            )
            
            # 稍微延迟，避免过于频繁的数据库查询
            await asyncio.sleep(0.1)
        
        logger.info(
            f"所有批次处理完成，总计: {total_processed}, "
            f"成功: {total_success}, 失败: {total_failed}"
        )
        
        return {
            'total_processed': total_processed,
            'success': total_success,
            'failed': total_failed
        }
    
    async def process_all_pending_concurrent(self) -> Dict[str, int]:
        """
        并发处理所有待处理的句子（更高效）
        执行流程: 4.0 - API交互层（并发批次处理）
        
        Returns:
            处理统计信息
        """
        logger.info("开始并发处理所有待处理的句子")
        
        tasks = []
        batch_count = 0
        
        # 创建所有批次的任务
        while True:
            # 获取待处理的句子并立即更新状态为processing
            pending_sentences = self.db.get_and_update_pending_sentences(
                limit=self.config.batch_size
            )
            
            if not pending_sentences:
                break
            
            # 生成批次ID
            batch_id = f"batch_{datetime.now().strftime('%Y%m%d_%H%M%S')}_{uuid.uuid4().hex[:8]}"
            
            # 创建任务
            task = self.process_single_batch(batch_id, pending_sentences)
            tasks.append(task)
            batch_count += 1
            
            # 如果累积的任务数达到一定数量，先处理一批
            if len(tasks) >= self.config.max_concurrent_batches * 2:
                logger.info(f"处理 {len(tasks)} 个批次...")
                results = await asyncio.gather(*tasks, return_exceptions=True)
                
                # 统计结果
                success_count = sum(1 for r in results if r is True)
                logger.info(f"批次完成: {success_count}/{len(tasks)} 成功")
                
                # 清空任务列表
                tasks = []
                
                # 打印进度
                stats = self.db.get_processing_statistics()
                logger.info(
                    f"整体进度: 已完成 {stats.get('completed', 0)}/{stats['total']}, "
                    f"失败 {stats.get('failed', 0)}, "
                    f"待处理 {stats.get('pending', 0)}"
                )
        
        # 处理剩余的任务
        if tasks:
            logger.info(f"处理剩余的 {len(tasks)} 个批次...")
            results = await asyncio.gather(*tasks, return_exceptions=True)
            success_count = sum(1 for r in results if r is True)
            logger.info(f"批次完成: {success_count}/{len(tasks)} 成功")
        
        # 获取最终统计
        stats = self.db.get_processing_statistics()
        logger.info(f"所有批次处理完成，最终统计: {stats}")
        
        return stats
    
    def export_to_excel(self, output_path: Optional[str] = None) -> str:
        """
        导出结果到Excel文件
        执行流程: 6.0 - 结果导出
        
        Args:
            output_path: 输出文件路径（可选）
        
        Returns:
            输出文件路径
        """
        if output_path is None:
            output_path = self.config.output_excel_path
        
        logger.info(f"开始导出结果到Excel: {output_path}")
        
        # 获取所有结果
        results = self.db.get_all_results()
        
        if not results:
            logger.warning("没有可导出的结果")
            return None
        
        # 转换为DataFrame
        df = pd.DataFrame(results)
        
        # 处理keywords列（将列表转换为字符串）
        if 'keywords' in df.columns:
            df['keywords'] = df['keywords'].apply(
                lambda x: ', '.join(x) if isinstance(x, list) else str(x)
            )
        
        # 重命名列为中文
        column_names = {
            'id': 'ID',
            'sentence': '句子',
            'score': '相关度分数',
            'type': '类型',
            'keywords': '关键词',
            'description': '判断依据',
            'created_at': '分析时间'
        }
        df.rename(columns=column_names, inplace=True)
        
        # 导出到Excel
        try:
            with pd.ExcelWriter(output_path, engine='openpyxl') as writer:
                # 写入主结果
                df.to_excel(writer, sheet_name='分析结果', index=False)
                
                # 写入统计信息
                stats = self.db.get_processing_statistics()
                stats_df = pd.DataFrame([stats])
                stats_df.to_excel(writer, sheet_name='处理统计', index=False)
                
                # 自动调整列宽
                for sheet_name in writer.sheets:
                    worksheet = writer.sheets[sheet_name]
                    for column in worksheet.columns:
                        max_length = 0
                        column_letter = column[0].column_letter
                        for cell in column:
                            try:
                                if len(str(cell.value)) > max_length:
                                    max_length = len(str(cell.value))
                            except:
                                pass
                        adjusted_width = min(max_length + 2, 50)
                        worksheet.column_dimensions[column_letter].width = adjusted_width
            
            logger.info(f"成功导出 {len(df)} 条结果到 {output_path}")
            return output_path
            
        except Exception as e:
            logger.error(f"导出Excel失败: {e}")
            raise
    
    def get_progress_info(self) -> Dict[str, Any]:
        """
        获取处理进度信息
        执行流程: 6.2 - 统计处理进度
        
        Returns:
            进度信息字典
        """
        stats = self.db.get_processing_statistics()
        
        total = stats.get('total', 0)
        completed = stats.get('completed', 0)
        
        progress = {
            'total': total,
            'completed': completed,
            'failed': stats.get('failed', 0),
            'pending': stats.get('pending', 0),
            'processing': stats.get('processing', 0),
            'completion_rate': f"{completed/total*100:.2f}%" if total > 0 else "0%"
        }
        
        return progress


if __name__ == "__main__":
    # 测试数据处理器
    async def test():
        processor = DataProcessor()
        
        # 获取进度信息
        progress = processor.get_progress_info()
        print(f"当前进度: {progress}")
    
    asyncio.run(test())

