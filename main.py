"""
主程序入口
协调整个系统的运行，提供命令行接口
执行流程: 0.0 - 程序主入口
"""

import asyncio
import argparse
import logging
import sys
import pandas as pd
from pathlib import Path
from typing import Optional

from config import validate_config, process_config
from database import DatabaseManager
from api_client import DeepSeekAPIClient
from data_processor import DataProcessor

# 配置日志
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('processing.log', encoding='utf-8'),
        logging.StreamHandler(sys.stdout)
    ]
)
logger = logging.getLogger(__name__)


class Application:
    """
    应用程序主类
    负责整体流程的协调和控制
    """
    
    def __init__(self):
        """
        初始化应用程序
        执行流程: 0.1 - 应用初始化
        """
        self.processor = DataProcessor()
        self.api_client = DeepSeekAPIClient()
    
    async def validate_system(self) -> bool:
        """
        验证系统配置和连接
        执行流程: 1.0 - 系统初始化阶段
        
        Returns:
            系统是否正常
        """
        logger.info("=" * 60)
        logger.info("开始系统验证...")
        logger.info("=" * 60)
        
        # 1.1 验证配置
        logger.info("1.1 - 验证配置文件...")
        is_valid, error_msg = validate_config()
        if not is_valid:
            logger.error(f"配置验证失败: {error_msg}")
            return False
        logger.info("✓ 配置验证通过")
        
        # 1.2 测试API连接
        logger.info("1.2 - 测试API连接...")
        try:
            is_connected = await self.api_client.test_connection()
            if not is_connected:
                logger.error("API连接测试失败")
                return False
            logger.info("✓ API连接正常")
        except Exception as e:
            logger.error(f"API连接测试异常: {e}")
            return False
        
        # 1.3 测试数据库连接
        logger.info("1.3 - 测试数据库连接...")
        try:
            stats = self.processor.db.get_processing_statistics()
            logger.info(f"✓ 数据库连接正常，当前状态: {stats}")
        except Exception as e:
            logger.error(f"数据库连接失败: {e}")
            return False
        
        logger.info("=" * 60)
        logger.info("系统验证完成，所有检查通过！")
        logger.info("=" * 60)
        return True
    
    async def import_data(
        self, 
        input_path: str,
        data_type: str = 'auto'
    ) -> bool:
        """
        导入数据到系统
        执行流程: 3.0 - 数据导入阶段
        
        Args:
            input_path: 输入文件路径
            data_type: 数据类型（csv/excel/auto）
        
        Returns:
            是否导入成功
        """
        logger.info("=" * 60)
        logger.info(f"开始导入数据: {input_path}")
        logger.info("=" * 60)
        
        try:
            path = Path(input_path)
            
            if not path.exists():
                logger.error(f"文件不存在: {input_path}")
                return False
            
            # 自动检测文件类型
            if data_type == 'auto':
                suffix = path.suffix.lower()
                if suffix == '.csv':
                    data_type = 'csv'
                elif suffix in ['.xlsx', '.xls']:
                    data_type = 'excel'
                else:
                    logger.error(f"不支持的文件格式: {suffix}")
                    return False
            
            # 读取数据
            logger.info(f"读取{data_type.upper()}文件...")
            if data_type == 'csv':
                df = pd.read_csv(input_path, encoding=process_config.input_encoding)
            elif data_type == 'excel':
                df = pd.read_excel(input_path)
            else:
                logger.error(f"不支持的数据类型: {data_type}")
                return False
            
            logger.info(f"成功读取 {len(df)} 行数据")
            
            # 导入到数据库
            logger.info("3.1 - 导入数据到数据库...")
            imported = self.processor.load_data_from_dataframe(df)
            
            logger.info("=" * 60)
            logger.info(f"数据导入完成，成功导入 {imported} 条记录")
            logger.info("=" * 60)
            
            return True
            
        except Exception as e:
            logger.error(f"数据导入失败: {e}", exc_info=True)
            return False
    
    async def process_data(self, use_concurrent: bool = True) -> bool:
        """
        处理所有待处理的数据
        执行流程: 4.0 - 数据处理阶段
        
        Args:
            use_concurrent: 是否使用并发模式
        
        Returns:
            是否处理成功
        """
        logger.info("=" * 60)
        logger.info("开始处理数据...")
        logger.info("=" * 60)
        
        try:
            # 获取初始统计
            initial_stats = self.processor.get_progress_info()
            logger.info(f"初始状态: {initial_stats}")
            
            if initial_stats['pending'] == 0:
                logger.info("没有待处理的数据")
                return True
            
            # 选择处理模式
            if use_concurrent:
                logger.info("使用并发模式处理（推荐）")
                stats = await self.processor.process_all_pending_concurrent()
            else:
                logger.info("使用顺序模式处理")
                stats = await self.processor.process_all_pending()
            
            # 获取最终统计
            final_stats = self.processor.get_progress_info()
            
            logger.info("=" * 60)
            logger.info("数据处理完成！")
            logger.info(f"最终状态: {final_stats}")
            logger.info("=" * 60)
            
            return True
            
        except Exception as e:
            logger.error(f"数据处理失败: {e}", exc_info=True)
            return False
    
    async def export_results(self, output_path: Optional[str] = None) -> bool:
        """
        导出处理结果
        执行流程: 6.0 - 结果导出阶段
        
        Args:
            output_path: 输出文件路径
        
        Returns:
            是否导出成功
        """
        logger.info("=" * 60)
        logger.info("开始导出结果...")
        logger.info("=" * 60)
        
        try:
            # 6.1 获取结果并导出
            result_path = self.processor.export_to_excel(output_path)
            
            if result_path:
                logger.info("=" * 60)
                logger.info(f"结果已成功导出到: {result_path}")
                logger.info("=" * 60)
                return True
            else:
                logger.warning("没有可导出的结果")
                return False
                
        except Exception as e:
            logger.error(f"结果导出失败: {e}", exc_info=True)
            return False
    
    async def run_full_pipeline(
        self, 
        input_path: str,
        output_path: Optional[str] = None,
        skip_import: bool = False,
        use_concurrent: bool = True
    ) -> bool:
        """
        运行完整的处理流程
        执行流程: 0.0 - 完整流程编排
        
        Args:
            input_path: 输入文件路径
            output_path: 输出文件路径
            skip_import: 是否跳过导入（用于断点续传）
            use_concurrent: 是否使用并发模式
        
        Returns:
            是否成功完成
        """
        logger.info("")
        logger.info("#" * 60)
        logger.info("# 白癜风/银屑病句子分析系统")
        logger.info("#" * 60)
        logger.info("")
        
        # 步骤1: 系统验证
        if not await self.validate_system():
            logger.error("系统验证失败，程序退出")
            return False
        
        # 步骤2: 导入数据（可选）
        if not skip_import:
            if not await self.import_data(input_path):
                logger.error("数据导入失败，程序退出")
                return False
        else:
            logger.info("跳过数据导入步骤（断点续传模式）")
        
        # 步骤3: 处理数据
        if not await self.process_data(use_concurrent):
            logger.error("数据处理失败，但可以稍后继续")
            # 注意：这里不返回False，因为可能只是部分失败
        
        # 步骤4: 导出结果
        if not await self.export_results(output_path):
            logger.error("结果导出失败")
            return False
        
        logger.info("")
        logger.info("#" * 60)
        logger.info("# 所有流程执行完成！")
        logger.info("#" * 60)
        logger.info("")
        
        return True
    
    async def show_progress(self):
        """
        显示当前处理进度
        执行流程: 6.2 - 查看处理进度
        """
        logger.info("=" * 60)
        logger.info("当前处理进度")
        logger.info("=" * 60)
        
        progress = self.processor.get_progress_info()
        
        logger.info(f"总数据量: {progress['total']}")
        logger.info(f"已完成: {progress['completed']}")
        logger.info(f"处理中: {progress['processing']}")
        logger.info(f"待处理: {progress['pending']}")
        logger.info(f"失败: {progress['failed']}")
        logger.info(f"完成率: {progress['completion_rate']}")
        
        logger.info("=" * 60)


def main():
    """
    命令行入口函数
    执行流程: 0.0 - 命令行解析
    """
    parser = argparse.ArgumentParser(
        description='白癜风/银屑病句子分析系统',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
使用示例:
  # 完整运行（导入+处理+导出）
  python main.py run --input data.csv --output results.xlsx
  
  # 仅导入数据
  python main.py import --input data.csv
  
  # 仅处理数据（断点续传）
  python main.py process
  
  # 仅导出结果
  python main.py export --output results.xlsx
  
  # 查看进度
  python main.py progress
  
  # 验证系统
  python main.py validate
        """
    )
    
    subparsers = parser.add_subparsers(dest='command', help='子命令')
    
    # run命令：完整流程
    run_parser = subparsers.add_parser('run', help='运行完整流程')
    run_parser.add_argument('--input', '-i', required=True, help='输入文件路径')
    run_parser.add_argument('--output', '-o', help='输出文件路径')
    run_parser.add_argument('--skip-import', action='store_true', help='跳过导入步骤')
    run_parser.add_argument('--no-concurrent', action='store_true', help='不使用并发模式')
    
    # import命令：仅导入
    import_parser = subparsers.add_parser('import', help='导入数据')
    import_parser.add_argument('--input', '-i', required=True, help='输入文件路径')
    
    # process命令：仅处理
    process_parser = subparsers.add_parser('process', help='处理数据')
    process_parser.add_argument('--no-concurrent', action='store_true', help='不使用并发模式')
    
    # export命令：仅导出
    export_parser = subparsers.add_parser('export', help='导出结果')
    export_parser.add_argument('--output', '-o', help='输出文件路径')
    
    # progress命令：查看进度
    subparsers.add_parser('progress', help='查看处理进度')
    
    # validate命令：验证系统
    subparsers.add_parser('validate', help='验证系统配置')
    
    args = parser.parse_args()
    
    if not args.command:
        parser.print_help()
        return
    
    # 创建应用实例
    app = Application()
    
    # 执行对应的命令
    try:
        if args.command == 'run':
            asyncio.run(
                app.run_full_pipeline(
                    input_path=args.input,
                    output_path=args.output,
                    skip_import=args.skip_import,
                    use_concurrent=not args.no_concurrent
                )
            )
        
        elif args.command == 'import':
            asyncio.run(app.import_data(args.input))
        
        elif args.command == 'process':
            asyncio.run(app.process_data(use_concurrent=not args.no_concurrent))
        
        elif args.command == 'export':
            asyncio.run(app.export_results(args.output))
        
        elif args.command == 'progress':
            asyncio.run(app.show_progress())
        
        elif args.command == 'validate':
            asyncio.run(app.validate_system())
    
    except KeyboardInterrupt:
        logger.info("\n程序被用户中断")
        logger.info("可以稍后使用 'python main.py process' 继续处理")
    
    except Exception as e:
        logger.error(f"程序执行错误: {e}", exc_info=True)
        sys.exit(1)


if __name__ == "__main__":
    main()

