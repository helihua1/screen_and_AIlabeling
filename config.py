"""
配置文件模块
存储所有系统配置参数，包括API密钥、数据库连接信息、批处理参数等
执行流程: 1.0 - 系统初始化阶段：加载配置
"""

import os
from dataclasses import dataclass
from typing import Optional, Tuple
from dotenv import load_dotenv

# 加载 .env 文件
load_dotenv()


@dataclass
class APIConfig:
    """API配置类"""
    # DeepSeek API密钥，从环境变量读取
    api_key: str = os.environ.get('DEEPSEEK_API_KEY', '')
    # DeepSeek API基础URL
    base_url: str = "https://api.deepseek.com"
    # 使用的模型名称
    model: str = "deepseek-chat"
    # API请求超时时间（秒）
    timeout: int = 120
    # API请求失败时的最大重试次数
    max_retries: int = 3
    # 重试间隔时间（秒）
    retry_delay: int = 2


@dataclass
class DatabaseConfig:
    """数据库配置类"""
    # MySQL数据库主机地址
    host: str = os.environ.get('MYSQL_HOST', 'localhost')
    # MySQL端口号
    port: int = int(os.environ.get('MYSQL_PORT', '3306'))
    # 数据库用户名
    user: str = os.environ.get('MYSQL_USER', 'root')
    # 数据库密码
    password: str = os.environ.get('MYSQL_PASSWORD', '')
    # 数据库名称
    database: str = os.environ.get('MYSQL_DATABASE', 'sentence_analysis')
    # 数据库字符集
    charset: str = 'utf8mb4'


@dataclass
class ProcessConfig:
    """处理配置类"""
    '''
    批次划分：100条句子会被分成10个批次（100÷10=10个批次）
    并发处理：系统会同时处理5个批次，每个批次包含10条句子
    API调用：同时发送5个API请求，每个请求分析10条句子
    '''
    # # 每批次处理的句子数量，系统会从数据库中一次性获取10条待处理的句子，打包成一个批次发送给AI API进行分析
    # batch_size: int = 10
    # # 并发处理的批次数量（控制同时发送的API请求数），系统最多可以同时处理5个批次，也就是最多同时发送5个API请求
    # max_concurrent_batches: int = 5
    batch_size: int = 10
    max_concurrent_batches: int = 100
    # 设置最大等待处理的任务数量
    max_pending_tasks: int = 200


    # 输入CSV文件的编码格式
    input_encoding: str = 'utf-8'
    # 输出Excel文件的编码格式
    output_encoding: str = 'utf-8'
    # 输出Excel文件路径
    output_excel_path: str = 'analysis_results.xlsx'


@dataclass
class SystemPrompt:
    """系统提示词配置"""
    content: str = """你是白癜风银屑病AI专家，可以识别白癜风和银屑病的症状和相关药物。

每次我会传入几条句子（每条包含ID和内容），你需要做以下的事：



1. 提取句子的一个关键词
   - 如果有药名，就优先提取药名。重点注意：用户经常出现药名少写字，错写字，字序错误；所以即使有拼写错药名或病名也要识别并纠正后用'正确名'+'-错误名'输出，（比如‘塔可莫司’或‘他莫司克’应纠正为‘他克莫司’，输出为（塔可莫司-他可莫司）或（他莫司克-他可莫司）
   - 地名+皮肤相关的问题 ,分类为 '地域' ,关键词为地名
   - 如果是仪器治疗皮肤病相关 分类为'仪器'，关键词是仪器的全称
   - 有医院名,分类为'医院',关键词为该医院的全称（注意用户经常把医院简写,如'郑州市第三人民医院'简写为‘郑州三院’）
   - 如果是草药，偏方，特效药等，就分类为'百科'
   - 如果单纯问人的皮肤病相关问题，无法明确判断是否与白癜风或银屑病是否相关，就分类为‘皮肤病’，关键词也是‘皮肤病’
   - 如果有症状或病名，关键词为症状名或病名
   - 用户经常会有写错的情况，如果有写错输出规则同上：比如"白点巅峰"应纠正为"白癜风",输出为（白癜风-白点巅峰）
   
2，每个句子都是用户的搜索，分析每个句子与白癜风和银屑病的相关性，最后给出0-1之间的相关度分数（精确到0.1）

3. 输出格式为JSON列表，每个元素包含：
   - id: 原句子的ID
   - score: 相关度分数（0-1之间，精确到0.1）
   - type: 类型应为 "药名，症状，病名，地域，医院，仪器，皮肤病，百科，无关"其中的一个
   - keywords: 关键词
   - sentence: 原句子内容
   - description: 判断依据（10字以内）

工作流程：
- 第一步：提取句子关键词，并判断句子类型
- 第二步：如果是药品名，只有对白癜风或银屑病可能有效果，则分数为1.0，否则为0.0
- 第三步：如果是症状，判断和白癜风、银屑病的症状相似性，给出分数

示例输出格式：
[
  {
    "id": "1",
    "score": 0.9,
    "type": "症状/病名",
    "keywords": "白癜风",
    "sentence": "白点巅峰怎么治疗",
    "description": "用户咨询白癜风治疗方法，拼写错误已纠正"
  }
]"""


# 创建全局配置实例
api_config = APIConfig()
db_config = DatabaseConfig()
process_config = ProcessConfig()
system_prompt = SystemPrompt()


def validate_config() -> Tuple[bool, Optional[str]]:
    """
    验证配置是否完整有效
    执行流程: 1.1 - 配置验证
    
    Returns:
        (是否有效, 错误信息)
    """
    print('api的key是：')
    print(api_config.api_key)
    # 检查API密钥是否设置
    if not api_config.api_key:
        return False, "未设置DEEPSEEK_API_KEY环境变量"
    print('数据库密码是：')
    print(db_config.password)
    # 检查数据库配置
    if not db_config.password:
        return False, "未设置MYSQL_PASSWORD环境变量"
    
    return True, None


if __name__ == "__main__":
    # 测试配置验证
    is_valid, error_msg = validate_config()
    if is_valid:
        print("配置验证通过")
    else:
        print(f"配置验证失败: {error_msg}")

