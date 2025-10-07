"""
API客户端模块
负责与DeepSeek API进行异步通信，包括请求构建、发送和响应解析
执行流程: 4.0 - API交互层
"""

import asyncio
import json
import logging
from typing import List, Dict, Any, Optional
from openai import AsyncOpenAI
from config import api_config, system_prompt

# 配置日志
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class DeepSeekAPIClient:
    """
    DeepSeek API异步客户端类
    使用异步方式调用API，提高并发性能
    """
    
    def __init__(self):
        """
        初始化API客户端
        执行流程: 4.0.1 - API客户端初始化
        """
        self.config = api_config
        # 创建异步OpenAI客户端
        self.client = AsyncOpenAI(
            api_key=self.config.api_key,
            base_url=self.config.base_url,
            timeout=self.config.timeout
        )
        self.system_prompt = system_prompt.content
    
    def _format_batch_input(self, sentences: List[Dict[str, str]]) -> str:
        """
        格式化批次输入为API所需格式
        执行流程: 4.3.1 - 格式化输入数据
        
        Args:
            sentences: 句子列表，每个元素包含 {'id': ..., 'sentence': ...}
        
        Returns:
            格式化后的输入字符串
        """
        # 构建输入提示
        input_text = "请分析以下句子：\n\n"
        
        for idx, item in enumerate(sentences, 1):
            input_text += f"{idx}. ID: {item['id']}, 句子: {item['sentence']}\n"
        
        input_text += "\n请按照JSON格式返回分析结果。"
        
        return input_text
    
    async def analyze_sentences(
        self, 
        sentences: List[Dict[str, str]],
        retry_count: int = 0
    ) -> Optional[List[Dict[str, Any]]]:
        """
        异步分析句子批次
        执行流程: 4.3 - 发送API请求并解析响应
        
        Args:
            sentences: 句子列表
            retry_count: 当前重试次数
        
        Returns:
            分析结果列表，失败返回None
        """
        try:
            # 格式化输入
            user_content = self._format_batch_input(sentences)
            
            logger.info(
                f"发送API请求，批次大小: {len(sentences)}, "
                f"重试次数: {retry_count}"
            )
            
            # 发送API请求
            response = await self.client.chat.completions.create(
                model=self.config.model,
                messages=[
                    {"role": "system", "content": self.system_prompt},
                    {"role": "user", "content": user_content}
                ],
                stream=False,
                temperature=0.3,  # 降低随机性，提高一致性
                response_format={"type": "json_object"}  # 要求返回JSON格式
            )
            
            # 提取响应内容
            content = response.choices[0].message.content
            logger.debug(f"API响应: {content}")
            
            # 解析JSON响应
            results = self._parse_api_response(content, sentences)
            
            if results:
                logger.info(f"成功解析 {len(results)} 条分析结果")
                return results
            else:
                logger.warning("API响应解析失败，结果为空")
                return None
                
        except json.JSONDecodeError as e:
            logger.error(f"JSON解析错误: {e}")
            # 如果未达到最大重试次数，则重试
            if retry_count < self.config.max_retries:
                logger.info(f"等待 {self.config.retry_delay} 秒后重试...")
                await asyncio.sleep(self.config.retry_delay)
                return await self.analyze_sentences(sentences, retry_count + 1)
            return None
            
        except Exception as e:
            logger.error(f"API请求错误: {e}")
            # 如果未达到最大重试次数，则重试
            if retry_count < self.config.max_retries:
                logger.info(f"等待 {self.config.retry_delay} 秒后重试...")
                await asyncio.sleep(self.config.retry_delay)
                return await self.analyze_sentences(sentences, retry_count + 1)
            return None
    
    def _parse_api_response(
        self, 
        content: str, 
        original_sentences: List[Dict[str, str]]
    ) -> Optional[List[Dict[str, Any]]]:
        """
        解析API响应内容
        执行流程: 5.1 - 解析API返回结果
        
        Args:
            content: API返回的JSON字符串
            original_sentences: 原始句子列表（用于补充缺失的ID）
        
        Returns:
            解析后的结果列表
        """
        try:
            # 解析JSON
            data = json.loads(content)
            
            # 处理可能的不同响应格式
            if isinstance(data, dict):
                # 如果响应是字典，尝试获取results或data字段
                if 'results' in data:
                    results = data['results']
                elif 'data' in data:
                    results = data['data']
                elif 'analysis' in data:
                    results = data['analysis']
                else:
                    # 如果字典本身就是结果，转为列表
                    results = [data]
            elif isinstance(data, list):
                results = data
            else:
                logger.error(f"未知的响应格式: {type(data)}")
                return None
            
            # 验证和补充结果
            validated_results = []
            for idx, result in enumerate(results):
                # 确保必要字段存在
                if not isinstance(result, dict):
                    logger.warning(f"跳过非字典结果: {result}")
                    continue
                
                # 如果缺少ID，尝试从原始数据补充
                if 'id' not in result and idx < len(original_sentences):
                    result['id'] = original_sentences[idx]['id']
                
                # 如果缺少sentence，尝试从原始数据补充
                if 'sentence' not in result and idx < len(original_sentences):
                    result['sentence'] = original_sentences[idx]['sentence']
                
                # 验证必要字段
                required_fields = ['id', 'sentence', 'score', 'type', 'keywords']
                if all(field in result for field in required_fields):
                    # 确保keywords是列表
                    if isinstance(result['keywords'], str):
                        result['keywords'] = [result['keywords']]
                    
                    # 确保score在0-1之间
                    result['score'] = max(0.0, min(1.0, float(result['score'])))
                    
                    validated_results.append(result)
                else:
                    missing = [f for f in required_fields if f not in result]
                    logger.warning(
                        f"结果缺少必要字段 {missing}: {result}"
                    )
            
            return validated_results if validated_results else None
            
        except json.JSONDecodeError as e:
            logger.error(f"JSON解析失败: {e}, 内容: {content[:200]}")
            return None
        except Exception as e:
            logger.error(f"响应解析错误: {e}")
            return None
    
    async def test_connection(self) -> bool:
        """
        测试API连接是否正常
        执行流程: 1.2 - API连接测试
        
        Returns:
            连接是否成功
        """
        try:
            test_sentences = [
                {
                    'id': 'test_001',
                    'sentence': '白癜风的症状有哪些'
                }
            ]
            
            result = await self.analyze_sentences(test_sentences)
            
            if result and len(result) > 0:
                logger.info("API连接测试成功")
                return True
            else:
                logger.warning("API连接测试失败：返回结果为空")
                return False
                
        except Exception as e:
            logger.error(f"API连接测试失败: {e}")
            return False


if __name__ == "__main__":
    # 测试API客户端
    async def test():
        client = DeepSeekAPIClient()
        
        # 测试连接
        is_connected = await client.test_connection()
        print(f"API连接状态: {'成功' if is_connected else '失败'}")
        
        if is_connected:
            # 测试分析
            test_data = [
                {'id': '001', 'sentence': '白癜风怎么治疗'},
                {'id': '002', 'sentence': '复方卡力孜然酊效果如何'}
            ]
            
            results = await client.analyze_sentences(test_data)
            if results:
                print(f"分析成功，结果: {json.dumps(results, ensure_ascii=False, indent=2)}")
            else:
                print("分析失败")
    
    # 运行测试
    asyncio.run(test())

