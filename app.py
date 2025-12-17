# app.py
import asyncio
import json
import os
import uuid
from datetime import datetime
from typing import List, Dict, Any

from flask import Flask, render_template, request, jsonify # 移除了 `g`，因为它在这里不再需要
from flask_cors import CORS
from dotenv import load_dotenv # 导入 load_dotenv
from flask_httpauth import HTTPBasicAuth # 导入 HTTPBasicAuth

# 导入负载均衡器
from async_balancer import OpenAILoadBalancer, DEFAULT_OPENAI_BASE_URL

# --- 加载环境变量 (在 Flask 应用初始化之前) ---
load_dotenv()


# --- Flask 应用设置 ---
app = Flask(__name__)
CORS(app) # 允许跨域请求，如果前后端分离，可能需要

API_KEYS_FILE = 'api_keys.json'
BALANCER = None # 全局负载均衡器实例

import secrets
import hashlib

# --- API 密钥设置 ---
SERVICE_API_KEYS_FILE = 'service_api_keys.json'

auth = HTTPBasicAuth() # 初始化认证对象

# 从 .env 文件获取用户名和密码
APP_USERNAME = os.getenv("APP_USERNAME")
APP_PASSWORD = os.getenv("APP_PASSWORD")

# Check if using default credentials and log a warning
if not APP_USERNAME or not APP_PASSWORD:
    print("⚠️  警告: 未设置环境变量 APP_USERNAME 或 APP_PASSWORD，使用默认开发凭据。生产环境中必须设置强密码！")
    APP_USERNAME = os.getenv("APP_USERNAME", "admin_dev")  # Fallback for development
    APP_PASSWORD = os.getenv("APP_PASSWORD", "password_dev")  # Fallback for development

# 检查是否配置了服务API密钥
SERVICE_API_KEY = os.getenv("SERVICE_API_KEY")

@auth.verify_password
def verify_password(username, password):
    """
    验证提供的用户名和密码是否正确。
    """
    if username == APP_USERNAME and password == APP_PASSWORD:
        return username # 返回用户名以在后续请求中使用 (可选)
    return None # 认证失败

# 导入优化的配置管理器
from config_manager import config_manager, APIKeyConfig, ServiceAPIKeyConfig
from dataclasses import asdict

def generate_service_api_key() -> str:
    """生成一个新的服务API密钥"""
    # 生成一个安全的API密钥
    api_key = 'sk-' + secrets.token_urlsafe(32)
    return api_key

def ensure_service_api_key_exists():
    """确保服务API密钥存在，如果不存在则创建"""
    if SERVICE_API_KEY:
        # 如果在环境变量中配置了API密钥，则使用它
        print(f"✅ 使用环境变量中配置的服务API密钥")
        return SERVICE_API_KEY
    else:
        # 检查缓存中是否已有API密钥
        service_keys = run_async_in_flask(config_manager.get_service_keys())
        if service_keys:
            print(f"✅ 找到已存在的服务API密钥，共 {len(service_keys)} 个")
            # 返回第一个可用的API密钥
            return service_keys[0].api_key
        else:
            print(f"配置文件 {SERVICE_API_KEYS_FILE} 中没有找到服务API密钥，正在生成...")
            # 生成新的API密钥并保存
            new_api_key = generate_service_api_key()
            key_id = str(uuid.uuid4())
            key_config = ServiceAPIKeyConfig(
                id=key_id,
                api_key=new_api_key,
                name="Default Service API Key",
                created_at=datetime.now().isoformat(),
                enabled=True
            )
            run_async_in_flask(config_manager.save_service_keys([key_config], immediate=True))
            print(f"✅ 服务API密钥已生成并保存: {SERVICE_API_KEYS_FILE}")
            print(f"📋 生成的API密钥: {new_api_key[:10]}... (请妥善保管)")
            return new_api_key

def verify_service_api_key(api_key: str) -> bool:
    """验证服务API密钥是否有效"""
    if SERVICE_API_KEY:
        # 如果环境变量中有API密钥，验证它
        return api_key == SERVICE_API_KEY
    else:
        # 从缓存中获取API密钥并验证
        service_key = run_async_in_flask(config_manager.find_service_key(api_key))
        return service_key is not None

def require_service_api_key(f):
    """装饰器：验证请求头中的API密钥"""
    from functools import wraps
    @wraps(f)
    def decorated_function(*args, **kwargs):
        # 从请求头中获取API密钥
        auth_header = request.headers.get('Authorization')
        if auth_header and auth_header.startswith('Bearer '):
            api_key = auth_header[7:]  # 移除 "Bearer " 前缀
        else:
            api_key = request.headers.get('X-API-Key')  # 也支持 X-API-Key 头

        if not api_key:
            return jsonify({"error": "缺少API密钥"}), 401

        if not verify_service_api_key(api_key):
            return jsonify({"error": "无效的API密钥"}), 401

        return f(*args, **kwargs)
    return decorated_function

def ensure_api_keys_file_exists():
    """确保 API Keys 配置文件存在，如果不存在则创建"""
    # The config manager will handle file creation automatically
    print(f"✅ 配置文件管理器已初始化: {API_KEYS_FILE}")

    # Try to load to ensure file exists and is valid
    try:
        api_keys = run_async_in_flask(config_manager.get_api_keys())
        if not api_keys:
            print("📝 当前没有配置的 API Keys")
            print("💡 请通过 Web 管理界面添加 API Keys")
        else:
            print(f"📋 加载了 {len(api_keys)} 个 API Key 配置")
    except Exception as e:
        print(f"❌ 初始化失败: {e}")
        raise

# --- 在应用启动时初始化负载均衡器 ---
def initialize_balancer():
    """初始化负载均衡器"""
    global BALANCER
    print("🔄 正在初始化负载均衡器...")

    # 使用优化的配置管理器加载配置
    api_keys = run_async_in_flask(config_manager.get_api_keys())
    configs = [asdict(key) for key in api_keys]

    if not configs:
        print("📝 当前没有配置的 API Keys")
        print("💡 请通过 Web 管理界面添加 API Keys")
    else:
        print(f"📋 加载了 {len(configs)} 个 API Key 配置")

    try:
        BALANCER = OpenAILoadBalancer(
            client_configs=configs,
            base_url=DEFAULT_OPENAI_BASE_URL,
            max_retries_per_key=2,
            cool_down_period_sec=30,
            global_max_attempts=10
        )
        print("✅ 负载均衡器初始化完成")
    except Exception as e:
        print(f"❌ 负载均衡器初始化失败: {e}")
        raise

# --- Optimized async executor for Flask ---
import threading

class AsyncExecutor:
    def __init__(self):
        self.loop = asyncio.new_event_loop()
        self.thread = threading.Thread(target=self._run_loop, daemon=True)
        self.thread.start()

    def _run_loop(self):
        asyncio.set_event_loop(self.loop)
        self.loop.run_forever()

    def run_async(self, coro):
        future = asyncio.run_coroutine_threadsafe(coro, self.loop)
        return future.result()

# Global async executor instance
async_executor = AsyncExecutor()

def run_async_in_flask(coro):
    """Run async coroutine in Flask context using shared event loop"""
    return async_executor.run_async(coro)

# --- 路由 ---
@app.route('/')
@auth.login_required # 添加此行来保护主界面
def index():
    return render_template('index.html')

@app.route('/api/keys', methods=['GET'])
@auth.login_required # 保护 API Key 获取接口
def get_keys():
    """获取所有API Key的列表及实时状态"""
    if BALANCER is None:
        return jsonify({"error": "负载均衡器未初始化"}), 500
    
    key_statuses = BALANCER.get_all_client_statuses()
    return jsonify({"keys": key_statuses})

@app.route('/api/keys', methods=['POST'])
@auth.login_required # 保护 API Key 添加接口
def add_key():
    """添加新的API Key"""
    data = request.get_json()
    api_key = data.get('api_key')
    rpm_limit = data.get('rpm_limit')
    tpm_limit = data.get('tpm_limit')
    daily_limit = data.get('daily_request_limit')
    base_url = data.get('base_url', DEFAULT_OPENAI_BASE_URL)  # 默认使用官方API地址

    if not all([api_key, rpm_limit, tpm_limit, daily_limit]):
        return jsonify({"error": "缺少 API Key 或限制参数"}), 400

    key_id = str(uuid.uuid4())
    new_config = APIKeyConfig(
        id=key_id,
        api_key=api_key,
        base_url=base_url,
        rpm_limit=rpm_limit,
        tpm_limit=tpm_limit,
        daily_request_limit=daily_limit
    )

    # 使用优化的配置管理器
    run_async_in_flask(config_manager.add_api_key(new_config))

    # 重新加载负载均衡器
    configs = [asdict(key) for key in run_async_in_flask(config_manager.get_api_keys())]
    run_async_in_flask(BALANCER.reload_clients(configs))

    return jsonify({"message": f"API Key {key_id} 添加成功"}), 201

@app.route('/api/keys/<string:key_id>', methods=['PUT'])
@auth.login_required # 保护 API Key 更新接口
def update_key(key_id):
    """更新API Key的限制"""
    data = request.get_json()
    rpm_limit = data.get('rpm_limit')
    tpm_limit = data.get('tpm_limit')
    daily_limit = data.get('daily_request_limit')
    base_url = data.get('base_url')

    # 检查是否至少有一个参数被提供
    if not any([rpm_limit is not None, tpm_limit is not None, daily_limit is not None, base_url is not None]):
        return jsonify({"error": "至少需要提供一个参数 (rpm_limit, tpm_limit, daily_request_limit, base_url)"}), 400

    # 构建更新参数
    update_params = {}
    if rpm_limit is not None:
        update_params['rpm_limit'] = rpm_limit
    if tpm_limit is not None:
        update_params['tpm_limit'] = tpm_limit
    if daily_limit is not None:
        update_params['daily_request_limit'] = daily_limit
    if base_url is not None:
        update_params['base_url'] = base_url

    try:
        # 使用优化的配置管理器更新
        run_async_in_flask(config_manager.update_api_key(key_id, **update_params))

        # 重新加载负载均衡器
        configs = [asdict(key) for key in run_async_in_flask(config_manager.get_api_keys())]
        run_async_in_flask(BALANCER.reload_clients(configs))

        return jsonify({"message": f"API Key {key_id} 更新成功"})
    except ValueError as e:
        return jsonify({"error": str(e)}), 404

@app.route('/api/keys/<string:key_id>', methods=['DELETE'])
@auth.login_required # 保护 API Key 删除接口
def delete_key(key_id):
    """删除API Key"""
    try:
        # 使用优化的配置管理器删除
        run_async_in_flask(config_manager.delete_api_key(key_id))

        # 重新加载负载均衡器
        configs = [asdict(key) for key in run_async_in_flask(config_manager.get_api_keys())]
        run_async_in_flask(BALANCER.reload_clients(configs))

        return jsonify({"message": f"API Key {key_id} 删除成功"})
    except ValueError as e:
        return jsonify({"error": str(e)}), 404

# 决定是否保护 /api/chat 接口。
# 如果这个接口是供其他应用程序调用的，它通常不应该和管理界面共享同一个认证。
# 如果它只是从管理界面进行测试用的，那么保护它也是合理的。
# 这里我们选择保护它，因为它在前端测试时使用。
@app.route('/api/chat', methods=['POST'])
@auth.login_required # 保护聊天代理接口（仅Web界面可用）
def chat_completion_proxy():
    """代理OpenAI chat completion请求"""
    if BALANCER is None:
        return jsonify({"error": "负载均衡器未初始化"}), 500

    # Input validation - basic but essential
    if not request.is_json:
        return jsonify({"error": "请求必须是JSON格式"}), 400

    data = request.get_json()
    if not data:
        return jsonify({"error": "请求体不能为空"}), 400

    # Validate and sanitize inputs
    model = data.get('model', 'gpt-3.5-turbo')
    if not isinstance(model, str) or len(model) == 0 or len(model) > 100:
        return jsonify({"error": "无效的模型名称"}), 400

    # Sanitize model name to prevent injection
    import re
    if not re.match(r'^[a-zA-Z0-9._-]+$', model):
        return jsonify({"error": "模型名称包含不允许的字符"}), 400

    messages = data.get('messages')
    if not messages or not isinstance(messages, list):
        return jsonify({"error": "缺少 messages 参数或格式不正确"}), 400

    # Validate messages structure
    for msg in messages:
        if not isinstance(msg, dict) or 'role' not in msg or 'content' not in msg:
            return jsonify({"error": "消息格式不正确"}), 400
        if not isinstance(msg['role'], str) or not isinstance(msg['content'], str):
            return jsonify({"error": "消息角色和内容必须是字符串"}), 400
        # Limit message content size
        if len(msg['content']) > 100000:  # 100KB limit
            return jsonify({"error": "单条消息内容过长"}), 400

    temperature = data.get('temperature', 0.7)
    if not isinstance(temperature, (int, float)) or temperature < 0 or temperature > 2:
        temperature = 0.7  # default to safe value

    max_tokens = data.get('max_tokens')
    if max_tokens is not None and (not isinstance(max_tokens, int) or max_tokens <= 0 or max_tokens > 4096):
        return jsonify({"error": "max_tokens 必须在1-4096范围内"}), 400

    try:
        response = run_async_in_flask(BALANCER.chat_completion(
            model=model,
            messages=messages,
            stream=False,  # Explicitly set stream to False for this endpoint
            temperature=temperature,
            max_tokens=max_tokens
        ))
        return jsonify(response.model_dump())
    except Exception as e:
        print(f"Chat Completion 代理失败: {e}")
        return jsonify({"error": str(e)}), 500

@app.route('/v1/chat/completions', methods=['POST'])
@require_service_api_key # 使用服务API密钥保护标准OpenAI API端点
def openai_chat_completions():
    """标准OpenAI API格式的聊天完成端点"""
    if BALANCER is None:
        return jsonify({"error": "负载均衡器未初始化"}), 500

    # Input validation - basic but essential
    if not request.is_json:
        return jsonify({"error": "请求必须是JSON格式"}), 400

    data = request.get_json()
    if not data:
        return jsonify({"error": "请求体不能为空"}), 400

    # Validate and sanitize inputs
    model = data.get('model', 'gpt-3.5-turbo')
    if not isinstance(model, str) or len(model) == 0 or len(model) > 100:
        return jsonify({"error": "无效的模型名称"}), 400

    # Sanitize model name to prevent injection
    import re
    if not re.match(r'^[a-zA-Z0-9._-]+$', model):
        return jsonify({"error": "模型名称包含不允许的字符"}), 400

    messages = data.get('messages')
    if not messages or not isinstance(messages, list):
        return jsonify({"error": "缺少 messages 参数或格式不正确"}), 400

    # Validate messages structure
    for msg in messages:
        if not isinstance(msg, dict) or 'role' not in msg or 'content' not in msg:
            return jsonify({"error": "消息格式不正确"}), 400
        if not isinstance(msg['role'], str) or not isinstance(msg['content'], str):
            return jsonify({"error": "消息角色和内容必须是字符串"}), 400
        # Limit message content size
        if len(msg['content']) > 100000:  # 100KB limit
            return jsonify({"error": "单条消息内容过长"}), 400

    temperature = data.get('temperature', 0.7)
    if not isinstance(temperature, (int, float)) or temperature < 0 or temperature > 2:
        temperature = 0.7  # default to safe value

    max_tokens = data.get('max_tokens')
    if max_tokens is not None and (not isinstance(max_tokens, int) or max_tokens <= 0 or max_tokens > 4096):
        return jsonify({"error": "max_tokens 必须在1-4096范围内"}), 400

    stream = data.get('stream', False)
    if not isinstance(stream, bool):
        return jsonify({"error": "stream 参数必须是布尔值"}), 400

    top_p = data.get('top_p', 1.0)
    if not isinstance(top_p, (int, float)) or top_p < 0 or top_p > 1:
        top_p = 1.0  # default to safe value

    n = data.get('n', 1)
    if not isinstance(n, int) or n < 1 or n > 10:
        n = 1  # default to safe value

    stop = data.get('stop')
    if stop is not None and not isinstance(stop, (str, list)):
        return jsonify({"error": "stop 参数必须是字符串或字符串列表"}), 400

    presence_penalty = data.get('presence_penalty', 0)
    if not isinstance(presence_penalty, (int, float)) or presence_penalty < -2 or presence_penalty > 2:
        presence_penalty = 0  # default to safe value

    frequency_penalty = data.get('frequency_penalty', 0)
    if not isinstance(frequency_penalty, (int, float)) or frequency_penalty < -2 or frequency_penalty > 2:
        frequency_penalty = 0  # default to safe value

    logit_bias = data.get('logit_bias')
    if logit_bias is not None and not isinstance(logit_bias, dict):
        return jsonify({"error": "logit_bias 参数必须是字典"}), 400

    user = data.get('user')
    if user is not None and not isinstance(user, str):
        return jsonify({"error": "user 参数必须是字符串"}), 400

    if stream:
        # Handle streaming response
        def generate():
            try:
                # Get the streaming async generator from balancer using shared event loop
                response_gen = run_async_in_flask(BALANCER.chat_completion(
                    model=model,
                    messages=messages,
                    stream=True,
                    temperature=temperature,
                    max_tokens=max_tokens,
                    top_p=top_p,
                    n=n,
                    stop=stop,
                    presence_penalty=presence_penalty,
                    frequency_penalty=frequency_penalty,
                    logit_bias=logit_bias
                ))

                # Flask needs to return the generator directly
                # We convert the async generator to sync by running it in our shared loop
                import asyncio
                loop = asyncio.new_event_loop()
                asyncio.set_event_loop(loop)

                async def consume_stream():
                    try:
                        async for chunk in response_gen:
                            # Convert chunk to JSON string and yield as SSE
                            if hasattr(chunk, 'model_dump'):
                                chunk_dict = chunk.model_dump()
                            else:
                                # If chunk is already a dict, use it directly
                                chunk_dict = chunk

                            # Ensure the chunk has the right format for OpenAI API compatibility
                            if 'model' not in chunk_dict:
                                chunk_dict['model'] = model
                            if 'object' not in chunk_dict:
                                chunk_dict['object'] = 'chat.completion.chunk'

                            yield f"data: {json.dumps(chunk_dict, ensure_ascii=False)}\n\n"
                    except Exception as e:
                        print(f"Streaming error: {e}")
                        yield f"data: {json.dumps({'error': str(e)})}\n\n"
                    finally:
                        yield "data: [DONE]\n\n"

                # Run the async generator in the loop and yield chunks
                chunks = loop.run_until_complete(consume_stream())
                for chunk in chunks:
                    yield chunk
            except Exception as e:
                print(f"OpenAI Chat Completions streaming 代理失败: {e}")
                yield f"data: {json.dumps({'error': str(e)})}\n\n"
            finally:
                if 'loop' in locals():
                    loop.close()

        # Return streaming response with the correct content type
        from flask import Response
        return Response(generate(), mimetype='text/event-stream')
    else:
        # Handle regular response
        try:
            response = run_async_in_flask(BALANCER.chat_completion(
                model=model,
                messages=messages,
                stream=False,
                temperature=temperature,
                max_tokens=max_tokens,
                top_p=top_p,
                n=n,
                stop=stop,
                presence_penalty=presence_penalty,
                frequency_penalty=frequency_penalty,
                logit_bias=logit_bias
            ))

            # 为了与OpenAI API兼容，我们可能需要调整响应格式
            # 这里假设response已经包含了正确的格式
            result = response.model_dump()

            # 添加OpenAI API兼容的字段
            if 'model' not in result:
                result['model'] = model
            if 'object' not in result:
                result['object'] = 'chat.completion'

            return jsonify(result)
        except Exception as e:
            print(f"OpenAI Chat Completions 代理失败: {e}")
            return jsonify({"error": str(e)}), 500

@app.route('/v1/models', methods=['GET'])
@require_service_api_key # 使用服务API密钥保护模型列表端点
def openai_models():
    """标准OpenAI API格式的模型列表端点"""
    # 返回可用模型的列表，这些是基于配置的API密钥支持的模型
    # 通常OpenAI支持的模型
    models = [
        {
            "id": "gpt-4",
            "object": "model",
            "created": 1686935002,
            "owned_by": "openai"
        },
        {
            "id": "gpt-4-0613",
            "object": "model",
            "created": 1686935002,
            "owned_by": "openai"
        },
        {
            "id": "gpt-3.5-turbo",
            "object": "model",
            "created": 1677610602,
            "owned_by": "openai"
        },
        {
            "id": "gpt-3.5-turbo-16k",
            "object": "model",
            "created": 1683758102,
            "owned_by": "openai"
        }
    ]

    return jsonify({
        "object": "list",
        "data": models
    })

@app.route('/api/service-keys', methods=['GET'])
@auth.login_required
def get_service_keys():
    """获取所有服务API密钥"""
    service_keys = run_async_in_flask(config_manager.get_service_keys())
    # 转换为字典格式
    safe_keys = []
    for key in service_keys:
        safe_key = {
            "id": key.id,
            "name": key.name,
            "api_key": key.api_key,  # 保留完整密钥，前端会进行遮蔽
            "created_at": key.created_at,
            "enabled": key.enabled
        }
        safe_keys.append(safe_key)
    return jsonify({"keys": safe_keys})

@app.route('/api/service-keys', methods=['POST'])
@auth.login_required
def create_service_key():
    """创建新的服务API密钥"""
    data = request.get_json()
    name = data.get('name', 'Default Service API Key')

    # 生成新的API密钥
    new_api_key = generate_service_api_key()
    key_id = str(uuid.uuid4())

    # 创建新密钥配置
    key_config = ServiceAPIKeyConfig(
        id=key_id,
        api_key=new_api_key,
        name=name,
        created_at=datetime.now().isoformat(),
        enabled=True
    )

    # 使用优化的配置管理器保存
    run_async_in_flask(config_manager.add_service_key(key_config))

    return jsonify({
        "message": f"服务API密钥创建成功",
        "api_key": new_api_key,
        "id": key_id
    }), 201

@app.route('/api/service-keys/<string:key_id>', methods=['PUT'])
@auth.login_required
def update_service_key(key_id):
    """更新服务API密钥状态"""
    data = request.get_json()
    enabled = data.get('enabled')

    if enabled is None:
        return jsonify({"error": "缺少 enabled 参数"}), 400

    try:
        # 使用优化的配置管理器更新
        run_async_in_flask(config_manager.update_service_key(key_id, enabled=enabled))

        status_text = "启用" if enabled else "禁用"
        return jsonify({"message": f"服务API密钥已{status_text}"})
    except ValueError as e:
        return jsonify({"error": str(e)}), 404

@app.route('/api/service-keys/<string:key_id>', methods=['DELETE'])
@auth.login_required
def delete_service_key(key_id):
    """删除服务API密钥"""
    try:
        # 使用优化的配置管理器删除
        run_async_in_flask(config_manager.delete_service_key(key_id))

        return jsonify({"message": f"服务API密钥 {key_id} 删除成功"})
    except ValueError as e:
        if "Cannot delete the last service key" in str(e):
            return jsonify({"error": "不能删除最后一个服务API密钥，系统至少需要一个密钥"}), 400
        return jsonify({"error": str(e)}), 404

@app.route('/docs')
def docs():
    """API文档页面"""
    return render_template('docs.html')

if __name__ == '__main__':
    print("=" * 50)
    print("🚀 启动 OpenAI API Key 负载均衡器")
    print("=" * 50)

    # 确保配置文件存在且格式正确
    try:
        ensure_api_keys_file_exists()
    except Exception as e:
        print(f"❌ 初始化失败: {e}")
        exit(1)

    # 确保服务API密钥存在
    try:
        service_api_key = ensure_service_api_key_exists()
    except Exception as e:
        print(f"❌ 服务API密钥初始化失败: {e}")
        exit(1)

    # 初始化负载均衡器
    try:
        initialize_balancer()
    except Exception as e:
        print(f"❌ 负载均衡器初始化失败: {e}")
        exit(1)

    print("=" * 50)
    print(f"🌐 Web 管理界面: http://0.0.0.0:5000")
    print(f"👤 用户名: {APP_USERNAME}")
    print("=" * 50)
    print("✅ 服务启动成功！")

    app.run(debug=True, host='0.0.0.0', port=5000)

