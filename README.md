# OpenAI API Key 负载均衡器

一个基于 Flask 的 OpenAI API Key 负载均衡器，支持多个 API Key 的智能分配、故障转移和 Web 管理界面。

## 功能特性

- 🔄 **智能负载均衡**：自动在多个 OpenAI API Key 之间分配请求
- 🛡️ **故障转移**：自动检测并跳过失效的 API Key
- 🌐 **Web 管理界面**：通过浏览器管理 API Key 配置
- 🔐 **基础认证**：保护管理界面的安全性
- 🗝️ **服务API密钥**：为外部访问提供独立的API密钥验证
- 📊 **实时监控**：查看 API Key 使用状态和健康状况
- ⚡ **异步处理**：使用优化的异步执行器处理请求
- 🐳 **Docker 支持**：提供完整的容器化部署方案
- 🔒 **安全防护**：输入验证和 XSS 防护

## 快速开始

### 环境要求

- Python 3.8+
- OpenAI API Keys

### 本地开发

1. **克隆项目**
   ```bash
   git clone <repository-url>
   cd openai_balancer
   ```

2. **安装依赖**
   ```bash
   pip install -r requirements.txt
   ```

3. **配置环境变量**

   创建 `.env` 文件：
   ```env
   APP_USERNAME=admin
   APP_PASSWORD=change_me_strong_password_123!
   ```

4. **启动服务**
   ```bash
   python app.py
   ```

5. **访问管理界面**

   打开浏览器访问 `http://localhost:5000`，使用配置的用户名和密码登录。

## Docker 部署

### 1. 构建 Docker 镜像

```bash
docker build -t openai-balancer .
```

### 2. 运行 Docker 容器

#### 简单运行（开发测试）
```bash
docker run -p 5000:5000 --name openai-balancer openai-balancer
```

#### 生产环境运行（推荐）
```bash
docker run -p 5000:5000 \
  -v "$(pwd)/api_keys.json:/app/api_keys.json" \
  -v "$(pwd)/service_api_keys.json:/app/service_api_keys.json" \
  -e APP_USERNAME="your_admin_user" \
  -e APP_PASSWORD="your_secure_password" \
  -e SERVICE_API_KEY="" \
  --name openai-balancer \
  --restart unless-stopped \
  openai-balancer
```

#### 使用 Docker Compose

创建 `docker-compose.yml` 文件：

```yaml
version: '3.8'

services:
  openai-balancer:
    build: .
    ports:
      - "5000:5000"
    volumes:
      - ./api_keys.json:/app/api_keys.json
      - ./service_api_keys.json:/app/service_api_keys.json
    environment:
      - APP_USERNAME=${APP_USERNAME}
      - APP_PASSWORD=${APP_PASSWORD}
      - SERVICE_API_KEY=${SERVICE_API_KEY}
    restart: unless-stopped
```

启动服务：
```bash
docker-compose up -d
```

## API 使用说明

### 服务API密钥认证

本服务支持两种API密钥认证方式：
1. **Bearer Token**: 在请求头中使用 `Authorization: Bearer YOUR_API_KEY`
2. **API Key Header**: 在请求头中使用 `X-API-Key: YOUR_API_KEY`

如果没有在环境变量中配置 `SERVICE_API_KEY`，服务将自动生成一个API密钥并在启动时显示。

### 标准OpenAI API兼容端点

本服务支持标准的OpenAI API格式，可以与现有OpenAI应用程序和SDK无缝集成。

#### Chat Completions 端点

```
POST http://localhost:5000/v1/chat/completions
```

请求格式与 OpenAI API 完全兼容，需要在请求头中包含API密钥：

```json
{
  "model": "gpt-3.5-turbo",
  "messages": [
    {"role": "user", "content": "Hello!"}
  ]
}
```

#### Models 端点

```
GET http://localhost:5000/v1/models
```

获取可用模型列表，与OpenAI API格式兼容。

#### 流式响应支持

支持流式响应（Server-Sent Events）：

```json
{
  "model": "gpt-3.5-turbo",
  "messages": [
    {"role": "user", "content": "Hello!"}
  ],
  "stream": true
}
```

#### 使用示例：

使用cURL访问chat completions：
```bash
curl -X POST "http://localhost:5000/v1/chat/completions" \
  -H "Authorization: Bearer your_service_api_key_here" \
  -H "Content-Type: application/json" \
  -d '{
    "model": "gpt-3.5-turbo",
    "messages": [
      {"role": "user", "content": "Hello!"}
    ]
  }'
```

使用cURL访问models列表：
```bash
curl -X GET "http://localhost:5000/v1/models" \
  -H "Authorization: Bearer your_service_api_key_here"
```

#### 使用Python OpenAI SDK

```python
import openai

# 配置OpenAI客户端使用你的负载均衡器
openai.base_url = "http://localhost:5000/v1"
openai.api_key = "your_service_api_key_here"  # 使用服务API密钥

# 现在可以像使用OpenAI API一样使用
response = openai.chat.completions.create(
  model="gpt-3.5-turbo",
  messages=[
    {"role": "user", "content": "Hello!"}
  ]
)
print(response.choices[0].message.content)
```

#### 使用JavaScript/Node.js OpenAI SDK

```javascript
import OpenAI from 'openai';

const openai = new OpenAI({
  baseURL: 'http://localhost:5000/v1',
  apiKey: 'your_service_api_key_here'  // 使用服务API密钥
});

const response = await openai.chat.completions.create({
  model: 'gpt-3.5-turbo',
  messages: [
    { role: 'user', content: 'Hello!' }
  ],
});

console.log(response.choices[0].message.content);
```

### API 端点

#### OpenAI API 兼容端点

- `POST /v1/chat/completions` - 标准OpenAI聊天完成端点（支持流式响应）
- `GET /v1/models` - 获取模型列表

#### 内部API端点

- `GET /api/keys` - 获取所有 API Key 配置
- `POST /api/keys` - 添加新的 API Key
- `PUT /api/keys/<id>` - 更新 API Key 配置
- `DELETE /api/keys/<id>` - 删除 API Key
- `POST /api/service-keys` - 创建服务API密钥
- `GET /api/service-keys` - 获取服务API密钥
- `PUT /api/service-keys/<id>` - 更新服务API密钥
- `DELETE /api/service-keys/<id>` - 删除服务API密钥
- `POST /api/chat` - 内部聊天测试端点

#### Web 界面

- `GET /` - Web 管理界面
- `GET /docs` - API 文档页面

## 配置说明

### API Key 配置格式

`api_keys.json` 文件示例：

```json
[
  {
    "id": "unique-id-1",
    "api_key": "sk-xxxxxxxxxxxxxxxxxxxxxxxx",
    "base_url": "https://api.openai.com/v1",
    "rpm_limit": 3000,
    "tpm_limit": 250000,
    "daily_request_limit": 5000
  }
]
```

### 字段说明

- `id`: 唯一标识符
- `api_key`: OpenAI API Key
- `base_url`: API 基础 URL（支持自定义代理）
- `rpm_limit`: 每分钟请求数限制
- `tpm_limit`: 每分钟令牌数限制
- `daily_request_limit`: 每日请求限制

## 优化特性

### 性能优化

- **异步执行器**: 优化的事件循环共享机制
- **连接池**: HTTP 连接复用减少建立连接开销
- **内存缓存**: 配置管理器使用内存缓存减少文件 I/O
- **优先级负载均衡**: 基于健康状况和容量的智能选择

### 安全特性

- **输入验证**: 严格的请求参数验证
- **XSS防护**: HTML转义和安全的DOM操作
- **认证保护**: 基础认证和API密钥验证
- **参数净化**: 防止注入攻击

## 安全建议

1. **修改默认凭据**: 生产环境中务必更改默认的用户名和密码
2. **使用 HTTPS**: 在生产环境中配置 SSL/TLS
3. **限制访问**: 使用防火墙限制访问 IP
4. **定期轮换**: 定期更换 API Key
5. **监控日志**: 定期检查访问和错误日志
6. **强密码**: 使用至少12位包含大小写字母、数字和特殊字符的密码

## 故障排除

### 常见问题

1. **无法访问 Web 界面**
   - 检查端口是否被占用
   - 确认防火墙设置
   - 验证认证凭据

2. **API Key 不工作**
   - 检查 Key 是否有效
   - 确认 API 配额
   - 验证网络连接

3. **负载均衡不生效**
   - 确认多个 Key 已启用
   - 检查权重设置
   - 查看错误日志

### 日志查看

```bash
# Docker 容器日志
docker logs openai-balancer

# 实时查看日志
docker logs -f openai-balancer
```

## 贡献指南

欢迎提交 Issue 和 Pull Request！

1. Fork 项目
2. 创建功能分支
3. 提交更改
4. 推送到分支
5. 创建 Pull Request

## 许可证

MIT License

## 支持

如有问题，请通过以下方式联系：

- 提交 GitHub Issue
- 发送邮件至 [your-email@example.com]

---

**注意**：请妥善保管您的 OpenAI API Key，避免泄露。生产环境中请务必使用强密码保护管理界面。