# 使用官方的 Python 镜像作为基础
FROM python:3.10-slim

# 设置环境变量
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    FLASK_APP=app.py

# 设置工作目录
WORKDIR /app

# 创建非root用户
RUN adduser --disabled-password --gecos '' appuser

# 复制 requirements.txt 文件到容器中
COPY requirements.txt .

# 升级 pip and 安装所有 Python 依赖
RUN pip install --upgrade pip && \
    pip install --no-cache-dir -r requirements.txt

# 复制 project files to the container
COPY . .

# Change ownership to the appuser
RUN chown -R appuser:appuser /app

# Switch to the non-root user
USER appuser

# 暴露 Flask 应用运行的端口
EXPOSE 5000

# 定义容器启动时执行的命令
# 使用 Gunicorn 作为生产级的 WSGI 服务器
CMD ["gunicorn", "--bind", "0.0.0.0:5000", "--workers", "2", "--timeout", "120", "app:app"]
