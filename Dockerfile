FROM python:3.12-slim
WORKDIR /app
COPY node.py .
EXPOSE 8000
ENV PYTHONUNBUFFERED=1
CMD ["python", "node.py"]
