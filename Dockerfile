# syntax=docker/dockerfile:1

# ============================================================
# 构建阶段：编译打包（不把 Maven 与源码带入运行镜像）
# ============================================================
FROM maven:3.9-eclipse-temurin-17 AS build
WORKDIR /build

# 先只拷贝 pom 解析依赖，命中层缓存后修改源码无需重新下载
COPY pom.xml .
RUN mvn -B -q -DskipTests dependency:go-offline || true

COPY src ./src
RUN mvn -B -q -DskipTests package

# ============================================================
# 运行阶段
# ============================================================
FROM eclipse-temurin:17-jre-jammy

LABEL org.opencontainers.image.title="kafka-monitor" \
      org.opencontainers.image.description="Kafka 集群监控与管理系统" \
      org.opencontainers.image.licenses="MIT"

# 时区 + 巡检报告 PDF 中文所需字体 + 健康检查工具
RUN apt-get update \
    && apt-get install -y --no-install-recommends tzdata curl fontconfig fonts-noto-cjk \
    && ln -snf /usr/share/zoneinfo/Asia/Shanghai /etc/localtime \
    && echo "Asia/Shanghai" > /etc/timezone \
    && rm -rf /var/lib/apt/lists/*

# 非 root 运行
RUN groupadd --system --gid 10001 app \
    && useradd --system --uid 10001 --gid app --home-dir /app --shell /usr/sbin/nologin app

WORKDIR /app
COPY --from=build /build/target/*.jar /app/app.jar

# 外部配置目录：宿主机挂载到 /app/config 即可覆盖数据库等配置，无需重新构建镜像
RUN mkdir -p /app/config && chown -R app:app /app

ENV TZ=Asia/Shanghai \
    JAVA_OPTS="-XX:MaxRAMPercentage=75.0 -XX:+UseG1GC" \
    SPRING_CONFIG_ADDITIONAL_LOCATION="optional:file:/app/config/"

USER app
EXPOSE 8080

HEALTHCHECK --interval=30s --timeout=5s --start-period=60s --retries=3 \
    CMD curl -fsS http://127.0.0.1:8080/login > /dev/null || exit 1

# sh -c 仅用于展开 JAVA_OPTS，exec 保证 Java 进程为 PID 1 可正常接收 SIGTERM
ENTRYPOINT ["sh", "-c", "exec java $JAVA_OPTS -jar /app/app.jar"]
